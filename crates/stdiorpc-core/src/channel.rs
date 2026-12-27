use std::collections::VecDeque;
use std::io;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, oneshot, watch};

use crate::framing::{
    DEFAULT_MAX_FRAME_BYTES, DecodedSlice, FrameDecoder, Framing, SkipReason, encode_frame_into,
};
use crate::process::{DEFAULT_GROUP_GRACE, ManagedChild, SpawnConfig, spawn_child};
use crate::recorder::WireRecorder;
use crate::rpc::{
    RpcFrame, RpcId, encode_rpc_error, encode_rpc_notification, encode_rpc_request,
    encode_rpc_response, parse_rpc_frame,
};

const READ_CHUNK_SIZE: usize = 64 * 1024;
const WRITE_BATCH_TARGET: usize = 256 * 1024;
const MAX_STDERR_LINE_BYTES: usize = 64 * 1024;
/// More room for control events once the child has ended, so that the rest of a full pipe fits.
const PIPE_SIZE: usize = 64 * 1024;
/// While closing, a consumer that takes no control events for so long is gone.
const CONSUMER_GONE: Duration = Duration::from_millis(500);

pub type WakeCallback = Arc<dyn Fn() + Send + Sync>;

fn exit_status_code(status: ExitStatus) -> Option<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status.code().or_else(|| status.signal().map(|sig| -sig))
    }
    #[cfg(not(unix))]
    {
        status.code()
    }
}

static IO_RUNTIME: OnceLock<(u32, tokio::runtime::Handle)> = OnceLock::new();

fn io_runtime_entry() -> &'static (u32, tokio::runtime::Handle) {
    IO_RUNTIME.get_or_init(|| {
        let pid = std::process::id();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("stdiorpc-io".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("failed to build stdiorpc Tokio runtime");
                let handle = rt.handle().clone();
                let _ = tx.send(handle);
                rt.block_on(std::future::pending::<()>());
            })
            .expect("failed to spawn stdiorpc-io thread");
        let handle = rx.recv().expect("stdiorpc-io thread failed to initialize");
        (pid, handle)
    })
}

/// Dedicated single-threaded Tokio reactor shared by all channels in the process.
pub fn io_runtime() -> &'static tokio::runtime::Handle {
    &io_runtime_entry().1
}

/// Returns the shared I/O runtime handle, or `ChannelError::Forked` if the current process
/// was forked after the runtime thread was started in a parent process.
fn try_io_runtime() -> Result<&'static tokio::runtime::Handle, ChannelError> {
    let (init_pid, handle) = io_runtime_entry();
    if std::process::id() != *init_pid {
        return Err(ChannelError::Forked(
            "stdiorpc cannot be used in a forked process after channels were opened in the parent"
                .into(),
        ));
    }
    Ok(handle)
}

#[derive(Debug, Clone)]
pub struct ChannelConfig {
    pub framing: Framing,
    pub max_frame_bytes: usize,
    pub skip_non_json: bool,
    pub rpc_mode: bool,
    pub stderr_tail_lines: usize,
    pub emit_stderr_events: bool,
    pub max_incoming_frames: usize,
    pub max_incoming_bytes: usize,
    pub record_path: Option<PathBuf>,
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            framing: Framing::Ndjson,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            skip_non_json: true,
            rpc_mode: false,
            stderr_tail_lines: 200,
            emit_stderr_events: false,
            max_incoming_frames: 4096,
            max_incoming_bytes: 64 * 1024 * 1024,
            record_path: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ControlEvent {
    Stderr(String),
    Skipped {
        reason: SkipReason,
        preview: Vec<u8>,
    },
}

impl ControlEvent {
    fn approx_bytes(&self) -> usize {
        match self {
            Self::Stderr(line) => line.len(),
            Self::Skipped { preview, .. } => preview.len(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum ChannelEvent {
    Frame(Vec<u8>),
    Rpc(RpcFrame),
    /// Writing failed: these requests were not sent, or not completely.
    WriteFailed {
        request_ids: Vec<RpcId>,
        error: String,
    },
    ProcessExited {
        returncode: Option<i32>,
    },
    Eof {
        returncode: Option<i32>,
    },
}

impl ChannelEvent {
    fn approx_bytes(&self) -> usize {
        match self {
            Self::Frame(b) => b.len(),
            Self::Rpc(r) => match r {
                RpcFrame::Notification { method, params } => {
                    method.len() + params.as_ref().map_or(0, Vec::len)
                }
                RpcFrame::Request { method, params, .. } => {
                    method.len() + params.as_ref().map_or(0, Vec::len)
                }
                RpcFrame::ResponseOk { result, .. } => result.len(),
                RpcFrame::ResponseErr { error, .. } => error.len(),
                RpcFrame::Invalid(b) => b.len(),
                RpcFrame::InvalidMethodRequest { .. } | RpcFrame::Batch => 16,
            },
            Self::WriteFailed { .. } | Self::ProcessExited { .. } | Self::Eof { .. } => 8,
        }
    }
}

#[derive(Debug, Default)]
struct AtomicStats {
    frames_in: AtomicU64,
    frames_out: AtomicU64,
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    skipped_frames: AtomicU64,
    write_batches: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelStats {
    pub frames_in: u64,
    pub frames_out: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub skipped_frames: u64,
    pub write_batches: u64,
}

#[derive(Debug)]
pub enum ChannelError {
    Closed(String),
    /// Nothing is lost: the channel stays open and what is queued is still written.
    Timeout(String),
    /// Shared I/O thread does not exist in a child process created by `fork()`.
    Forked(String),
    /// The params, result or error data to send are no JSON text. Nothing was sent.
    InvalidJson(String),
    Io(io::Error),
}

impl std::fmt::Display for ChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed(msg) | Self::Timeout(msg) | Self::Forked(msg) | Self::InvalidJson(msg) => {
                write!(f, "{msg}")
            }
            Self::Io(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ChannelError {}

/// The peer can't read a message with invalid JSON, not even its id, so it would never answer
/// the request or wait forever for the answer.
fn check_json(what: &str, json: Option<&[u8]>) -> Result<(), ChannelError> {
    match json.map(serde_json::from_slice::<&serde_json::value::RawValue>) {
        Some(Err(err)) => Err(ChannelError::InvalidJson(format!(
            "{what} must be JSON text: {err}"
        ))),
        _ => Ok(()),
    }
}

enum OutgoingItem {
    Data {
        bytes: Vec<u8>,
        request_id: Option<RpcId>,
    },
    Flush(oneshot::Sender<Result<(), String>>),
}

struct OutgoingState {
    queue: VecDeque<OutgoingItem>,
    closed: bool,
    error: Option<String>,
}

struct OutgoingQueue {
    state: Mutex<OutgoingState>,
    notify: Notify,
}

impl OutgoingQueue {
    fn new() -> Self {
        Self {
            state: Mutex::new(OutgoingState {
                queue: VecDeque::new(),
                closed: false,
                error: None,
            }),
            notify: Notify::new(),
        }
    }

    fn push_data(
        &self,
        bytes: Vec<u8>,
        request_id: Option<RpcId>,
        on_accept: impl FnOnce(),
    ) -> Result<(), ChannelError> {
        let mut st = self.state.lock().unwrap();
        if let Some(err) = &st.error {
            return Err(ChannelError::Closed(err.clone()));
        }
        if st.closed {
            return Err(ChannelError::Closed("Channel closed".into()));
        }
        on_accept();
        st.queue.push_back(OutgoingItem::Data { bytes, request_id });
        drop(st);
        self.notify.notify_one();
        Ok(())
    }

    fn push_flush(&self) -> Result<oneshot::Receiver<Result<(), String>>, ChannelError> {
        let (tx, rx) = oneshot::channel();
        let mut st = self.state.lock().unwrap();
        if let Some(err) = &st.error {
            return Err(ChannelError::Closed(err.clone()));
        }
        if st.closed {
            return Err(ChannelError::Closed("Channel closed".into()));
        }
        st.queue.push_back(OutgoingItem::Flush(tx));
        drop(st);
        self.notify.notify_one();
        Ok(rx)
    }

    fn mark_closing(&self) {
        let mut st = self.state.lock().unwrap();
        st.closed = true;
        drop(st);
        self.notify.notify_one();
    }

    fn is_writable(&self) -> bool {
        let st = self.state.lock().unwrap();
        !st.closed && st.error.is_none()
    }

    fn is_closed(&self) -> bool {
        let st = self.state.lock().unwrap();
        st.closed || st.error.is_some()
    }

    fn fail_all(&self, msg: String) -> Vec<RpcId> {
        let mut failed_ids = Vec::new();
        let mut st = self.state.lock().unwrap();
        if st.error.is_none() {
            st.error = Some(msg.clone());
        }
        st.closed = true;
        while let Some(item) = st.queue.pop_front() {
            match item {
                OutgoingItem::Flush(tx) => {
                    let _ = tx.send(Err(msg.clone()));
                }
                OutgoingItem::Data {
                    request_id: Some(id),
                    ..
                } => failed_ids.push(id),
                OutgoingItem::Data {
                    request_id: None, ..
                } => {}
            }
        }
        drop(st);
        self.notify.notify_one();
        failed_ids
    }
}

/// Control events of one kind in the queue.
#[derive(Debug, Default)]
struct Backlog {
    items: usize,
    bytes: usize,
}

struct IncomingState {
    events: VecDeque<ChannelEvent>,
    control: VecDeque<ControlEvent>,
    buffered_bytes: usize,
    stderr_backlog: Backlog,
    skipped_backlog: Backlog,
    data_notified: bool,
    control_notified: bool,
    eof: bool,
    waker: Option<WakeCallback>,
}

impl IncomingState {
    fn backlog_of(&mut self, ev: &ControlEvent) -> &mut Backlog {
        match ev {
            ControlEvent::Stderr(_) => &mut self.stderr_backlog,
            ControlEvent::Skipped { .. } => &mut self.skipped_backlog,
        }
    }
}

struct IncomingQueue {
    state: Mutex<IncomingState>,
    space_notify: Notify,
    discard_data: AtomicBool,
    child_ended: AtomicBool,
    closing: AtomicBool,
    consumer_gone: AtomicBool,
    max_frames: usize,
    max_bytes: usize,
}

impl IncomingQueue {
    fn new(waker: Option<WakeCallback>, max_frames: usize, max_bytes: usize) -> Self {
        Self {
            state: Mutex::new(IncomingState {
                events: VecDeque::with_capacity(64),
                control: VecDeque::with_capacity(16),
                buffered_bytes: 0,
                stderr_backlog: Backlog::default(),
                skipped_backlog: Backlog::default(),
                data_notified: false,
                control_notified: false,
                eof: false,
                waker,
            }),
            space_notify: Notify::new(),
            discard_data: AtomicBool::new(false),
            child_ended: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            consumer_gone: AtomicBool::new(false),
            max_frames: max_frames.max(16),
            max_bytes: max_bytes.max(64 * 1024),
        }
    }

    /// What is left in the pipes can be read without waiting for the consumer.
    fn set_child_ended(&self) {
        self.child_ended.store(true, Ordering::Release);
        self.space_notify.notify_waiters();
    }

    /// Nobody waits for a consumer that is gone any more, so that the child can end by itself.
    fn set_closing(&self) {
        self.closing.store(true, Ordering::Release);
        self.space_notify.notify_waiters();
    }

    fn set_discard_data(&self) {
        self.set_closing();
        self.discard_data.store(true, Ordering::Release);
        {
            let mut st = self.state.lock().unwrap();
            st.events.retain(|e| matches!(e, ChannelEvent::Eof { .. }));
            st.buffered_bytes = 0;
        }
        self.space_notify.notify_waiters();
    }

    fn is_discarding(&self) -> bool {
        self.discard_data.load(Ordering::Acquire)
    }

    fn set_waker(&self, waker: Option<WakeCallback>) {
        let cb = {
            let mut st = self.state.lock().unwrap();
            st.waker = waker;
            let need_wake = (!st.events.is_empty() && !st.data_notified)
                || (!st.control.is_empty() && !st.control_notified);
            if need_wake {
                if !st.events.is_empty() {
                    st.data_notified = true;
                }
                if !st.control.is_empty() {
                    st.control_notified = true;
                }
                st.waker.clone()
            } else {
                None
            }
        };
        if let Some(cb) = cb {
            cb();
        }
    }

    fn has_space(&self) -> bool {
        let st = self.state.lock().unwrap();
        st.events.len() < self.max_frames
            && st.buffered_bytes < self.max_bytes
            && self.has_control_space(&st.skipped_backlog)
    }

    fn has_control_space(&self, backlog: &Backlog) -> bool {
        let extra = if self.child_ended.load(Ordering::Acquire) {
            PIPE_SIZE
        } else {
            0
        };
        backlog.items < self.max_frames.saturating_add(extra)
            && backlog.bytes < self.max_bytes.saturating_add(extra)
    }

    async fn wait_for_stderr_space(&self) {
        loop {
            let notified = self.space_notify.notified();
            if self.consumer_gone.load(Ordering::Acquire)
                || self.has_control_space(&self.state.lock().unwrap().stderr_backlog)
            {
                return;
            }
            if !self.closing.load(Ordering::Acquire) {
                notified.await;
            } else if tokio::time::timeout(CONSUMER_GONE, notified).await.is_err() {
                self.consumer_gone.store(true, Ordering::Release);
            }
        }
    }

    async fn wait_for_space(&self) {
        loop {
            // Before the checks: it is woken by everything that happens from here on.
            let notified = self.space_notify.notified();
            if self.is_discarding() || self.has_space() {
                return;
            }
            notified.await;
        }
    }

    fn push_data(&self, items: impl IntoIterator<Item = ChannelEvent>) {
        let discarding = self.is_discarding();
        let waker_to_call = {
            let mut st = self.state.lock().unwrap();
            let mut pushed = false;
            for ev in items {
                let is_eof = matches!(ev, ChannelEvent::Eof { .. });
                if is_eof {
                    st.eof = true;
                } else if discarding {
                    continue;
                }
                st.buffered_bytes += ev.approx_bytes();
                st.events.push_back(ev);
                pushed = true;
            }
            // EOF is reported even while nobody takes out the frames before it: `wait_closed()`
            // doesn't need them.
            if pushed && (st.eof || !st.data_notified) {
                st.data_notified = true;
                st.waker.clone()
            } else {
                None
            }
        };
        if let Some(cb) = waker_to_call {
            cb();
        }
    }

    fn push_control(&self, items: impl IntoIterator<Item = ControlEvent>) {
        let waker_to_call = {
            let mut st = self.state.lock().unwrap();
            let mut pushed = false;
            for ev in items {
                let bytes = ev.approx_bytes();
                let backlog = st.backlog_of(&ev);
                // Otherwise the readers wait for space.
                if self.consumer_gone.load(Ordering::Acquire) && !self.has_control_space(backlog) {
                    continue;
                }
                backlog.items += 1;
                backlog.bytes += bytes;
                st.control.push_back(ev);
                pushed = true;
            }
            if pushed && !st.control_notified {
                st.control_notified = true;
                st.waker.clone()
            } else {
                None
            }
        };
        if let Some(cb) = waker_to_call {
            cb();
        }
    }

    fn drain_control(&self, max_items: usize) -> (Vec<ControlEvent>, bool) {
        let (out, has_more) = {
            let mut st = self.state.lock().unwrap();
            let take = st.control.len().min(max_items.max(1));
            let out: Vec<ControlEvent> = st.control.drain(..take).collect();
            for ev in &out {
                let backlog = st.backlog_of(ev);
                backlog.items -= 1;
                backlog.bytes -= ev.approx_bytes();
            }
            let has_more = !st.control.is_empty();
            if !has_more {
                st.control_notified = false;
            }
            (out, has_more)
        };
        if !out.is_empty() {
            self.space_notify.notify_waiters();
        }
        (out, has_more)
    }

    fn drain_batch(&self, max_items: usize) -> (Vec<ChannelEvent>, bool) {
        let limit = max_items.max(1);
        let (out, has_more, freed) = {
            let mut st = self.state.lock().unwrap();
            let take = st.events.len().min(limit);
            let mut out = Vec::with_capacity(take);
            for _ in 0..take {
                if let Some(ev) = st.events.pop_front() {
                    st.buffered_bytes = st.buffered_bytes.saturating_sub(ev.approx_bytes());
                    out.push(ev);
                }
            }
            let has_more = !st.events.is_empty();
            if !has_more {
                st.data_notified = false;
            }
            (out, has_more, take > 0)
        };
        if freed {
            self.space_notify.notify_waiters();
        }
        (out, has_more)
    }

    fn is_eof(&self) -> bool {
        self.state.lock().unwrap().eof
    }
}

/// Ends the child: wait `graceful` for it to exit on its own (stdin is closed by now), then
/// `SIGTERM` (its process group), then `SIGKILL` after `terminate`; finally stop what it
/// left in its process group, within what is left of `terminate`.
async fn shutdown_child(
    managed: &mut ManagedChild,
    graceful: Duration,
    terminate: Duration,
) -> Option<std::process::ExitStatus> {
    let mut grace = terminate;
    let status = match tokio::time::timeout(graceful, managed.child.wait()).await {
        Ok(Ok(s)) => Some(s),
        _ => {
            managed.terminate_graceful();
            let started = std::time::Instant::now();
            let status = match tokio::time::timeout(terminate, managed.child.wait()).await {
                Ok(Ok(s)) => Some(s),
                _ => {
                    managed.force_kill();
                    managed.child.wait().await.ok()
                }
            };
            // The group already got SIGTERM with the child: only the rest of the window.
            grace = terminate.saturating_sub(started.elapsed());
            status
        }
    };
    managed.sweep_group(grace).await;
    status
}

struct CloseRequest {
    flush_timeout: Duration,
    graceful_timeout: Duration,
    terminate_timeout: Duration,
    done: oneshot::Sender<Option<i32>>,
}

/// How long stdout must be quiet after the exit of the child to count as left to others.
const EXIT_QUIET: Duration = Duration::from_millis(200);

const NO_RETURNCODE: i32 = i32::MIN;

pub struct StdioChannelCore {
    framing: Framing,
    outgoing: Arc<OutgoingQueue>,
    incoming: Arc<IncomingQueue>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
    stats: Arc<AtomicStats>,
    recorder: Option<Arc<WireRecorder>>,
    pid: Option<u32>,
    returncode: Arc<AtomicI32>,
    exit_rx: watch::Receiver<Option<Option<i32>>>,
    closed: Arc<AtomicBool>,
    close_tx: Mutex<Option<oneshot::Sender<CloseRequest>>>,
    /// The exit code once the channel is closed, for everyone waiting in `close()`.
    close_done: Arc<watch::Sender<Option<Option<i32>>>>,
}

impl StdioChannelCore {
    pub fn spawn(
        spawn_cfg: SpawnConfig,
        channel_cfg: ChannelConfig,
        waker: Option<WakeCallback>,
    ) -> Result<Self, ChannelError> {
        let rt = try_io_runtime()?;
        let recorder = match &channel_cfg.record_path {
            Some(path) => Some(Arc::new(
                WireRecorder::open(path).map_err(ChannelError::Io)?,
            )),
            None => None,
        };

        let (init_tx, init_rx) = std::sync::mpsc::channel();
        let cfg_clone = channel_cfg.clone();
        let rec_clone = recorder.clone();

        rt.spawn(async move {
            let mut managed = match spawn_child(&spawn_cfg) {
                Ok(m) => m,
                Err(err) => {
                    let _ = init_tx.send(Err(err));
                    return;
                }
            };
            let pid = managed.pid;
            let stdin = managed.child.stdin.take().expect("piped stdin");
            let stdout = managed.child.stdout.take().expect("piped stdout");
            let stderr = managed.child.stderr.take().expect("piped stderr");

            let outgoing = Arc::new(OutgoingQueue::new());
            let incoming = Arc::new(IncomingQueue::new(
                waker,
                cfg_clone.max_incoming_frames,
                cfg_clone.max_incoming_bytes,
            ));
            let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(
                cfg_clone.stderr_tail_lines.min(1024),
            )));
            let stats = Arc::new(AtomicStats::default());
            let returncode = Arc::new(AtomicI32::new(NO_RETURNCODE));
            let closed = Arc::new(AtomicBool::new(false));
            let (exit_tx, exit_rx) = watch::channel::<Option<Option<i32>>>(None);
            let (close_tx, mut close_rx) = oneshot::channel::<CloseRequest>();

            let writer_handle = tokio::spawn(run_writer(stdin, cfg!(windows), outgoing.clone(),
                incoming.clone(),
                stats.clone(),
                rec_clone.clone(),
            ));
            let stderr_handle = tokio::spawn(run_stderr_reader(
                stderr,
                stderr_tail.clone(),
                cfg_clone.stderr_tail_lines,
                if cfg_clone.emit_stderr_events {
                    Some(incoming.clone())
                } else {
                    None
                },
            ));

            let (eof_tx, eof_rx) = oneshot::channel::<()>();
            let reader_handle = tokio::spawn(run_reader(
                stdout,
                cfg_clone.clone(),
                incoming.clone(),
                stats.clone(),
                rec_clone.clone(),
                Some(eof_tx),
            ));

            let incoming_lc = incoming.clone();
            let outgoing_lc = outgoing.clone();
            let returncode_lc = returncode.clone();
            let stats_lc = stats.clone();
            let closed_lc = closed.clone();
            let rec_lc = rec_clone.clone();
            tokio::spawn(async move {
                let mut stderr_handle = Some(stderr_handle);
                let mut reader_handle = Some(reader_handle);
                let mut writer_handle = Some(writer_handle);
                let mut child_exited = false;
                let mut exit_code: Option<i32> = None;
                let mut exit_notice_sent = false;
                let mut bytes_seen = 0;
                let exit_grace = tokio::time::sleep(Duration::ZERO);
                tokio::pin!(exit_grace);

                let finish_exit = |code: Option<i32>,
                                   rc: &AtomicI32,
                                   tx: &watch::Sender<Option<Option<i32>>>| {
                    if let Some(c) = code {
                        rc.store(c, Ordering::Release);
                    }
                    let _ = tx.send(Some(code));
                };

                let mut eof_rx = eof_rx;
                'lifecycle: loop {
                    tokio::select! {
                        res = managed.child.wait(), if !child_exited => {
                            // The child exited but its stdout is still open (e.g. a grandchild
                            // inherited it): record the exit code so `wait()` / `returncode` don't
                            // hang until the pipe closes, and keep reading until EOF or `close()`.
                            child_exited = true;
                            incoming_lc.set_child_ended();
                            exit_code = res.ok().and_then(exit_status_code);
                            finish_exit(exit_code, &returncode_lc, &exit_tx);
                            // Like a service manager: once the child is gone, what it left in
                            // its process group is stopped too (this also ends a stdout that a
                            // leftover grandchild kept open).
                            managed.start_sweep(DEFAULT_GROUP_GRACE);
                            // Give the stdout reader time to drain what was written before the
                            // exit; if stdout is still held open then (e.g. a daemon or
                            // `kill_on_exit=False`), notify RPC channels that the peer exited.
                            exit_grace.as_mut().reset(tokio::time::Instant::now() + EXIT_QUIET);
                        }
                        () = &mut exit_grace, if child_exited && !exit_notice_sent => {
                            // Answers can still be in the pipe while Python is slow to take
                            // messages, so the reader must have waited in vain.
                            let bytes_in = stats_lc.bytes_in.load(Ordering::Relaxed);
                            if bytes_in != bytes_seen || !incoming_lc.has_space() {
                                bytes_seen = bytes_in;
                                exit_grace
                                    .as_mut()
                                    .reset(tokio::time::Instant::now() + EXIT_QUIET);
                                continue;
                            }
                            exit_notice_sent = true;
                            incoming_lc.push_data([ChannelEvent::ProcessExited {
                                returncode: exit_code,
                            }]);
                        }
                        req = &mut close_rx => {
                            closed_lc.store(true, Ordering::Release);
                            incoming_lc.set_discard_data();
                            let (flush_timeout, graceful_timeout, terminate_timeout, done_tx) = match req {
                                Ok(r) => (r.flush_timeout, r.graceful_timeout, r.terminate_timeout, Some(r.done)),
                                Err(_) => (
                                    Duration::from_millis(200),
                                    Duration::from_millis(500),
                                    Duration::from_secs(1),
                                    None,
                                ),
                            };
                            outgoing_lc.mark_closing();
                            if let Some(wh) = writer_handle.take() {
                                stop_writer(wh, flush_timeout, &outgoing_lc).await;
                            }

                            let status = shutdown_child(&mut managed, graceful_timeout, terminate_timeout).await;
                            incoming_lc.set_child_ended();
                            exit_code = status.and_then(exit_status_code);
                            finish_exit(exit_code, &returncode_lc, &exit_tx);
                            if let Some(sh) = stderr_handle.take() {
                                let _ = tokio::time::timeout(Duration::from_millis(250), sh).await;
                            }
                            if let Some(rh) = reader_handle.take() {
                                rh.abort();
                            }
                            if let Some(r) = &rec_lc {
                                r.flush();
                            }
                            incoming_lc.push_data([ChannelEvent::Eof { returncode: exit_code }]);
                            if let Some(tx) = done_tx {
                                let _ = tx.send(exit_code);
                            }
                            break 'lifecycle;
                        }
                        _ = &mut eof_rx => {
                            // Stdout hit EOF naturally. Wait briefly for quick exit + stderr drain.
                            if let Ok(Ok(s)) = tokio::time::timeout(Duration::from_millis(300), managed.child.wait()).await {
                                child_exited = true;
                                exit_code = exit_status_code(s);
                                finish_exit(exit_code, &returncode_lc, &exit_tx);
                            } else if let Ok(Some(s)) = managed.child.try_wait() {
                                child_exited = true;
                                exit_code = exit_status_code(s);
                                finish_exit(exit_code, &returncode_lc, &exit_tx);
                            }
                            if child_exited {
                                incoming_lc.set_child_ended();
                            }
                            if child_exited && let Some(sh) = stderr_handle.take() {
                                let _ = tokio::time::timeout(Duration::from_millis(250), sh).await;
                            }
                            if let Some(r) = &rec_lc {
                                r.flush();
                            }
                            incoming_lc.push_data([ChannelEvent::Eof { returncode: exit_code }]);
                            if child_exited {
                                managed.start_sweep(DEFAULT_GROUP_GRACE);
                            }

                            // Keep watching both child exit (for `wait()`) and explicit `close()`.
                            loop {
                                if child_exited {
                                    if let Ok(req) = close_rx.await {
                                        closed_lc.store(true, Ordering::Release);
                                        incoming_lc.set_closing();
                                        outgoing_lc.mark_closing();
                                        if let Some(wh) = writer_handle.take() {
                                            stop_writer(wh, req.flush_timeout, &outgoing_lc).await;
                                        }
                                        managed.sweep_group(req.terminate_timeout).await;
                                        if let Some(sh) = stderr_handle.take() {
                                            let _ = tokio::time::timeout(Duration::from_millis(250), sh).await;
                                        }
                                        let _ = req.done.send(exit_code);
                                    }
                                    break;
                                }

                                tokio::select! {
                                    res = managed.child.wait() => {
                                        child_exited = true;
                                        incoming_lc.set_child_ended();
                                        exit_code = res.ok().and_then(exit_status_code);
                                        if let Some(sh) = stderr_handle.take() {
                                            let _ = tokio::time::timeout(Duration::from_millis(250), sh).await;
                                        }
                                        finish_exit(exit_code, &returncode_lc, &exit_tx);
                                        managed.start_sweep(DEFAULT_GROUP_GRACE);
                                    }
                                    req = &mut close_rx => {
                                        closed_lc.store(true, Ordering::Release);
                                        incoming_lc.set_closing();
                                        outgoing_lc.mark_closing();
                                        let (flush_timeout, graceful_timeout, terminate_timeout, done_tx) = match req {
                                            Ok(r) => (r.flush_timeout, r.graceful_timeout, r.terminate_timeout, Some(r.done)),
                                            Err(_) => (
                                                Duration::from_millis(200),
                                                Duration::from_millis(200),
                                                Duration::from_secs(1),
                                                None,
                                            ),
                                        };
                                        if let Some(wh) = writer_handle.take() {
                                            stop_writer(wh, flush_timeout, &outgoing_lc).await;
                                        }
                                        let status = shutdown_child(&mut managed, graceful_timeout, terminate_timeout).await;
                                        incoming_lc.set_child_ended();
                                        exit_code = status.and_then(exit_status_code);
                                        if let Some(sh) = stderr_handle.take() {
                                            let _ = tokio::time::timeout(Duration::from_millis(250), sh).await;
                                        }
                                        finish_exit(exit_code, &returncode_lc, &exit_tx);
                                        if let Some(tx) = done_tx {
                                            let _ = tx.send(exit_code);
                                        }
                                        break;
                                    }
                                }
                            }
                            break 'lifecycle;
                        }
                    }
                }
            });

            let core = StdioChannelCore {
                framing: cfg_clone.framing,
                outgoing,
                incoming,
                stderr_tail,
                stats,
                recorder: rec_clone,
                pid,
                returncode,
                exit_rx,
                closed,
                close_tx: Mutex::new(Some(close_tx)),
                close_done: Arc::new(watch::Sender::new(None)),
            };
            let _ = init_tx.send(Ok(core));
        });

        init_rx
            .recv()
            .map_err(|_| ChannelError::Closed("stdiorpc-io thread terminated".into()))?
            .map_err(ChannelError::Io)
    }

    /// Attaches to pre-existing Unix pipe file descriptors (takes ownership of copies). Pipe ends
    /// get `O_NONBLOCK`, except for unnamed pipes on Linux, where the channel gets ends of its own.
    #[cfg(unix)]
    pub fn from_raw_fds(
        read_fd: std::os::fd::RawFd,
        write_fd: std::os::fd::RawFd,
        channel_cfg: ChannelConfig,
        waker: Option<WakeCallback>,
    ) -> Result<Self, ChannelError> {
        Self::from_raw_fds_impl(read_fd, write_fd, true, channel_cfg, waker)
    }

    /// Attaches to this process's own stdin/stdout without mutating `O_NONBLOCK` on shared fds
    /// and without touching Python's `sys.stdin.buffer`.
    #[cfg(unix)]
    pub fn from_own_stdio(
        channel_cfg: ChannelConfig,
        waker: Option<WakeCallback>,
    ) -> Result<Self, ChannelError> {
        Self::from_raw_fds_impl(
            libc::STDIN_FILENO,
            libc::STDOUT_FILENO,
            false,
            channel_cfg,
            waker,
        )
    }

    #[cfg(unix)]
    fn from_raw_fds_impl(
        read_fd: std::os::fd::RawFd,
        write_fd: std::os::fd::RawFd,
        allow_nonblocking_fifo: bool,
        channel_cfg: ChannelConfig,
        waker: Option<WakeCallback>,
    ) -> Result<Self, ChannelError> {
        use std::os::fd::{AsRawFd, FromRawFd};

        let rt = try_io_runtime()?;

        let dup_r = unsafe { libc::dup(read_fd) };
        if dup_r < 0 {
            return Err(ChannelError::Io(io::Error::last_os_error()));
        }
        let dup_w = unsafe { libc::dup(write_fd) };
        if dup_w < 0 {
            unsafe { libc::close(dup_r) };
            return Err(ChannelError::Io(io::Error::last_os_error()));
        }
        let owned_r = unsafe { std::os::fd::OwnedFd::from_raw_fd(dup_r) };
        let owned_w = unsafe { std::os::fd::OwnedFd::from_raw_fd(dup_w) };

        #[cfg(target_os = "linux")]
        let (owned_r, owned_w) = if allow_nonblocking_fifo {
            (
                reopen_pipe(&owned_r, libc::O_RDONLY).unwrap_or(owned_r),
                reopen_pipe(&owned_w, libc::O_WRONLY).unwrap_or(owned_w),
            )
        } else {
            (owned_r, owned_w)
        };

        let recorder = match &channel_cfg.record_path {
            Some(path) => Some(Arc::new(
                WireRecorder::open(path).map_err(ChannelError::Io)?,
            )),
            None => None,
        };

        let read_is_fifo = allow_nonblocking_fifo && is_fifo_fd(owned_r.as_raw_fd());
        let write_is_fifo = allow_nonblocking_fifo && is_fifo_fd(owned_w.as_raw_fd());

        let (init_tx, init_rx) = std::sync::mpsc::channel();
        let cfg_clone = channel_cfg.clone();
        let rec_clone = recorder.clone();

        rt.spawn(async move {
            let outgoing = Arc::new(OutgoingQueue::new());
            let incoming = Arc::new(IncomingQueue::new(
                waker,
                cfg_clone.max_incoming_frames,
                cfg_clone.max_incoming_bytes,
            ));
            let stderr_tail = Arc::new(Mutex::new(VecDeque::new()));
            let stats = Arc::new(AtomicStats::default());
            let returncode = Arc::new(AtomicI32::new(NO_RETURNCODE));
            let closed = Arc::new(AtomicBool::new(false));
            let (exit_tx, exit_rx) = watch::channel::<Option<Option<i32>>>(None);
            let (close_tx, mut close_rx) = oneshot::channel::<CloseRequest>();

            // Shutting down a socket ends it for everyone who has it. Our own stdout may also be used
            // by `print()`, stderr or child processes.
            let write_is_socket = allow_nonblocking_fifo && is_socket_fd(owned_w.as_raw_fd());
            let writer_handle = if write_is_fifo {
                if let Err(e) = set_nonblocking(owned_w.as_raw_fd()) {
                    let _ = init_tx.send(Err(e));
                    return;
                }
                match tokio::net::unix::pipe::Sender::from_owned_fd(owned_w) {
                    Ok(sender) => tokio::spawn(run_writer(
                        sender,
                        false,
                        outgoing.clone(),
                        incoming.clone(),
                        stats.clone(),
                        rec_clone.clone(),
                    )),
                    Err(e) => {
                        let _ = init_tx.send(Err(e));
                        return;
                    }
                }
            } else if is_nonblocking(owned_w.as_raw_fd()) {
                let std_file = std::fs::File::from(owned_w);
                // SAFETY: `std_file` owns `owned_w` exclusively and keeps the fd open for the
                // lifetime of the `AsyncFd`.
                match unsafe {
                    tokio::io::unix::AsyncFd::register_with_interest(
                        std_file,
                        tokio::io::Interest::WRITABLE,
                    )
                } {
                    Ok(async_fd) => tokio::spawn(run_writer(
                        AsyncFdWriter {
                            inner: async_fd,
                            is_socket: write_is_socket,
                        },
                        false,
                        outgoing.clone(),
                        incoming.clone(),
                        stats.clone(),
                        rec_clone.clone(),
                    )),
                    Err(err) => {
                        let (std_file, _) = err.into_parts();
                        let file = SocketAwareFileWriter::new(std_file, write_is_socket);
                        tokio::spawn(run_writer(
                            file,
                            true,
                            outgoing.clone(),
                            incoming.clone(),
                            stats.clone(),
                            rec_clone.clone(),
                        ))
                    }
                }
            } else {
                let file =
                    SocketAwareFileWriter::new(std::fs::File::from(owned_w), write_is_socket);
                tokio::spawn(run_writer(
                    file,
                    true,
                    outgoing.clone(),
                    incoming.clone(),
                    stats.clone(),
                    rec_clone.clone(),
                ))
            };

            let (eof_tx, eof_rx) = oneshot::channel::<()>();
            let mut reader_wake_w: Option<std::os::fd::OwnedFd> = None;
            let reader_handle = if read_is_fifo {
                if let Err(e) = set_nonblocking(owned_r.as_raw_fd()) {
                    writer_handle.abort();
                    let _ = init_tx.send(Err(e));
                    return;
                }
                match tokio::net::unix::pipe::Receiver::from_owned_fd(owned_r) {
                    Ok(receiver) => tokio::spawn(run_reader(
                        receiver,
                        cfg_clone.clone(),
                        incoming.clone(),
                        stats.clone(),
                        rec_clone.clone(),
                        Some(eof_tx),
                    )),
                    Err(e) => {
                        writer_handle.abort();
                        let _ = init_tx.send(Err(e));
                        return;
                    }
                }
            } else {
                // Blocking fd read on a dedicated daemon thread avoids blocking Tokio's pool
                // and avoids setting O_NONBLOCK on shared stdio descriptors.
                let (wake_r, wake_w) = match make_wake_pipe() {
                    Ok(pair) => pair,
                    Err(e) => {
                        writer_handle.abort();
                        let _ = init_tx.send(Err(e));
                        return;
                    }
                };
                reader_wake_w = Some(wake_w);
                let std_file = std::fs::File::from(owned_r);
                let cfg_r = cfg_clone.clone();
                let inc_r = incoming.clone();
                let stats_r = stats.clone();
                let rec_r = rec_clone.clone();
                tokio::spawn(async move {
                    let _ = std::thread::Builder::new()
                        .name("stdiorpc-fd-in".into())
                        .spawn(move || {
                            run_blocking_reader(
                                std_file, wake_r, cfg_r, inc_r, stats_r, rec_r, eof_tx,
                            );
                        });
                })
            };

            let incoming_lc = incoming.clone();
            let outgoing_lc = outgoing.clone();
            let closed_lc = closed.clone();
            let rec_lc = rec_clone.clone();
            tokio::spawn(async move {
                tokio::select! {
                    req = &mut close_rx => {
                        closed_lc.store(true, Ordering::Release);
                        incoming_lc.set_discard_data();
                        signal_wake_pipe(reader_wake_w.take());
                        let (flush_timeout, done_tx) = match req {
                            Ok(r) => (r.flush_timeout, Some(r.done)),
                            Err(_) => (Duration::from_millis(200), None),
                        };
                        outgoing_lc.mark_closing();
                        stop_writer(writer_handle, flush_timeout, &outgoing_lc).await;
                        reader_handle.abort();
                        if let Some(r) = &rec_lc {
                            r.flush();
                        }
                        let _ = exit_tx.send(Some(None));
                        incoming_lc.push_data([ChannelEvent::Eof { returncode: None }]);
                        if let Some(tx) = done_tx {
                            let _ = tx.send(None);
                        }
                    }
                    _ = eof_rx => {
                        if let Some(r) = &rec_lc {
                            r.flush();
                        }
                        let _ = exit_tx.send(Some(None));
                        incoming_lc.push_data([ChannelEvent::Eof { returncode: None }]);
                        let (flush_timeout, done_tx) = match close_rx.await {
                            Ok(r) => (r.flush_timeout, Some(r.done)),
                            Err(_) => (Duration::from_millis(200), None),
                        };
                        closed_lc.store(true, Ordering::Release);
                        signal_wake_pipe(reader_wake_w.take());
                        outgoing_lc.mark_closing();
                        stop_writer(writer_handle, flush_timeout, &outgoing_lc).await;
                        if let Some(tx) = done_tx {
                            let _ = tx.send(None);
                        }
                    }
                }
            });

            let core = StdioChannelCore {
                framing: cfg_clone.framing,
                outgoing,
                incoming,
                stderr_tail,
                stats,
                recorder: rec_clone,
                pid: None,
                returncode,
                exit_rx,
                closed,
                close_tx: Mutex::new(Some(close_tx)),
                close_done: Arc::new(watch::Sender::new(None)),
            };
            let _ = init_tx.send(Ok(core));
        });

        init_rx
            .recv()
            .map_err(|_| ChannelError::Closed("stdiorpc-io thread terminated".into()))?
            .map_err(ChannelError::Io)
    }

    pub fn set_waker(&self, waker: Option<WakeCallback>) {
        self.incoming.set_waker(waker);
    }

    /// Half-closes stdin (flushes queued writes and closes the write pipe) while keeping
    /// stdout/stderr reading active.
    pub fn close_stdin(&self) {
        self.outgoing.mark_closing();
    }

    pub fn is_writable(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && self.outgoing.is_writable()
    }

    pub fn stdin_closed(&self) -> bool {
        self.outgoing.is_closed()
    }

    fn send_nowait_with_id(
        &self,
        payload: &[u8],
        request_id: Option<RpcId>,
    ) -> Result<(), ChannelError> {
        let mut framed = Vec::with_capacity(payload.len() + 32);
        encode_frame_into(self.framing, payload, &mut framed);
        self.outgoing.push_data(framed, request_id, || {
            if let Some(rec) = &self.recorder {
                rec.record("out", payload);
            }
            self.stats.frames_out.fetch_add(1, Ordering::Relaxed);
        })
    }

    pub fn send_nowait(&self, payload: &[u8]) -> Result<(), ChannelError> {
        self.send_nowait_with_id(payload, None)
    }

    pub fn send_rpc_request(
        &self,
        id: &RpcId,
        method: &str,
        params_json: Option<&[u8]>,
    ) -> Result<(), ChannelError> {
        check_json("params", params_json)?;
        let payload = encode_rpc_request(id, method, params_json);
        self.send_nowait_with_id(&payload, Some(id.clone()))
    }

    pub fn send_rpc_notification(
        &self,
        method: &str,
        params_json: Option<&[u8]>,
    ) -> Result<(), ChannelError> {
        check_json("params", params_json)?;
        let payload = encode_rpc_notification(method, params_json);
        self.send_nowait(&payload)
    }

    pub fn send_rpc_response(&self, id: &RpcId, result_json: &[u8]) -> Result<(), ChannelError> {
        check_json("result", Some(result_json))?;
        let payload = encode_rpc_response(id, result_json);
        self.send_nowait(&payload)
    }

    pub fn send_rpc_error(
        &self,
        id: &RpcId,
        code: i64,
        message: &str,
        data_json: Option<&[u8]>,
    ) -> Result<(), ChannelError> {
        check_json("data", data_json)?;
        let payload = encode_rpc_error(id, code, message, data_json);
        self.send_nowait(&payload)
    }

    /// Drains up to `max_items` control events (`Stderr`, `Skipped`) independently of data
    /// backpressure. Returns `(events, has_more)`.
    ///
    /// `max_incoming_frames` and `max_incoming_bytes` hold for each of the two kinds, too: if
    /// nobody drains them, reading pauses, and the child waits as soon as the pipe is full.
    pub fn drain_control(&self, max_items: usize) -> (Vec<ControlEvent>, bool) {
        self.incoming.drain_control(max_items)
    }

    /// Drains up to `max_items` ready data/EOF events in a single lock acquisition.
    /// Returns `(events, has_more)`.
    pub fn drain_batch(&self, max_items: usize) -> (Vec<ChannelEvent>, bool) {
        self.incoming.drain_batch(max_items)
    }

    pub fn flush_blocking(&self, timeout: Duration) -> Result<(), ChannelError> {
        let rt = try_io_runtime()?;
        let rx = self.outgoing.push_flush()?;
        let (tx_done, rx_done) = std::sync::mpsc::channel();
        rt.spawn(async move {
            let res = match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(Ok(()))) => Ok(()),
                Ok(Ok(Err(msg))) => Err(ChannelError::Closed(msg)),
                Ok(Err(_)) => Err(ChannelError::Closed("Writer stopped".into())),
                Err(_) => Err(ChannelError::Timeout("Flush timed out".into())),
            };
            let _ = tx_done.send(res);
        });
        rx_done
            .recv()
            .unwrap_or_else(|_| Err(ChannelError::Closed("Flush cancelled".into())))
    }

    pub fn flush_with_callback(
        &self,
        timeout: Duration,
        callback: Box<dyn FnOnce(Result<(), ChannelError>) + Send>,
    ) -> Result<(), ChannelError> {
        let rt = try_io_runtime()?;
        let rx = self.outgoing.push_flush()?;
        rt.spawn(async move {
            let res = match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(inner)) => inner.map_err(ChannelError::Closed),
                Ok(Err(_)) => Err(ChannelError::Closed("Writer stopped".into())),
                Err(_) => Err(ChannelError::Timeout("Flush timed out".into())),
            };
            callback(res);
        });
        Ok(())
    }

    /// Waits for the child process to exit (without sending SIGTERM) and invokes `callback`.
    pub fn wait_with_callback(
        &self,
        timeout: Option<Duration>,
        callback: Box<dyn FnOnce(Result<Option<i32>, String>) + Send>,
    ) -> Result<(), ChannelError> {
        let mut rx = self.exit_rx.clone();
        if let Some(code) = *rx.borrow() {
            callback(Ok(code));
            return Ok(());
        }
        let rt = try_io_runtime()?;
        rt.spawn(async move {
            let fut = async {
                loop {
                    if let Some(code) = *rx.borrow() {
                        return Ok(code);
                    }
                    if rx.changed().await.is_err() {
                        return Ok(None);
                    }
                }
            };
            let res = match timeout {
                Some(dur) => match tokio::time::timeout(dur, fut).await {
                    Ok(inner) => inner,
                    Err(_) => Err("Timed out waiting for process exit".into()),
                },
                None => fut.await,
            };
            callback(res);
        });
        Ok(())
    }

    /// Starts to close the channel, or joins a close that is already running (which keeps its
    /// timeouts). The returned future ends with the exit code once the channel is closed.
    fn request_close(
        &self,
        flush_timeout: Duration,
        graceful_timeout: Duration,
        terminate_timeout: Duration,
    ) -> impl Future<Output = Option<i32>> + Send + 'static {
        if let Some(tx) = self.close_tx.lock().unwrap().take() {
            let (done_tx, done_rx) = oneshot::channel();
            let req = CloseRequest {
                flush_timeout,
                graceful_timeout,
                terminate_timeout,
                done: done_tx,
            };
            if tx.send(req).is_ok() {
                let close_done = self.close_done.clone();
                io_runtime().spawn(async move {
                    let code = done_rx.await.ok().flatten();
                    close_done.send_replace(Some(code));
                });
            } else {
                self.close_done.send_replace(Some(self.returncode()));
            }
        }
        let mut done = self.close_done.subscribe();
        async move {
            let code = done.wait_for(Option::is_some).await;
            code.ok().and_then(|code| code.flatten())
        }
    }

    pub fn close_blocking(
        &self,
        flush_timeout: Duration,
        graceful_timeout: Duration,
        terminate_timeout: Duration,
    ) -> Option<i32> {
        let Ok(rt) = try_io_runtime() else {
            return self.returncode();
        };
        let closed = self.request_close(flush_timeout, graceful_timeout, terminate_timeout);
        let (sync_tx, sync_rx) = std::sync::mpsc::channel();
        rt.spawn(async move {
            let _ = sync_tx.send(closed.await);
        });
        sync_rx.recv().ok().flatten()
    }

    pub fn close_with_callback(
        &self,
        flush_timeout: Duration,
        graceful_timeout: Duration,
        terminate_timeout: Duration,
        callback: Box<dyn FnOnce(Option<i32>) + Send>,
    ) {
        let Ok(rt) = try_io_runtime() else {
            callback(self.returncode());
            return;
        };
        let closed = self.request_close(flush_timeout, graceful_timeout, terminate_timeout);
        rt.spawn(async move { callback(closed.await) });
    }

    pub fn stderr_tail(&self) -> Vec<String> {
        self.stderr_tail.lock().unwrap().iter().cloned().collect()
    }

    pub fn stats(&self) -> ChannelStats {
        ChannelStats {
            frames_in: self.stats.frames_in.load(Ordering::Relaxed),
            frames_out: self.stats.frames_out.load(Ordering::Relaxed),
            bytes_in: self.stats.bytes_in.load(Ordering::Relaxed),
            bytes_out: self.stats.bytes_out.load(Ordering::Relaxed),
            skipped_frames: self.stats.skipped_frames.load(Ordering::Relaxed),
            write_batches: self.stats.write_batches.load(Ordering::Relaxed),
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.pid
    }

    pub fn returncode(&self) -> Option<i32> {
        let v = self.returncode.load(Ordering::Acquire);
        if v == NO_RETURNCODE { None } else { Some(v) }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire) || self.incoming.is_eof()
    }
}

impl Drop for StdioChannelCore {
    fn drop(&mut self) {
        if let Some(tx) = self.close_tx.lock().unwrap().take() {
            let (done_tx, _done_rx) = oneshot::channel();
            let _ = tx.send(CloseRequest {
                flush_timeout: Duration::from_millis(100),
                graceful_timeout: Duration::from_millis(100),
                terminate_timeout: Duration::from_millis(500),
                done: done_tx,
            });
        }
    }
}

/// Lets the writer finish within `timeout`, then stops it, which closes its descriptor (unless
/// another thread is just writing to it), and tells those who wait for a flush.
async fn stop_writer(
    mut writer: tokio::task::JoinHandle<()>,
    timeout: Duration,
    outgoing: &OutgoingQueue,
) {
    if tokio::time::timeout(timeout, &mut writer).await.is_err() {
        writer.abort();
        let _ = writer.await;
        outgoing.fail_all("Channel closed".into());
    }
}

/// Writes a batch. An error comes with how many of its bytes were written for sure: none if the
/// writer is `buffered`, which means that another thread writes and reports errors later.
async fn write_batch<W: AsyncWrite + Unpin>(
    writer: &mut W,
    buffered: bool,
    batch: &[u8],
) -> Result<(), (usize, io::Error)> {
    let mut written = 0;
    let err = loop {
        if written == batch.len() {
            match writer.flush().await {
                Ok(()) => return Ok(()),
                Err(err) => break err,
            }
        }
        match writer.write(&batch[written..]).await {
            Ok(0) => break io::ErrorKind::WriteZero.into(),
            Ok(n) => written += n,
            Err(err) => break err,
        }
    };
    Err((if buffered { 0 } else { written }, err))
}

async fn run_writer<W: AsyncWrite + Unpin>(
    mut writer: W,
    buffered: bool,
    outgoing: Arc<OutgoingQueue>,
    incoming: Arc<IncomingQueue>,
    stats: Arc<AtomicStats>,
    recorder: Option<Arc<WireRecorder>>,
) {
    let mut batch_buf = Vec::with_capacity(64 * 1024);
    // The requests in this batch, and where they end.
    let mut batch_req_ids: Vec<(RpcId, usize)> = Vec::new();
    let mut flushes: Vec<oneshot::Sender<Result<(), String>>> = Vec::new();

    loop {
        batch_buf.clear();
        batch_req_ids.clear();
        flushes.clear();

        let should_exit = {
            let mut st = outgoing.state.lock().unwrap();
            while let Some(item) = st.queue.pop_front() {
                match item {
                    OutgoingItem::Data { bytes, request_id } => {
                        batch_buf.extend_from_slice(&bytes);
                        if let Some(id) = request_id {
                            batch_req_ids.push((id, batch_buf.len()));
                        }
                        if batch_buf.len() >= WRITE_BATCH_TARGET {
                            break;
                        }
                    }
                    OutgoingItem::Flush(tx) => {
                        flushes.push(tx);
                        if !batch_buf.is_empty() {
                            break;
                        }
                    }
                }
            }
            st.closed && st.queue.is_empty()
        };

        if !batch_buf.is_empty() {
            if let Err((written, err)) = write_batch(&mut writer, buffered, &batch_buf).await {
                let msg = format!("Write failed: {err}");
                for tx in flushes.drain(..) {
                    let _ = tx.send(Err(msg.clone()));
                }
                // The peer may still answer those it got completely.
                batch_req_ids.retain(|&(_, end)| end > written);
                let mut failed_ids: Vec<RpcId> =
                    batch_req_ids.drain(..).map(|(id, _)| id).collect();
                failed_ids.extend(outgoing.fail_all(msg.clone()));
                if !failed_ids.is_empty() {
                    incoming.push_data([ChannelEvent::WriteFailed {
                        request_ids: failed_ids,
                        error: msg,
                    }]);
                }
                return;
            }
            stats
                .bytes_out
                .fetch_add(batch_buf.len() as u64, Ordering::Relaxed);
            stats.write_batches.fetch_add(1, Ordering::Relaxed);
            if let Some(rec) = &recorder {
                rec.flush();
            }
        }

        if !flushes.is_empty() {
            if let Err(err) = writer.flush().await {
                let msg = format!("Flush failed: {err}");
                for tx in flushes.drain(..) {
                    let _ = tx.send(Err(msg.clone()));
                }
                let failed_ids = outgoing.fail_all(msg.clone());
                if !failed_ids.is_empty() {
                    incoming.push_data([ChannelEvent::WriteFailed {
                        request_ids: failed_ids,
                        error: msg,
                    }]);
                }
                return;
            }
            if let Some(rec) = &recorder {
                rec.flush();
            }
            for tx in flushes.drain(..) {
                let _ = tx.send(Ok(()));
            }
        }

        if should_exit {
            let _ = writer.flush().await;
            let _ = writer.shutdown().await;
            return;
        }

        if batch_buf.is_empty() && flushes.is_empty() {
            let notified = outgoing.notify.notified();
            {
                let st = outgoing.state.lock().unwrap();
                if !st.queue.is_empty() || st.closed {
                    continue;
                }
            }
            notified.await;
        }
    }
}

async fn run_reader<R: AsyncRead + Unpin>(
    mut reader: R,
    cfg: ChannelConfig,
    incoming: Arc<IncomingQueue>,
    stats: Arc<AtomicStats>,
    recorder: Option<Arc<WireRecorder>>,
    eof_tx: Option<oneshot::Sender<()>>,
) {
    let mut decoder = FrameDecoder::with_options(
        cfg.framing,
        cfg.max_frame_bytes,
        cfg.skip_non_json,
        cfg.skip_non_json && !cfg.rpc_mode,
    );
    let mut read_buf = vec![0u8; READ_CHUNK_SIZE];
    let mut data_events = Vec::with_capacity(64);
    let mut ctrl_events = Vec::with_capacity(8);
    let rpc_mode = cfg.rpc_mode;

    loop {
        incoming.wait_for_space().await;

        let n = match reader.read(&mut read_buf).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };

        if incoming.is_discarding() {
            continue;
        }

        stats.bytes_in.fetch_add(n as u64, Ordering::Relaxed);
        decoder.push_with(&read_buf[..n], |item| {
            handle_decoded_slice(
                item,
                rpc_mode,
                &stats,
                recorder.as_deref(),
                &mut data_events,
                &mut ctrl_events,
            );
        });
        if !ctrl_events.is_empty() {
            incoming.push_control(ctrl_events.drain(..));
        }
        if !data_events.is_empty() {
            if let Some(rec) = &recorder {
                rec.flush();
            }
            incoming.push_data(data_events.drain(..));
        }
    }

    if !incoming.is_discarding() {
        decoder.finish_with(|item| {
            handle_decoded_slice(
                item,
                rpc_mode,
                &stats,
                recorder.as_deref(),
                &mut data_events,
                &mut ctrl_events,
            );
        });
        if !ctrl_events.is_empty() {
            incoming.push_control(ctrl_events.drain(..));
        }
        if !data_events.is_empty() {
            if let Some(rec) = &recorder {
                rec.flush();
            }
            incoming.push_data(data_events.drain(..));
        }
    }

    if let Some(tx) = eof_tx {
        let _ = tx.send(());
    }
}

#[cfg(unix)]
fn run_blocking_reader(
    mut file: std::fs::File,
    wake_r: std::os::fd::OwnedFd,
    cfg: ChannelConfig,
    incoming: Arc<IncomingQueue>,
    stats: Arc<AtomicStats>,
    recorder: Option<Arc<WireRecorder>>,
    eof_tx: oneshot::Sender<()>,
) {
    use std::io::Read;
    use std::os::fd::AsRawFd;

    let mut decoder = FrameDecoder::with_options(
        cfg.framing,
        cfg.max_frame_bytes,
        cfg.skip_non_json,
        cfg.skip_non_json && !cfg.rpc_mode,
    );
    let mut read_buf = vec![0u8; READ_CHUNK_SIZE];
    let mut data_events = Vec::with_capacity(64);
    let mut ctrl_events = Vec::with_capacity(8);
    let rpc_mode = cfg.rpc_mode;

    loop {
        if incoming.is_discarding() {
            break;
        }
        io_runtime().block_on(incoming.wait_for_space());
        if incoming.is_discarding() {
            break;
        }
        if !wait_readable_or_wake(file.as_raw_fd(), wake_r.as_raw_fd()) {
            break;
        }
        if incoming.is_discarding() {
            break;
        }
        let n = match file.read(&mut read_buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err)
                if err.kind() == io::ErrorKind::Interrupted
                    || err.kind() == io::ErrorKind::WouldBlock =>
            {
                continue;
            }
            Err(_) => break,
        };
        if incoming.is_discarding() {
            break;
        }
        stats.bytes_in.fetch_add(n as u64, Ordering::Relaxed);
        decoder.push_with(&read_buf[..n], |item| {
            handle_decoded_slice(
                item,
                rpc_mode,
                &stats,
                recorder.as_deref(),
                &mut data_events,
                &mut ctrl_events,
            );
        });
        if !ctrl_events.is_empty() {
            incoming.push_control(ctrl_events.drain(..));
        }
        if !data_events.is_empty() {
            if let Some(rec) = &recorder {
                rec.flush();
            }
            incoming.push_data(data_events.drain(..));
        }
    }

    if !incoming.is_discarding() {
        decoder.finish_with(|item| {
            handle_decoded_slice(
                item,
                rpc_mode,
                &stats,
                recorder.as_deref(),
                &mut data_events,
                &mut ctrl_events,
            );
        });
        if !ctrl_events.is_empty() {
            incoming.push_control(ctrl_events.drain(..));
        }
        if !data_events.is_empty() {
            if let Some(rec) = &recorder {
                rec.flush();
            }
            incoming.push_data(data_events.drain(..));
        }
    }
    let _ = eof_tx.send(());
}

fn handle_decoded_slice(
    item: DecodedSlice<'_>,
    rpc_mode: bool,
    stats: &AtomicStats,
    recorder: Option<&WireRecorder>,
    data_events: &mut Vec<ChannelEvent>,
    ctrl_events: &mut Vec<ControlEvent>,
) {
    match item {
        DecodedSlice::Frame(bytes) => {
            stats.frames_in.fetch_add(1, Ordering::Relaxed);
            if let Some(rec) = recorder {
                rec.record("in", bytes);
            }
            if rpc_mode {
                let frame = parse_rpc_frame(bytes);
                data_events.push(ChannelEvent::Rpc(frame));
            } else {
                data_events.push(ChannelEvent::Frame(bytes.to_vec()));
            }
        }
        DecodedSlice::Skipped { reason, preview } => {
            stats.skipped_frames.fetch_add(1, Ordering::Relaxed);
            ctrl_events.push(ControlEvent::Skipped { reason, preview });
        }
    }
}

async fn run_stderr_reader<R: AsyncRead + Unpin>(
    mut stderr: R,
    tail: Arc<Mutex<VecDeque<String>>>,
    max_lines: usize,
    event_sink: Option<Arc<IncomingQueue>>,
) {
    let mut read_buf = vec![0u8; 8 * 1024];
    let mut line_buf: Vec<u8> = Vec::with_capacity(512);
    let mut last_was_cr = false;

    let emit_line = |raw: &[u8]| {
        let text = String::from_utf8_lossy(raw).into_owned();
        if max_lines > 0 {
            let mut q = tail.lock().unwrap();
            if q.len() >= max_lines {
                q.pop_front();
            }
            q.push_back(text.clone());
        }
        if let Some(sink) = &event_sink {
            sink.push_control([ControlEvent::Stderr(text)]);
        }
    };

    loop {
        if let Some(sink) = &event_sink {
            sink.wait_for_stderr_space().await;
        }
        let n = match stderr.read(&mut read_buf).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };

        let mut slice = &read_buf[..n];
        if last_was_cr {
            last_was_cr = false;
            if slice.first() == Some(&b'\n') {
                slice = &slice[1..];
            }
        }

        while !slice.is_empty() {
            if let Some(pos) = memchr::memchr2(b'\n', b'\r', slice) {
                let sep = slice[pos];
                let mut piece = &slice[..pos];

                // Handle lines spanning > MAX_STDERR_LINE_BYTES without dropping data
                while !piece.is_empty() {
                    let cap = MAX_STDERR_LINE_BYTES.saturating_sub(line_buf.len());
                    if piece.len() <= cap {
                        if line_buf.is_empty() {
                            emit_line(piece);
                        } else {
                            line_buf.extend_from_slice(piece);
                            emit_line(&line_buf);
                            line_buf.clear();
                        }
                        piece = &[];
                    } else {
                        line_buf.extend_from_slice(&piece[..cap]);
                        emit_line(&line_buf);
                        line_buf.clear();
                        piece = &piece[cap..];
                    }
                }
                if pos == 0 {
                    // Emit empty line if `line_buf` had partial content or explicit blank line
                    emit_line(&line_buf);
                    line_buf.clear();
                }

                slice = &slice[pos + 1..];
                if sep == b'\r' {
                    if slice.first() == Some(&b'\n') {
                        slice = &slice[1..];
                    } else if slice.is_empty() {
                        last_was_cr = true;
                    }
                }
            } else {
                let cap = MAX_STDERR_LINE_BYTES.saturating_sub(line_buf.len());
                let take = slice.len().min(cap);
                line_buf.extend_from_slice(&slice[..take]);
                slice = &slice[take..];
                if line_buf.len() >= MAX_STDERR_LINE_BYTES {
                    emit_line(&line_buf);
                    line_buf.clear();
                }
            }
        }
    }

    if !line_buf.is_empty() {
        emit_line(&line_buf);
    }
}

#[cfg(unix)]
fn is_fifo_fd(fd: std::os::fd::RawFd) -> bool {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut stat) } != 0 {
        return false;
    }
    (stat.st_mode & libc::S_IFMT) == libc::S_IFIFO
}

#[cfg(unix)]
fn is_socket_fd(fd: std::os::fd::RawFd) -> bool {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut stat) } != 0 {
        return false;
    }
    (stat.st_mode & libc::S_IFMT) == libc::S_IFSOCK
}

/// Another end of the same pipe. `O_NONBLOCK` belongs to the end, not to the descriptor, so with a
/// copied descriptor it would also hold for the caller and for other processes that use the end.
#[cfg(target_os = "linux")]
fn reopen_pipe(
    fd: &std::os::fd::OwnedFd,
    access_mode: libc::c_int,
) -> Option<std::os::fd::OwnedFd> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;

    let path = format!("/proc/self/fd/{}", fd.as_raw_fd());
    // Not named pipes: a new reader doesn't notice that the last writer is already gone.
    let target = std::fs::read_link(&path).ok()?;
    if !target.to_str()?.starts_with("pipe:[") {
        return None;
    }
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags & libc::O_ACCMODE != access_mode {
        return None;
    }
    let pipe = std::fs::OpenOptions::new()
        .read(access_mode == libc::O_RDONLY)
        .write(access_mode == libc::O_WRONLY)
        .custom_flags(libc::O_NONBLOCK)
        .open(path);
    pipe.ok().map(Into::into)
}

#[cfg(unix)]
fn is_nonblocking(fd: std::os::fd::RawFd) -> bool {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    flags >= 0 && (flags & libc::O_NONBLOCK) != 0
}

#[cfg(unix)]
fn set_nonblocking(fd: std::os::fd::RawFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
fn make_wake_pipe() -> io::Result<(std::os::fd::OwnedFd, std::os::fd::OwnedFd)> {
    use std::os::fd::FromRawFd;

    let mut fds = [-1 as libc::c_int; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let r = unsafe { std::os::fd::OwnedFd::from_raw_fd(fds[0]) };
    let w = unsafe { std::os::fd::OwnedFd::from_raw_fd(fds[1]) };
    for fd in [fds[0], fds[1]] {
        let _ = unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
        set_nonblocking(fd)?;
    }
    Ok((r, w))
}

#[cfg(unix)]
fn signal_wake_pipe(wake_w: Option<std::os::fd::OwnedFd>) {
    use std::os::fd::AsRawFd;

    if let Some(w) = wake_w {
        let byte: u8 = 1;
        let _ = unsafe { libc::write(w.as_raw_fd(), (&raw const byte).cast(), 1) };
        drop(w);
    }
}

#[cfg(unix)]
fn wait_readable_or_wake(read_fd: std::os::fd::RawFd, wake_fd: std::os::fd::RawFd) -> bool {
    let mut fds = [
        libc::pollfd {
            fd: read_fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake_fd,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    loop {
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return false;
        }
        if fds[1].revents != 0 {
            return false;
        }
        if fds[0].revents != 0 {
            return true;
        }
    }
}

/// Async writer over an already-non-blocking Unix descriptor (e.g. an asyncio socket or
/// non-blocking stdout), waiting on Tokio's reactor instead of failing on `EAGAIN`.
#[cfg(unix)]
struct AsyncFdWriter {
    inner: tokio::io::unix::AsyncFd<std::fs::File>,
    is_socket: bool,
}

#[cfg(unix)]
impl AsyncFdWriter {
    fn shutdown_socket(&self) {
        if self.is_socket {
            use std::os::fd::AsRawFd;
            let _ = unsafe { libc::shutdown(self.inner.as_raw_fd(), libc::SHUT_WR) };
        }
    }
}

#[cfg(unix)]
impl AsyncWrite for AsyncFdWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        use std::io::Write;
        loop {
            let mut guard = std::task::ready!(self.inner.poll_write_ready(cx))?;
            match guard.try_io(|inner| inner.get_ref().write(buf)) {
                Ok(Err(err)) if err.kind() == io::ErrorKind::Interrupted => {}
                Ok(result) => return std::task::Poll::Ready(result),
                Err(_would_block) => {}
            }
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        self.shutdown_socket();
        std::task::Poll::Ready(Ok(()))
    }
}

#[cfg(unix)]
impl Drop for AsyncFdWriter {
    fn drop(&mut self) {
        self.shutdown_socket();
    }
}

/// Blocking file/socket writer wrapper that calls `shutdown(SHUT_WR)` on sockets when the write
/// side finishes or is dropped, so the peer receives EOF even if the read half still holds the fd.
#[cfg(unix)]
struct SocketAwareFileWriter {
    file: tokio::fs::File,
    raw_fd: std::os::fd::RawFd,
    is_socket: bool,
}

#[cfg(unix)]
impl SocketAwareFileWriter {
    fn new(std_file: std::fs::File, is_socket: bool) -> Self {
        use std::os::fd::AsRawFd;
        let raw_fd = std_file.as_raw_fd();
        Self {
            file: tokio::fs::File::from_std(std_file),
            raw_fd,
            is_socket,
        }
    }

    fn shutdown_socket(&self) {
        if self.is_socket {
            let _ = unsafe { libc::shutdown(self.raw_fd, libc::SHUT_WR) };
        }
    }
}

#[cfg(unix)]
impl AsyncWrite for SocketAwareFileWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.file).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.file).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let res = std::task::ready!(std::pin::Pin::new(&mut self.file).poll_shutdown(cx));
        self.shutdown_socket();
        std::task::Poll::Ready(res)
    }
}

#[cfg(unix)]
impl Drop for SocketAwareFileWriter {
    fn drop(&mut self) {
        self.shutdown_socket();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader with a thread of its own can look for space at the moment the channel closes.
    /// Nobody takes out the skipped messages any more, so this is the last thing that wakes it.
    /// The moment is short: a mistake here doesn't show in every run.
    #[test]
    fn closing_never_leaves_a_reader_waiting() {
        let started = std::time::Instant::now();
        while started.elapsed() < Duration::from_secs(2) {
            let queue = Arc::new(IncomingQueue::new(None, 16, 0));
            queue.push_control((0..16).map(|_| ControlEvent::Skipped {
                reason: SkipReason::NonJson,
                preview: Vec::new(),
            }));
            let start = Arc::new(std::sync::Barrier::new(2));
            let (reader_queue, reader_start) = (queue.clone(), start.clone());
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                reader_start.wait();
                io_runtime().block_on(reader_queue.wait_for_space());
                let _ = tx.send(());
            });
            start.wait();
            queue.set_discard_data();
            rx.recv_timeout(Duration::from_secs(5))
                .expect("the reader still waits");
        }
    }

    #[test]
    fn push_data_skips_on_accept_when_closed_or_failed() {
        let queue = OutgoingQueue::new();
        let mut accepted = 0usize;
        queue
            .push_data(b"{\"ok\":1}\n".to_vec(), None, || accepted += 1)
            .expect("open queue accepts");
        assert_eq!(accepted, 1);

        queue.mark_closing();
        assert!(matches!(
            queue.push_data(b"{\"rejected\":1}\n".to_vec(), None, || accepted += 1),
            Err(ChannelError::Closed(_))
        ));
        assert_eq!(accepted, 1);

        let failed_queue = OutgoingQueue::new();
        failed_queue.fail_all("Write failed".into());
        assert!(matches!(
            failed_queue.push_data(b"{\"rejected\":2}\n".to_vec(), None, || accepted += 1),
            Err(ChannelError::Closed(_))
        ));
        assert_eq!(accepted, 1);
    }
}
