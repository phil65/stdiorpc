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

/// Dedicated single-threaded Tokio reactor shared by all channels in the process.
pub fn io_runtime() -> &'static tokio::runtime::Handle {
    static HANDLE: OnceLock<tokio::runtime::Handle> = OnceLock::new();
    HANDLE.get_or_init(|| {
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
        rx.recv().expect("stdiorpc-io thread failed to initialize")
    })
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
    WriteFailed {
        request_ids: Vec<RpcId>,
        error: String,
    },
}

#[derive(Debug, Clone)]
pub enum ChannelEvent {
    Frame(Vec<u8>),
    Rpc(RpcFrame),
    ProcessExited { returncode: Option<i32> },
    Eof { returncode: Option<i32> },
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
            Self::ProcessExited { .. } | Self::Eof { .. } => 8,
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
    Io(io::Error),
}

impl std::fmt::Display for ChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed(msg) | Self::Timeout(msg) => write!(f, "{msg}"),
            Self::Io(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ChannelError {}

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

    fn push_data(&self, bytes: Vec<u8>, request_id: Option<RpcId>) -> Result<(), ChannelError> {
        let mut st = self.state.lock().unwrap();
        if let Some(err) = &st.error {
            return Err(ChannelError::Closed(err.clone()));
        }
        if st.closed {
            return Err(ChannelError::Closed("Channel closed".into()));
        }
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

struct IncomingState {
    events: VecDeque<ChannelEvent>,
    control: VecDeque<ControlEvent>,
    buffered_bytes: usize,
    data_notified: bool,
    control_notified: bool,
    eof: bool,
    waker: Option<WakeCallback>,
}

struct IncomingQueue {
    state: Mutex<IncomingState>,
    space_notify: Notify,
    discard_data: AtomicBool,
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
                data_notified: false,
                control_notified: false,
                eof: false,
                waker,
            }),
            space_notify: Notify::new(),
            discard_data: AtomicBool::new(false),
            max_frames: max_frames.max(16),
            max_bytes: max_bytes.max(64 * 1024),
        }
    }

    fn set_discard_data(&self) {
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

    async fn wait_for_space(&self) {
        loop {
            if self.is_discarding() {
                return;
            }
            let notified = self.space_notify.notified();
            {
                let st = self.state.lock().unwrap();
                if st.events.len() < self.max_frames && st.buffered_bytes < self.max_bytes {
                    return;
                }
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
            if pushed && !st.data_notified {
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

    fn drain_control(&self) -> Vec<ControlEvent> {
        let mut st = self.state.lock().unwrap();
        st.control_notified = false;
        st.control.drain(..).collect()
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
            self.space_notify.notify_one();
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
        let recorder = match &channel_cfg.record_path {
            Some(path) => Some(Arc::new(
                WireRecorder::open(path).map_err(ChannelError::Io)?,
            )),
            None => None,
        };

        let rt = io_runtime();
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

            let writer_handle = tokio::spawn(run_writer(
                stdin,
                outgoing.clone(),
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
            let closed_lc = closed.clone();
            let rec_lc = rec_clone.clone();
            tokio::spawn(async move {
                let mut stderr_handle = Some(stderr_handle);
                let mut reader_handle = Some(reader_handle);
                let mut writer_handle = Some(writer_handle);
                let mut child_exited = false;
                let mut exit_code: Option<i32> = None;
                let mut exit_notice_sent = false;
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
                            exit_code = res.ok().and_then(exit_status_code);
                            finish_exit(exit_code, &returncode_lc, &exit_tx);
                            // Like a service manager: once the child is gone, what it left in
                            // its process group is stopped too (this also ends a stdout that a
                            // leftover grandchild kept open).
                            managed.start_sweep(DEFAULT_GROUP_GRACE);
                            // Give the stdout reader a brief window to drain any final bytes
                            // written before exit; if stdout is still held open (e.g. a daemon
                            // or `kill_on_exit=False`), notify RPC channels that the peer exited.
                            exit_grace.as_mut().reset(
                                tokio::time::Instant::now() + Duration::from_millis(200),
                            );
                        }
                        () = &mut exit_grace, if child_exited && !exit_notice_sent => {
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
                                let _ = tokio::time::timeout(flush_timeout, wh).await;
                            }

                            let status = shutdown_child(&mut managed, graceful_timeout, terminate_timeout).await;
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
                                        outgoing_lc.mark_closing();
                                        if let Some(wh) = writer_handle.take() {
                                            let _ = tokio::time::timeout(req.flush_timeout, wh).await;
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
                                        exit_code = res.ok().and_then(exit_status_code);
                                        if let Some(sh) = stderr_handle.take() {
                                            let _ = tokio::time::timeout(Duration::from_millis(250), sh).await;
                                        }
                                        finish_exit(exit_code, &returncode_lc, &exit_tx);
                                        managed.start_sweep(DEFAULT_GROUP_GRACE);
                                    }
                                    req = &mut close_rx => {
                                        closed_lc.store(true, Ordering::Release);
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
                                            let _ = tokio::time::timeout(flush_timeout, wh).await;
                                        }
                                        let status = shutdown_child(&mut managed, graceful_timeout, terminate_timeout).await;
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

    /// Attaches to pre-existing Unix pipe file descriptors (takes ownership of dup'd copies).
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

        let recorder = match &channel_cfg.record_path {
            Some(path) => Some(Arc::new(
                WireRecorder::open(path).map_err(ChannelError::Io)?,
            )),
            None => None,
        };

        let read_is_fifo = allow_nonblocking_fifo && is_fifo_fd(owned_r.as_raw_fd());
        let write_is_fifo = allow_nonblocking_fifo && is_fifo_fd(owned_w.as_raw_fd());

        let rt = io_runtime();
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

            let writer_handle = if write_is_fifo {
                if let Err(e) = set_nonblocking(owned_w.as_raw_fd()) {
                    let _ = init_tx.send(Err(e));
                    return;
                }
                match tokio::net::unix::pipe::Sender::from_owned_fd(owned_w) {
                    Ok(sender) => tokio::spawn(run_writer(
                        sender,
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
            } else {
                let file = tokio::fs::File::from_std(std::fs::File::from(owned_w));
                tokio::spawn(run_writer(
                    file,
                    outgoing.clone(),
                    incoming.clone(),
                    stats.clone(),
                    rec_clone.clone(),
                ))
            };

            let (eof_tx, eof_rx) = oneshot::channel::<()>();
            let reader_handle = if read_is_fifo {
                if let Err(e) = set_nonblocking(owned_r.as_raw_fd()) {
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
                        let _ = init_tx.send(Err(e));
                        return;
                    }
                }
            } else {
                // Blocking fd read on a dedicated daemon thread avoids blocking Tokio's pool
                // and avoids setting O_NONBLOCK on shared stdio descriptors.
                let std_file = std::fs::File::from(owned_r);
                let cfg_r = cfg_clone.clone();
                let inc_r = incoming.clone();
                let stats_r = stats.clone();
                let rec_r = rec_clone.clone();
                tokio::spawn(async move {
                    let _ = std::thread::Builder::new()
                        .name("stdiorpc-fd-in".into())
                        .spawn(move || {
                            run_blocking_reader(std_file, cfg_r, inc_r, stats_r, rec_r, eof_tx);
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
                        let (flush_timeout, done_tx) = match req {
                            Ok(r) => (r.flush_timeout, Some(r.done)),
                            Err(_) => (Duration::from_millis(200), None),
                        };
                        outgoing_lc.mark_closing();
                        let _ = tokio::time::timeout(flush_timeout, writer_handle).await;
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
                        if let Ok(req) = close_rx.await {
                            closed_lc.store(true, Ordering::Release);
                            outgoing_lc.mark_closing();
                            let _ = tokio::time::timeout(req.flush_timeout, writer_handle).await;
                            let _ = req.done.send(None);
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
        if let Some(rec) = &self.recorder {
            rec.record("out", payload);
        }
        let mut framed = Vec::with_capacity(payload.len() + 32);
        encode_frame_into(self.framing, payload, &mut framed);
        self.stats.frames_out.fetch_add(1, Ordering::Relaxed);
        self.outgoing.push_data(framed, request_id)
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
        let payload = encode_rpc_request(id, method, params_json);
        self.send_nowait_with_id(&payload, Some(id.clone()))
    }

    pub fn send_rpc_notification(
        &self,
        method: &str,
        params_json: Option<&[u8]>,
    ) -> Result<(), ChannelError> {
        let payload = encode_rpc_notification(method, params_json);
        self.send_nowait(&payload)
    }

    pub fn send_rpc_response(&self, id: &RpcId, result_json: &[u8]) -> Result<(), ChannelError> {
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
        let payload = encode_rpc_error(id, code, message, data_json);
        self.send_nowait(&payload)
    }

    /// Drains all pending control events (`Stderr`, `Skipped`) independently of data backpressure.
    pub fn drain_control(&self) -> Vec<ControlEvent> {
        self.incoming.drain_control()
    }

    /// Drains up to `max_items` ready data/EOF events in a single lock acquisition.
    /// Returns `(events, has_more)`.
    pub fn drain_batch(&self, max_items: usize) -> (Vec<ChannelEvent>, bool) {
        self.incoming.drain_batch(max_items)
    }

    pub fn flush_blocking(&self, timeout: Duration) -> Result<(), ChannelError> {
        let rx = self.outgoing.push_flush()?;
        let (tx_done, rx_done) = std::sync::mpsc::channel();
        io_runtime().spawn(async move {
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
        let rx = self.outgoing.push_flush()?;
        io_runtime().spawn(async move {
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
    ) {
        let mut rx = self.exit_rx.clone();
        if let Some(code) = *rx.borrow() {
            callback(Ok(code));
            return;
        }
        io_runtime().spawn(async move {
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
        let closed = self.request_close(flush_timeout, graceful_timeout, terminate_timeout);
        let (sync_tx, sync_rx) = std::sync::mpsc::channel();
        io_runtime().spawn(async move {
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
        let closed = self.request_close(flush_timeout, graceful_timeout, terminate_timeout);
        io_runtime().spawn(async move { callback(closed.await) });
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

async fn run_writer<W: AsyncWrite + Unpin>(
    mut writer: W,
    outgoing: Arc<OutgoingQueue>,
    incoming: Arc<IncomingQueue>,
    stats: Arc<AtomicStats>,
    recorder: Option<Arc<WireRecorder>>,
) {
    let mut batch_buf = Vec::with_capacity(64 * 1024);
    let mut batch_req_ids: Vec<RpcId> = Vec::new();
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
                            batch_req_ids.push(id);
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
            if let Err(err) = writer.write_all(&batch_buf).await {
                let msg = format!("Write failed: {err}");
                for tx in flushes.drain(..) {
                    let _ = tx.send(Err(msg.clone()));
                }
                let mut failed_ids = std::mem::take(&mut batch_req_ids);
                failed_ids.extend(outgoing.fail_all(msg.clone()));
                if !failed_ids.is_empty() {
                    incoming.push_control([ControlEvent::WriteFailed {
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
        }

        if !flushes.is_empty() {
            if let Err(err) = writer.flush().await {
                let msg = format!("Flush failed: {err}");
                for tx in flushes.drain(..) {
                    let _ = tx.send(Err(msg.clone()));
                }
                let failed_ids = outgoing.fail_all(msg.clone());
                if !failed_ids.is_empty() {
                    incoming.push_control([ControlEvent::WriteFailed {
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
    cfg: ChannelConfig,
    incoming: Arc<IncomingQueue>,
    stats: Arc<AtomicStats>,
    recorder: Option<Arc<WireRecorder>>,
    eof_tx: oneshot::Sender<()>,
) {
    use std::io::Read;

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
        let n = match file.read(&mut read_buf) {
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
