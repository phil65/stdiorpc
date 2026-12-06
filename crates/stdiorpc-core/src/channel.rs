use std::collections::VecDeque;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, oneshot};

use crate::framing::{
    DEFAULT_MAX_FRAME_BYTES, DecodedSlice, FrameDecoder, Framing, SkipReason, encode_frame_into,
};
use crate::process::{SpawnConfig, spawn_child};
use crate::recorder::WireRecorder;
use crate::rpc::{RpcFrame, RpcId, encode_rpc_error, encode_rpc_notification, encode_rpc_request, encode_rpc_response, parse_rpc_frame};

const READ_CHUNK_SIZE: usize = 64 * 1024;
const WRITE_BATCH_TARGET: usize = 256 * 1024;
const MAX_STDERR_LINE_BYTES: usize = 64 * 1024;

pub type WakeCallback = Arc<dyn Fn() + Send + Sync>;

/// Dedicated single-threaded Tokio reactor shared by all channels in the process.
///
/// One thread keeps memory minimal (~2 MB), gives lock-free epoll/kqueue/IOCP multiplexing across
/// dozens of concurrent subprocesses, and ensures Linux `PR_SET_PDEATHSIG` tracks the host process
/// rather than a short-lived worker thread.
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
pub enum ChannelEvent {
    Frame(Vec<u8>),
    Rpc(RpcFrame),
    Stderr(String),
    Skipped {
        reason: SkipReason,
        preview: Vec<u8>,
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
            Self::Stderr(s) => s.len(),
            Self::Skipped { preview, .. } => preview.len(),
            Self::Eof { .. } => 8,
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
    Io(io::Error),
}

impl std::fmt::Display for ChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed(msg) => write!(f, "{msg}"),
            Self::Io(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ChannelError {}

enum OutgoingItem {
    Data(Vec<u8>),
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

    fn push_data(&self, bytes: Vec<u8>) -> Result<(), ChannelError> {
        let mut st = self.state.lock().unwrap();
        if let Some(err) = &st.error {
            return Err(ChannelError::Closed(err.clone()));
        }
        if st.closed {
            return Err(ChannelError::Closed("Channel closed".into()));
        }
        st.queue.push_back(OutgoingItem::Data(bytes));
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

    fn fail_all(&self, msg: String) {
        let mut st = self.state.lock().unwrap();
        if st.error.is_none() {
            st.error = Some(msg.clone());
        }
        st.closed = true;
        while let Some(item) = st.queue.pop_front() {
            if let OutgoingItem::Flush(tx) = item {
                let _ = tx.send(Err(msg.clone()));
            }
        }
        drop(st);
        self.notify.notify_one();
    }
}

struct IncomingState {
    events: VecDeque<ChannelEvent>,
    buffered_bytes: usize,
    notified: bool,
    eof: bool,
    waker: Option<WakeCallback>,
}

struct IncomingQueue {
    state: Mutex<IncomingState>,
    space_notify: Notify,
    max_frames: usize,
    max_bytes: usize,
}

impl IncomingQueue {
    fn new(waker: Option<WakeCallback>, max_frames: usize, max_bytes: usize) -> Self {
        Self {
            state: Mutex::new(IncomingState {
                events: VecDeque::with_capacity(64),
                buffered_bytes: 0,
                notified: false,
                eof: false,
                waker,
            }),
            space_notify: Notify::new(),
            max_frames: max_frames.max(16),
            max_bytes: max_bytes.max(64 * 1024),
        }
    }

    fn set_waker(&self, waker: Option<WakeCallback>) {
        let mut st = self.state.lock().unwrap();
        st.waker = waker;
        if !st.events.is_empty() && !st.notified {
            st.notified = true;
            if let Some(cb) = st.waker.clone() {
                drop(st);
                cb();
            }
        }
    }

    async fn wait_for_space(&self) {
        loop {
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

    fn push_many(&self, items: impl IntoIterator<Item = ChannelEvent>) {
        let waker_to_call = {
            let mut st = self.state.lock().unwrap();
            let mut pushed = false;
            for ev in items {
                if matches!(ev, ChannelEvent::Eof { .. }) {
                    st.eof = true;
                }
                st.buffered_bytes += ev.approx_bytes();
                st.events.push_back(ev);
                pushed = true;
            }
            if pushed && !st.notified {
                st.notified = true;
                st.waker.clone()
            } else {
                None
            }
        };
        if let Some(cb) = waker_to_call {
            cb();
        }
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
                st.notified = false;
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

struct CloseRequest {
    flush_timeout: Duration,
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
    closed: Arc<AtomicBool>,
    close_tx: Mutex<Option<oneshot::Sender<CloseRequest>>>,
}

impl StdioChannelCore {
    pub fn spawn(
        spawn_cfg: SpawnConfig,
        channel_cfg: ChannelConfig,
        waker: Option<WakeCallback>,
    ) -> Result<Self, ChannelError> {
        let recorder = match &channel_cfg.record_path {
            Some(path) => Some(Arc::new(WireRecorder::open(path).map_err(ChannelError::Io)?)),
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
            let (close_tx, mut close_rx) = oneshot::channel::<CloseRequest>();

            let writer_handle = tokio::spawn(run_writer(
                stdin,
                outgoing.clone(),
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

            // Lifecycle coordinator: handles graceful shutdown or natural child exit.
            let incoming_lc = incoming.clone();
            let outgoing_lc = outgoing.clone();
            let returncode_lc = returncode.clone();
            let closed_lc = closed.clone();
            let rec_lc = rec_clone.clone();
            tokio::spawn(async move {
                tokio::select! {
                    req = &mut close_rx => {
                        closed_lc.store(true, Ordering::Release);
                        let (flush_timeout, terminate_timeout, done_tx) = match req {
                            Ok(r) => (r.flush_timeout, r.terminate_timeout, Some(r.done)),
                            Err(_) => (Duration::from_millis(200), Duration::from_secs(1), None),
                        };
                        outgoing_lc.mark_closing();
                        let _ = tokio::time::timeout(flush_timeout, writer_handle).await;

                        // Wait briefly for child to exit on stdin EOF before escalating signals.
                        let half = (terminate_timeout / 2).max(Duration::from_millis(50));
                        let status = match tokio::time::timeout(half, managed.child.wait()).await {
                            Ok(Ok(s)) => Some(s),
                            _ => {
                                managed.terminate_graceful();
                                match tokio::time::timeout(terminate_timeout, managed.child.wait()).await {
                                    Ok(Ok(s)) => Some(s),
                                    _ => {
                                        managed.force_kill();
                                        managed.child.wait().await.ok()
                                    }
                                }
                            }
                        };
                        let code = status.and_then(|s| s.code());
                        if let Some(c) = code {
                            returncode_lc.store(c, Ordering::Release);
                        }
                        let _ = tokio::time::timeout(Duration::from_millis(200), stderr_handle).await;
                        reader_handle.abort();
                        if let Some(r) = &rec_lc {
                            r.flush();
                        }
                        incoming_lc.push_many([ChannelEvent::Eof { returncode: code }]);
                        if let Some(tx) = done_tx {
                            let _ = tx.send(code);
                        }
                    }
                    _ = eof_rx => {
                        // Stdout hit EOF naturally: wait briefly for child exit + stderr flush so
                        // `returncode` and `stderr_tail` are populated when Python observes EOF.
                        let status = match tokio::time::timeout(Duration::from_millis(300), managed.child.wait()).await {
                            Ok(Ok(s)) => Some(s),
                            _ => managed.child.try_wait().ok().flatten(),
                        };
                        let code = status.and_then(|s| s.code());
                        if let Some(c) = code {
                            returncode_lc.store(c, Ordering::Release);
                        }
                        let _ = tokio::time::timeout(Duration::from_millis(200), stderr_handle).await;
                        if let Some(r) = &rec_lc {
                            r.flush();
                        }
                        incoming_lc.push_many([ChannelEvent::Eof { returncode: code }]);

                        // Still wait for explicit close() if child stayed alive after closing stdout.
                        if let Ok(req) = close_rx.await {
                            closed_lc.store(true, Ordering::Release);
                            outgoing_lc.mark_closing();
                            let _ = tokio::time::timeout(req.flush_timeout, writer_handle).await;
                            let final_code = if returncode_lc.load(Ordering::Acquire) != NO_RETURNCODE {
                                Some(returncode_lc.load(Ordering::Acquire))
                            } else {
                                managed.terminate_graceful();
                                let st = match tokio::time::timeout(req.terminate_timeout, managed.child.wait()).await {
                                    Ok(Ok(s)) => Some(s),
                                    _ => {
                                        managed.force_kill();
                                        managed.child.wait().await.ok()
                                    }
                                };
                                let c = st.and_then(|s| s.code());
                                if let Some(val) = c {
                                    returncode_lc.store(val, Ordering::Release);
                                }
                                c
                            };
                            let _ = req.done.send(final_code);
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
                closed,
                close_tx: Mutex::new(Some(close_tx)),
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
        use std::os::fd::FromRawFd;

        // Dup both fds so closing this channel never unexpectedly closes caller-owned descriptors
        // unless the caller closes their original fds themselves.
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

        Self::from_owned_unix_fds(owned_r, owned_w, channel_cfg, waker)
    }

    /// Attaches to this process's own stdin/stdout without touching Python's `sys.stdin.buffer`.
    #[cfg(unix)]
    pub fn from_own_stdio(
        channel_cfg: ChannelConfig,
        waker: Option<WakeCallback>,
    ) -> Result<Self, ChannelError> {
        Self::from_raw_fds(libc::STDIN_FILENO, libc::STDOUT_FILENO, channel_cfg, waker)
    }

    #[cfg(unix)]
    fn from_owned_unix_fds(
        read_fd: std::os::fd::OwnedFd,
        write_fd: std::os::fd::OwnedFd,
        channel_cfg: ChannelConfig,
        waker: Option<WakeCallback>,
    ) -> Result<Self, ChannelError> {
        use std::os::fd::AsRawFd;

        let recorder = match &channel_cfg.record_path {
            Some(path) => Some(Arc::new(WireRecorder::open(path).map_err(ChannelError::Io)?)),
            None => None,
        };

        let read_is_fifo = is_fifo_fd(read_fd.as_raw_fd());
        let write_is_fifo = is_fifo_fd(write_fd.as_raw_fd());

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
            let (close_tx, mut close_rx) = oneshot::channel::<CloseRequest>();

            let writer_handle = if write_is_fifo {
                if let Err(e) = set_nonblocking(write_fd.as_raw_fd()) {
                    let _ = init_tx.send(Err(e));
                    return;
                }
                match tokio::net::unix::pipe::Sender::from_owned_fd(write_fd) {
                    Ok(sender) => tokio::spawn(run_writer(
                        sender,
                        outgoing.clone(),
                        stats.clone(),
                        rec_clone.clone(),
                    )),
                    Err(e) => {
                        let _ = init_tx.send(Err(e));
                        return;
                    }
                }
            } else {
                let file = tokio::fs::File::from_std(std::fs::File::from(write_fd));
                tokio::spawn(run_writer(
                    file,
                    outgoing.clone(),
                    stats.clone(),
                    rec_clone.clone(),
                ))
            };

            let (eof_tx, eof_rx) = oneshot::channel::<()>();
            let reader_handle = if read_is_fifo {
                if let Err(e) = set_nonblocking(read_fd.as_raw_fd()) {
                    let _ = init_tx.send(Err(e));
                    return;
                }
                match tokio::net::unix::pipe::Receiver::from_owned_fd(read_fd) {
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
                let file = tokio::fs::File::from_std(std::fs::File::from(read_fd));
                tokio::spawn(run_reader(
                    file,
                    cfg_clone.clone(),
                    incoming.clone(),
                    stats.clone(),
                    rec_clone.clone(),
                    Some(eof_tx),
                ))
            };

            let incoming_lc = incoming.clone();
            let outgoing_lc = outgoing.clone();
            let closed_lc = closed.clone();
            let rec_lc = rec_clone.clone();
            tokio::spawn(async move {
                tokio::select! {
                    req = &mut close_rx => {
                        closed_lc.store(true, Ordering::Release);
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
                        incoming_lc.push_many([ChannelEvent::Eof { returncode: None }]);
                        if let Some(tx) = done_tx {
                            let _ = tx.send(None);
                        }
                    }
                    _ = eof_rx => {
                        if let Some(r) = &rec_lc {
                            r.flush();
                        }
                        incoming_lc.push_many([ChannelEvent::Eof { returncode: None }]);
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
                closed,
                close_tx: Mutex::new(Some(close_tx)),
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

    /// Frames `payload` and enqueues it atomically for coalesced writing.
    pub fn send_nowait(&self, payload: &[u8]) -> Result<(), ChannelError> {
        if let Some(rec) = &self.recorder {
            rec.record("out", payload);
        }
        let mut framed = Vec::with_capacity(payload.len() + 32);
        encode_frame_into(self.framing, payload, &mut framed);
        self.stats.frames_out.fetch_add(1, Ordering::Relaxed);
        self.outgoing.push_data(framed)
    }

    pub fn send_rpc_request(
        &self,
        id: &RpcId,
        method: &str,
        params_json: Option<&[u8]>,
    ) -> Result<(), ChannelError> {
        let payload = encode_rpc_request(id, method, params_json);
        self.send_nowait(&payload)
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

    /// Drains up to `max_items` ready events in a single lock acquisition.
    /// Returns `(events, has_more)`.
    pub fn drain_batch(&self, max_items: usize) -> (Vec<ChannelEvent>, bool) {
        self.incoming.drain_batch(max_items)
    }

    /// Blocks until all frames queued before this call have been written to the OS pipe.
    pub fn flush_blocking(&self, timeout: Duration) -> Result<(), ChannelError> {
        let rx = self.outgoing.push_flush()?;
        let (tx_done, rx_done) = std::sync::mpsc::channel();
        io_runtime().spawn(async move {
            let res = match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(Ok(()))) => Ok(()),
                Ok(Ok(Err(msg))) => Err(ChannelError::Closed(msg)),
                Ok(Err(_)) => Err(ChannelError::Closed("Writer stopped".into())),
                Err(_) => Err(ChannelError::Closed("Flush timed out".into())),
            };
            let _ = tx_done.send(res);
        });
        rx_done
            .recv()
            .unwrap_or_else(|_| Err(ChannelError::Closed("Flush cancelled".into())))
    }

    /// Registers a non-blocking flush callback invoked on the Tokio thread once flushed.
    pub fn flush_with_callback(
        &self,
        timeout: Duration,
        callback: Box<dyn FnOnce(Result<(), String>) + Send>,
    ) -> Result<(), ChannelError> {
        let rx = self.outgoing.push_flush()?;
        io_runtime().spawn(async move {
            let res = match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(inner)) => inner,
                Ok(Err(_)) => Err("Writer stopped".into()),
                Err(_) => Err("Flush timed out".into()),
            };
            callback(res);
        });
        Ok(())
    }

    /// Closes the channel gracefully (flush -> close stdin -> SIGTERM -> SIGKILL), returning exit code.
    pub fn close_blocking(
        &self,
        flush_timeout: Duration,
        terminate_timeout: Duration,
    ) -> Option<i32> {
        let tx = self.close_tx.lock().unwrap().take();
        let Some(tx) = tx else {
            return self.returncode();
        };
        let (done_tx, done_rx) = oneshot::channel();
        let req = CloseRequest {
            flush_timeout,
            terminate_timeout,
            done: done_tx,
        };
        if tx.send(req).is_err() {
            return self.returncode();
        }
        let (sync_tx, sync_rx) = std::sync::mpsc::channel();
        io_runtime().spawn(async move {
            let code = done_rx.await.ok().flatten();
            let _ = sync_tx.send(code);
        });
        sync_rx.recv().ok().flatten()
    }

    /// Initiates close asynchronously and invokes `callback(returncode)` when teardown completes.
    pub fn close_with_callback(
        &self,
        flush_timeout: Duration,
        terminate_timeout: Duration,
        callback: Box<dyn FnOnce(Option<i32>) + Send>,
    ) {
        let tx = self.close_tx.lock().unwrap().take();
        let Some(tx) = tx else {
            callback(self.returncode());
            return;
        };
        let (done_tx, done_rx) = oneshot::channel();
        let req = CloseRequest {
            flush_timeout,
            terminate_timeout,
            done: done_tx,
        };
        if tx.send(req).is_err() {
            callback(self.returncode());
            return;
        }
        io_runtime().spawn(async move {
            let code = done_rx.await.ok().flatten();
            callback(code);
        });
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
        // Trigger non-blocking background cleanup if Python GC collects an unclosed channel.
        if let Some(tx) = self.close_tx.lock().unwrap().take() {
            let (done_tx, _done_rx) = oneshot::channel();
            let _ = tx.send(CloseRequest {
                flush_timeout: Duration::from_millis(100),
                terminate_timeout: Duration::from_millis(500),
                done: done_tx,
            });
        }
    }
}

async fn run_writer<W: AsyncWrite + Unpin>(
    mut writer: W,
    outgoing: Arc<OutgoingQueue>,
    stats: Arc<AtomicStats>,
    recorder: Option<Arc<WireRecorder>>,
) {
    let mut batch_buf = Vec::with_capacity(64 * 1024);
    let mut flushes: Vec<oneshot::Sender<Result<(), String>>> = Vec::new();

    loop {
        batch_buf.clear();
        flushes.clear();

        let should_exit = {
            let mut st = outgoing.state.lock().unwrap();
            while let Some(item) = st.queue.pop_front() {
                match item {
                    OutgoingItem::Data(bytes) => {
                        batch_buf.extend_from_slice(&bytes);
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
                outgoing.fail_all(msg);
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
                outgoing.fail_all(msg);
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
    // In `rpc_mode`, `parse_rpc_frame` validates JSON in one pass, so skip redundant validation in FrameDecoder.
    let mut decoder = FrameDecoder::with_options(
        cfg.framing,
        cfg.max_frame_bytes,
        cfg.skip_non_json,
        cfg.skip_non_json && !cfg.rpc_mode,
    );
    let mut read_buf = vec![0u8; READ_CHUNK_SIZE];
    let mut events = Vec::with_capacity(64);
    let rpc_mode = cfg.rpc_mode;

    loop {
        incoming.wait_for_space().await;

        let n = match reader.read(&mut read_buf).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };

        stats.bytes_in.fetch_add(n as u64, Ordering::Relaxed);
        decoder.push_with(&read_buf[..n], |item| {
            handle_decoded_slice(item, rpc_mode, &stats, recorder.as_deref(), &mut events);
        });
        if !events.is_empty() {
            incoming.push_many(events.drain(..));
        }
    }

    decoder.finish_with(|item| {
        handle_decoded_slice(item, rpc_mode, &stats, recorder.as_deref(), &mut events);
    });
    if !events.is_empty() {
        incoming.push_many(events.drain(..));
    }

    if let Some(tx) = eof_tx {
        let _ = tx.send(());
    }
}

fn handle_decoded_slice(
    item: DecodedSlice<'_>,
    rpc_mode: bool,
    stats: &AtomicStats,
    recorder: Option<&WireRecorder>,
    events: &mut Vec<ChannelEvent>,
) {
    match item {
        DecodedSlice::Frame(bytes) => {
            stats.frames_in.fetch_add(1, Ordering::Relaxed);
            if let Some(rec) = recorder {
                rec.record("in", bytes);
            }
            if rpc_mode {
                let frame = parse_rpc_frame(bytes);
                events.push(ChannelEvent::Rpc(frame));
            } else {
                events.push(ChannelEvent::Frame(bytes.to_vec()));
            }
        }
        DecodedSlice::Skipped { reason, preview } => {
            stats.skipped_frames.fetch_add(1, Ordering::Relaxed);
            events.push(ChannelEvent::Skipped { reason, preview });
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

    let emit_line = |raw: &[u8]| {
        let trimmed = raw.strip_suffix(b"\r").unwrap_or(raw);
        let text = String::from_utf8_lossy(trimmed).into_owned();
        if max_lines > 0 {
            let mut q = tail.lock().unwrap();
            if q.len() >= max_lines {
                q.pop_front();
            }
            q.push_back(text.clone());
        }
        if let Some(sink) = &event_sink {
            sink.push_many([ChannelEvent::Stderr(text)]);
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
        while !slice.is_empty() {
            if let Some(nl) = memchr::memchr(b'\n', slice) {
                let piece = &slice[..nl];
                if line_buf.is_empty() {
                    emit_line(piece);
                } else {
                    let take = piece.len().min(MAX_STDERR_LINE_BYTES.saturating_sub(line_buf.len()));
                    line_buf.extend_from_slice(&piece[..take]);
                    emit_line(&line_buf);
                    line_buf.clear();
                }
                slice = &slice[nl + 1..];
            } else {
                let remaining_cap = MAX_STDERR_LINE_BYTES.saturating_sub(line_buf.len());
                if remaining_cap > 0 {
                    let take = slice.len().min(remaining_cap);
                    line_buf.extend_from_slice(&slice[..take]);
                }
                if line_buf.len() >= MAX_STDERR_LINE_BYTES {
                    emit_line(&line_buf);
                    line_buf.clear();
                }
                break;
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
