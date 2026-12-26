use std::collections::HashMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pyo3::exceptions::{
    PyBrokenPipeError, PyConnectionError, PyFileExistsError, PyFileNotFoundError, PyOSError,
    PyPermissionError, PyRuntimeError, PyTimeoutError, PyValueError,
};
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBool, PyBytes, PyFloat, PyInt, PyList, PyString, PyTuple};
use stdiorpc_core::{
    ChannelConfig, ChannelError, ChannelEvent, ControlEvent, DEFAULT_MAX_FRAME_BYTES, Framing,
    RpcFrame, RpcId, SpawnConfig, StdioChannelCore, WakeCallback,
    is_windows_batch_path as core_is_win_batch, terminate_all_groups,
};

const FRAMING_NDJSON: u8 = 0;
const FRAMING_CONTENT_LENGTH: u8 = 1;

const EV_STDERR: u8 = 1;
const EV_SKIPPED: u8 = 2;
const EV_EOF: u8 = 3;
const EV_PROCESS_EXITED: u8 = 4;
const EV_WRITE_FAILED: u8 = 5;

const RPC_NOTIFICATION: u8 = 10;
const RPC_REQUEST: u8 = 11;
const RPC_INVALID_ID_REQUEST: u8 = 12;
const RPC_INVALID_METHOD: u8 = 13;
const RPC_RESPONSE_OK: u8 = 14;
const RPC_RESPONSE_ERR: u8 = 15;
const RPC_BATCH: u8 = 16;
const RPC_INVALID: u8 = 17;

fn parse_framing(code: u8) -> PyResult<Framing> {
    match code {
        FRAMING_NDJSON => Ok(Framing::Ndjson),
        FRAMING_CONTENT_LENGTH => Ok(Framing::ContentLength),
        _ => Err(PyValueError::new_err(format!(
            "Unknown framing code: {code}"
        ))),
    }
}

fn channel_err_to_py(err: ChannelError) -> PyErr {
    match err {
        ChannelError::Closed(msg) => PyConnectionError::new_err(msg),
        ChannelError::Timeout(msg) => PyTimeoutError::new_err(msg),
        ChannelError::Forked(msg) => PyRuntimeError::new_err(msg),
        ChannelError::InvalidJson(msg) => PyValueError::new_err(msg),
        ChannelError::Io(io_err) => {
            if let Some(code) = io_err.raw_os_error() {
                let msg = io_err.to_string();
                match io_err.kind() {
                    std::io::ErrorKind::NotFound => PyFileNotFoundError::new_err((code, msg)),
                    std::io::ErrorKind::PermissionDenied => PyPermissionError::new_err((code, msg)),
                    std::io::ErrorKind::BrokenPipe => PyBrokenPipeError::new_err((code, msg)),
                    std::io::ErrorKind::AlreadyExists => PyFileExistsError::new_err((code, msg)),
                    _ => PyOSError::new_err((code, msg)),
                }
            } else {
                io_err.into()
            }
        }
    }
}

/// Set by the exit hook: from then on the I/O thread no longer calls into Python.
static EXITING: AtomicBool = AtomicBool::new(false);

/// Runs `f` with the GIL from the I/O thread, unless the interpreter is exiting. Children
/// dying at exit still produce events and callbacks; attaching to an interpreter that is
/// being torn down can crash the process (seen on macOS), and nothing is waiting anymore.
fn attach_unless_exiting(f: impl FnOnce(Python<'_>)) {
    // SAFETY: `Py_IsFinalizing` only reads the runtime state and needs no thread state.
    if EXITING.load(Ordering::Acquire) || unsafe { pyo3::ffi::Py_IsFinalizing() } != 0 {
        return;
    }
    Python::attach(f);
}

/// At interpreter exit the I/O thread no longer calls into Python, so a callback given to it
/// would never run. A later exit hook that still flushes or closes a channel therefore waits
/// here, on its own thread, for the I/O thread's answer.
fn wait_for_io<T: Send + 'static>(
    py: Python<'_>,
    start: impl FnOnce(Box<dyn FnOnce(T) + Send>) + Send,
) -> Option<T> {
    let (tx, rx) = std::sync::mpsc::channel();
    py.detach(move || {
        start(Box::new(move |answer| {
            let _ = tx.send(answer);
        }));
        rx.recv().ok()
    })
}

/// The arguments of `flush_async`'s callback: the error message, if any, and whether it is a
/// timeout.
fn flush_answer(result: Result<(), ChannelError>) -> (Option<String>, bool) {
    match result {
        Ok(()) => (None, false),
        Err(err) => (
            Some(err.to_string()),
            matches!(err, ChannelError::Timeout(_)),
        ),
    }
}

fn wrap_waker(on_wake: Option<Bound<'_, PyAny>>) -> Option<WakeCallback> {
    on_wake.map(|cb| {
        let owned = cb.unbind();
        let wake: WakeCallback = Arc::new(move || {
            attach_unless_exiting(|py| {
                let _ = owned.call0(py);
            });
        });
        wake
    })
}

fn extract_rpc_id(obj: &Bound<'_, PyAny>) -> PyResult<RpcId> {
    if obj.is_none() {
        return Ok(RpcId::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        return Err(PyValueError::new_err("JSON-RPC id cannot be a bool"));
    }
    if let Ok(i) = obj.cast::<PyInt>() {
        if let Ok(n) = i.extract::<i64>() {
            return Ok(RpcId::Int(n));
        }
        return Ok(RpcId::BigInt(i.str()?.to_str()?.to_owned()));
    }
    if let Ok(f) = obj.cast::<PyFloat>() {
        let val = f.value();
        if !val.is_finite() {
            return Err(PyValueError::new_err(
                "JSON-RPC id cannot be NaN or infinity",
            ));
        }
        let mut s = format!("{val:?}");
        if s == "-0.0" {
            s = "0.0".into();
        }
        return Ok(RpcId::Number(s));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return Ok(RpcId::Str(s.to_str()?.to_owned()));
    }
    Err(PyValueError::new_err(
        "JSON-RPC id must be int, float, str, or None",
    ))
}

fn rpc_id_to_py(py: Python<'_>, id: &RpcId) -> Py<PyAny> {
    match id {
        RpcId::Int(n) => n.into_pyobject(py).unwrap().into_any().unbind(),
        RpcId::BigInt(s) => {
            if let Ok(c) = std::ffi::CString::new(s.as_str()) {
                // SAFETY: `c` is a valid NUL-terminated decimal integer literal.
                let ptr =
                    unsafe { pyo3::ffi::PyLong_FromString(c.as_ptr(), std::ptr::null_mut(), 10) };
                if !ptr.is_null() {
                    // SAFETY: `PyLong_FromString` returned a new owned reference.
                    return unsafe { Bound::from_owned_ptr(py, ptr) }.unbind();
                }
                unsafe { pyo3::ffi::PyErr_Clear() };
            }
            py.None()
        }
        RpcId::Number(s) => s.parse::<f64>().ok().filter(|f| f.is_finite()).map_or_else(
            || py.None(),
            |f| f.into_pyobject(py).unwrap().into_any().unbind(),
        ),
        RpcId::Str(s) => PyString::new(py, s).into_any().unbind(),
        RpcId::Null | RpcId::Invalid => py.None(),
    }
}

fn control_to_py(py: Python<'_>, ev: ControlEvent) -> PyResult<Py<PyAny>> {
    match ev {
        ControlEvent::Stderr(line) => {
            let tup = PyTuple::new(
                py,
                [
                    EV_STDERR.into_pyobject(py)?.into_any().unbind(),
                    PyString::new(py, &line).into_any().unbind(),
                ],
            )?;
            Ok(tup.into_any().unbind())
        }
        ControlEvent::Skipped { reason, preview } => {
            let tup = PyTuple::new(
                py,
                [
                    EV_SKIPPED.into_pyobject(py)?.into_any().unbind(),
                    PyString::new(py, reason.as_str()).into_any().unbind(),
                    PyBytes::new(py, &preview).into_any().unbind(),
                ],
            )?;
            Ok(tup.into_any().unbind())
        }
    }
}

fn event_to_py(py: Python<'_>, ev: ChannelEvent) -> PyResult<Py<PyAny>> {
    match ev {
        ChannelEvent::Frame(bytes) => Ok(PyBytes::new(py, &bytes).into_any().unbind()),
        ChannelEvent::WriteFailed { request_ids, error } => {
            let ids = PyList::new(py, request_ids.iter().map(|id| rpc_id_to_py(py, id)))?;
            let tup = PyTuple::new(
                py,
                [
                    EV_WRITE_FAILED.into_pyobject(py)?.into_any().unbind(),
                    ids.into_any().unbind(),
                    PyString::new(py, &error).into_any().unbind(),
                ],
            )?;
            Ok(tup.into_any().unbind())
        }
        ChannelEvent::ProcessExited { returncode } => {
            let code_obj = match returncode {
                Some(c) => c.into_pyobject(py)?.into_any().unbind(),
                None => py.None(),
            };
            let tup = PyTuple::new(
                py,
                [
                    EV_PROCESS_EXITED.into_pyobject(py)?.into_any().unbind(),
                    code_obj,
                ],
            )?;
            Ok(tup.into_any().unbind())
        }
        ChannelEvent::Eof { returncode } => {
            let code_obj = match returncode {
                Some(c) => c.into_pyobject(py)?.into_any().unbind(),
                None => py.None(),
            };
            let tup = PyTuple::new(
                py,
                [EV_EOF.into_pyobject(py)?.into_any().unbind(), code_obj],
            )?;
            Ok(tup.into_any().unbind())
        }
        ChannelEvent::Rpc(rpc) => match rpc {
            RpcFrame::Notification { method, params } => {
                let p_obj = match params {
                    Some(b) => PyBytes::new(py, &b).into_any().unbind(),
                    None => py.None(),
                };
                let tup = PyTuple::new(
                    py,
                    [
                        RPC_NOTIFICATION.into_pyobject(py)?.into_any().unbind(),
                        py.None(),
                        PyString::new(py, &method).into_any().unbind(),
                        p_obj,
                    ],
                )?;
                Ok(tup.into_any().unbind())
            }
            RpcFrame::Request { id, method, params } => {
                let tag = if matches!(id, RpcId::Invalid) {
                    RPC_INVALID_ID_REQUEST
                } else {
                    RPC_REQUEST
                };
                let p_obj = match params {
                    Some(b) => PyBytes::new(py, &b).into_any().unbind(),
                    None => py.None(),
                };
                let tup = PyTuple::new(
                    py,
                    [
                        tag.into_pyobject(py)?.into_any().unbind(),
                        rpc_id_to_py(py, &id),
                        PyString::new(py, &method).into_any().unbind(),
                        p_obj,
                    ],
                )?;
                Ok(tup.into_any().unbind())
            }
            RpcFrame::InvalidMethodRequest { id } => {
                let tup = PyTuple::new(
                    py,
                    [
                        RPC_INVALID_METHOD.into_pyobject(py)?.into_any().unbind(),
                        rpc_id_to_py(py, &id),
                        py.None(),
                        py.None(),
                    ],
                )?;
                Ok(tup.into_any().unbind())
            }
            RpcFrame::ResponseOk { id, result } => {
                let tup = PyTuple::new(
                    py,
                    [
                        RPC_RESPONSE_OK.into_pyobject(py)?.into_any().unbind(),
                        rpc_id_to_py(py, &id),
                        py.None(),
                        PyBytes::new(py, &result).into_any().unbind(),
                    ],
                )?;
                Ok(tup.into_any().unbind())
            }
            RpcFrame::ResponseErr { id, error } => {
                let tup = PyTuple::new(
                    py,
                    [
                        RPC_RESPONSE_ERR.into_pyobject(py)?.into_any().unbind(),
                        rpc_id_to_py(py, &id),
                        py.None(),
                        PyBytes::new(py, &error).into_any().unbind(),
                    ],
                )?;
                Ok(tup.into_any().unbind())
            }
            RpcFrame::Batch => {
                let tup = PyTuple::new(
                    py,
                    [
                        RPC_BATCH.into_pyobject(py)?.into_any().unbind(),
                        py.None(),
                        py.None(),
                        py.None(),
                    ],
                )?;
                Ok(tup.into_any().unbind())
            }
            RpcFrame::Invalid(raw) => {
                let tup = PyTuple::new(
                    py,
                    [
                        RPC_INVALID.into_pyobject(py)?.into_any().unbind(),
                        py.None(),
                        py.None(),
                        PyBytes::new(py, &raw).into_any().unbind(),
                    ],
                )?;
                Ok(tup.into_any().unbind())
            }
        },
    }
}

#[pyclass(frozen, module = "stdiorpc._core")]
struct NativeChannel {
    inner: StdioChannelCore,
}

#[pymethods]
impl NativeChannel {
    #[staticmethod]
    #[pyo3(signature = (
        program,
        args,
        *,
        cwd=None,
        env=None,
        env_remove=None,
        clear_env=false,
        uid=None,
        gid=None,
        framing=FRAMING_NDJSON,
        max_frame_bytes=DEFAULT_MAX_FRAME_BYTES,
        skip_non_json=true,
        rpc_mode=false,
        stderr_tail_lines=200,
        emit_stderr_events=false,
        max_incoming_frames=4096,
        max_incoming_bytes=67108864,
        record_path=None,
        kill_on_exit=true,
        reject_windows_batch=true,
        on_wake=None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn spawn(
        py: Python<'_>,
        program: OsString,
        args: Vec<OsString>,
        cwd: Option<PathBuf>,
        env: Option<HashMap<OsString, OsString>>,
        env_remove: Option<Vec<OsString>>,
        clear_env: bool,
        uid: Option<u32>,
        gid: Option<u32>,
        framing: u8,
        max_frame_bytes: usize,
        skip_non_json: bool,
        rpc_mode: bool,
        stderr_tail_lines: usize,
        emit_stderr_events: bool,
        max_incoming_frames: usize,
        max_incoming_bytes: usize,
        record_path: Option<PathBuf>,
        kill_on_exit: bool,
        reject_windows_batch: bool,
        on_wake: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let spawn_cfg = SpawnConfig {
            program,
            args,
            cwd,
            env: env.unwrap_or_default(),
            env_remove: env_remove.unwrap_or_default(),
            clear_env,
            uid,
            gid,
            kill_on_exit,
            reject_windows_batch,
        };
        let channel_cfg = ChannelConfig {
            framing: parse_framing(framing)?,
            max_frame_bytes,
            skip_non_json,
            rpc_mode,
            stderr_tail_lines,
            emit_stderr_events,
            max_incoming_frames,
            max_incoming_bytes,
            record_path,
        };
        let waker = wrap_waker(on_wake);
        let inner = py
            .detach(|| StdioChannelCore::spawn(spawn_cfg, channel_cfg, waker))
            .map_err(channel_err_to_py)?;
        Ok(Self { inner })
    }

    #[cfg(unix)]
    #[staticmethod]
    #[pyo3(signature = (
        *,
        framing=FRAMING_NDJSON,
        max_frame_bytes=DEFAULT_MAX_FRAME_BYTES,
        skip_non_json=true,
        rpc_mode=false,
        max_incoming_frames=4096,
        max_incoming_bytes=67108864,
        record_path=None,
        on_wake=None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn from_own_stdio(
        py: Python<'_>,
        framing: u8,
        max_frame_bytes: usize,
        skip_non_json: bool,
        rpc_mode: bool,
        max_incoming_frames: usize,
        max_incoming_bytes: usize,
        record_path: Option<PathBuf>,
        on_wake: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let channel_cfg = ChannelConfig {
            framing: parse_framing(framing)?,
            max_frame_bytes,
            skip_non_json,
            rpc_mode,
            stderr_tail_lines: 0,
            emit_stderr_events: false,
            max_incoming_frames,
            max_incoming_bytes,
            record_path,
        };
        let waker = wrap_waker(on_wake);
        let inner = py
            .detach(|| StdioChannelCore::from_own_stdio(channel_cfg, waker))
            .map_err(channel_err_to_py)?;
        Ok(Self { inner })
    }

    #[cfg(unix)]
    #[staticmethod]
    #[pyo3(signature = (
        read_fd,
        write_fd,
        *,
        framing=FRAMING_NDJSON,
        max_frame_bytes=DEFAULT_MAX_FRAME_BYTES,
        skip_non_json=true,
        rpc_mode=false,
        max_incoming_frames=4096,
        max_incoming_bytes=67108864,
        record_path=None,
        on_wake=None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn from_raw_fds(
        py: Python<'_>,
        read_fd: i32,
        write_fd: i32,
        framing: u8,
        max_frame_bytes: usize,
        skip_non_json: bool,
        rpc_mode: bool,
        max_incoming_frames: usize,
        max_incoming_bytes: usize,
        record_path: Option<PathBuf>,
        on_wake: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let channel_cfg = ChannelConfig {
            framing: parse_framing(framing)?,
            max_frame_bytes,
            skip_non_json,
            rpc_mode,
            stderr_tail_lines: 0,
            emit_stderr_events: false,
            max_incoming_frames,
            max_incoming_bytes,
            record_path,
        };
        let waker = wrap_waker(on_wake);
        let inner = py
            .detach(|| StdioChannelCore::from_raw_fds(read_fd, write_fd, channel_cfg, waker))
            .map_err(channel_err_to_py)?;
        Ok(Self { inner })
    }

    fn set_waker(&self, on_wake: Option<Bound<'_, PyAny>>) {
        self.inner.set_waker(wrap_waker(on_wake));
    }

    fn close_stdin(&self) {
        self.inner.close_stdin();
    }

    fn send_nowait(&self, payload: &[u8]) -> PyResult<()> {
        self.inner.send_nowait(payload).map_err(channel_err_to_py)
    }

    #[pyo3(signature = (id, method, params=None))]
    fn send_rpc_request(
        &self,
        id: &Bound<'_, PyAny>,
        method: &str,
        params: Option<&[u8]>,
    ) -> PyResult<()> {
        let rpc_id = extract_rpc_id(id)?;
        self.inner
            .send_rpc_request(&rpc_id, method, params)
            .map_err(channel_err_to_py)
    }

    #[pyo3(signature = (method, params=None))]
    fn send_rpc_notification(&self, method: &str, params: Option<&[u8]>) -> PyResult<()> {
        self.inner
            .send_rpc_notification(method, params)
            .map_err(channel_err_to_py)
    }

    fn send_rpc_response(&self, id: &Bound<'_, PyAny>, result: &[u8]) -> PyResult<()> {
        let rpc_id = extract_rpc_id(id)?;
        self.inner
            .send_rpc_response(&rpc_id, result)
            .map_err(channel_err_to_py)
    }

    #[pyo3(signature = (id, code, message, data=None))]
    fn send_rpc_error(
        &self,
        id: &Bound<'_, PyAny>,
        code: i64,
        message: &str,
        data: Option<&[u8]>,
    ) -> PyResult<()> {
        let rpc_id = extract_rpc_id(id)?;
        self.inner
            .send_rpc_error(&rpc_id, code, message, data)
            .map_err(channel_err_to_py)
    }

    #[pyo3(signature = (max_items=None))]
    fn drain_control<'py>(
        &self,
        py: Python<'py>,
        max_items: Option<usize>,
    ) -> PyResult<(Bound<'py, PyList>, bool)> {
        let (items, has_more) = self.inner.drain_control(max_items.unwrap_or(usize::MAX));
        let mut py_items = Vec::with_capacity(items.len());
        for ev in items {
            py_items.push(control_to_py(py, ev)?);
        }
        Ok((PyList::new(py, py_items)?, has_more))
    }

    #[pyo3(signature = (max_items=64))]
    fn drain_batch<'py>(
        &self,
        py: Python<'py>,
        max_items: usize,
    ) -> PyResult<(Bound<'py, PyList>, bool)> {
        let (events, has_more) = self.inner.drain_batch(max_items);
        let mut py_items = Vec::with_capacity(events.len());
        for ev in events {
            py_items.push(event_to_py(py, ev)?);
        }
        let list = PyList::new(py, py_items)?;
        Ok((list, has_more))
    }

    fn flush_async(&self, timeout_ms: u64, on_done: Bound<'_, PyAny>) -> PyResult<()> {
        if EXITING.load(Ordering::Acquire) {
            let answer = wait_for_io(on_done.py(), |cb| {
                // On an error `cb` is dropped: no answer.
                let _ = self
                    .inner
                    .flush_with_callback(Duration::from_millis(timeout_ms), cb);
            });
            let result =
                answer.unwrap_or_else(|| Err(ChannelError::Closed("Channel is closed".into())));
            on_done.call1(flush_answer(result))?;
            return Ok(());
        }
        let cb = on_done.unbind();
        self.inner
            .flush_with_callback(
                Duration::from_millis(timeout_ms),
                Box::new(move |res| {
                    attach_unless_exiting(|py| {
                        let _ = cb.call1(py, flush_answer(res));
                    });
                }),
            )
            .map_err(channel_err_to_py)
    }

    #[pyo3(signature = (timeout_ms, on_done))]
    fn wait_async(&self, timeout_ms: Option<u64>, on_done: Bound<'_, PyAny>) -> PyResult<()> {
        if EXITING.load(Ordering::Acquire) {
            // This blocks the event loop too, so never without a limit.
            let timeout = Duration::from_millis(timeout_ms.unwrap_or(5000));
            let answer = wait_for_io(on_done.py(), |cb| {
                // On an error `cb` is dropped: no answer.
                let _ = self.inner.wait_with_callback(Some(timeout), cb);
            });
            let _ = match answer {
                Some(Err(msg)) => on_done.call1((None::<i32>, msg)),
                Some(Ok(code)) => on_done.call1((code, None::<String>)),
                None => on_done.call1((self.inner.returncode(), None::<String>)),
            };
            return Ok(());
        }
        let cb = on_done.unbind();
        let timeout = timeout_ms.map(Duration::from_millis);
        self.inner
            .wait_with_callback(
                timeout,
                Box::new(move |res| {
                    attach_unless_exiting(|py| match res {
                        Ok(code) => {
                            let code_obj: Py<PyAny> = match code {
                                Some(c) => c.into_pyobject(py).unwrap().into_any().unbind(),
                                None => py.None(),
                            };
                            let _ = cb.call1(py, (code_obj, py.None()));
                        }
                        Err(msg) => {
                            let err_obj = PyString::new(py, &msg).into_any().unbind();
                            let _ = cb.call1(py, (py.None(), err_obj));
                        }
                    });
                }),
            )
            .map_err(channel_err_to_py)
    }

    fn close_async(
        &self,
        flush_timeout_ms: u64,
        graceful_timeout_ms: u64,
        terminate_timeout_ms: u64,
        on_done: Bound<'_, PyAny>,
    ) {
        if EXITING.load(Ordering::Acquire) {
            let answer = wait_for_io(on_done.py(), |cb| {
                self.inner.close_with_callback(
                    Duration::from_millis(flush_timeout_ms),
                    Duration::from_millis(graceful_timeout_ms),
                    Duration::from_millis(terminate_timeout_ms),
                    cb,
                )
            });
            let _ = on_done.call1((answer.flatten().or(self.inner.returncode()),));
            return;
        }
        let cb = on_done.unbind();
        self.inner.close_with_callback(
            Duration::from_millis(flush_timeout_ms),
            Duration::from_millis(graceful_timeout_ms),
            Duration::from_millis(terminate_timeout_ms),
            Box::new(move |code| {
                attach_unless_exiting(|py| {
                    let arg: Py<PyAny> = match code {
                        Some(c) => c.into_pyobject(py).unwrap().into_any().unbind(),
                        None => py.None(),
                    };
                    let _ = cb.call1(py, (arg,));
                });
            }),
        );
    }

    fn stderr_tail(&self) -> Vec<String> {
        self.inner.stderr_tail()
    }

    fn stats(&self) -> (u64, u64, u64, u64, u64, u64) {
        let s = self.inner.stats();
        (
            s.frames_in,
            s.frames_out,
            s.bytes_in,
            s.bytes_out,
            s.skipped_frames,
            s.write_batches,
        )
    }

    #[getter]
    fn pid(&self) -> Option<u32> {
        self.inner.pid()
    }

    #[getter]
    fn returncode(&self) -> Option<i32> {
        self.inner.returncode()
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inner.is_closed()
    }

    #[getter]
    fn is_writable(&self) -> bool {
        self.inner.is_writable()
    }

    #[getter]
    fn stdin_closed(&self) -> bool {
        self.inner.stdin_closed()
    }
}

#[pyfunction]
fn is_windows_batch_path(path: &str) -> bool {
    core_is_win_batch(path)
}

/// Terminates the process groups of all spawned children that may still be running:
/// `SIGTERM`, then `SIGKILL` after `timeout_ms`. Registered with `atexit`; returns the
/// number of groups signalled (always 0 on Windows, where job objects do this). Also stops
/// the I/O thread from calling into Python: only for interpreter exit.
#[pyfunction]
fn terminate_process_groups(py: Python<'_>, timeout_ms: u64) -> usize {
    EXITING.store(true, Ordering::Release);
    py.detach(|| terminate_all_groups(Duration::from_millis(timeout_ms)))
}

#[pymodule(gil_used = false)]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeChannel>()?;
    m.add_function(wrap_pyfunction!(is_windows_batch_path, m)?)?;
    m.add_function(wrap_pyfunction!(terminate_process_groups, m)?)?;
    m.add("FRAMING_NDJSON", FRAMING_NDJSON)?;
    m.add("FRAMING_CONTENT_LENGTH", FRAMING_CONTENT_LENGTH)?;
    m.add("EV_STDERR", EV_STDERR)?;
    m.add("EV_SKIPPED", EV_SKIPPED)?;
    m.add("EV_EOF", EV_EOF)?;
    m.add("EV_PROCESS_EXITED", EV_PROCESS_EXITED)?;
    m.add("EV_WRITE_FAILED", EV_WRITE_FAILED)?;
    m.add("RPC_NOTIFICATION", RPC_NOTIFICATION)?;
    m.add("RPC_REQUEST", RPC_REQUEST)?;
    m.add("RPC_INVALID_ID_REQUEST", RPC_INVALID_ID_REQUEST)?;
    m.add("RPC_INVALID_METHOD", RPC_INVALID_METHOD)?;
    m.add("RPC_RESPONSE_OK", RPC_RESPONSE_OK)?;
    m.add("RPC_RESPONSE_ERR", RPC_RESPONSE_ERR)?;
    m.add("RPC_BATCH", RPC_BATCH)?;
    m.add("RPC_INVALID", RPC_INVALID)?;
    Ok(())
}
