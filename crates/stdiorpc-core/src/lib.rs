pub mod channel;
pub mod framing;
pub mod process;
pub mod recorder;
pub mod rpc;

pub use channel::{
    ChannelConfig, ChannelError, ChannelEvent, ChannelStats, StdioChannelCore, WakeCallback,
    io_runtime,
};
pub use framing::{DEFAULT_MAX_FRAME_BYTES, DecodedItem, FrameDecoder, Framing, SkipReason, encode_frame_into};
pub use process::{SpawnConfig, is_windows_batch_path};
pub use rpc::{
    RpcFrame, RpcId, encode_rpc_error, encode_rpc_notification, encode_rpc_request,
    encode_rpc_response, parse_rpc_frame,
};

#[cfg(test)]
mod integration_tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::Duration;

    fn make_waker() -> (WakeCallback, Arc<(Mutex<usize>, Condvar)>) {
        let pair = Arc::new((Mutex::new(0usize), Condvar::new()));
        let pair_clone = pair.clone();
        let cb: WakeCallback = Arc::new(move || {
            let (lock, cv) = &*pair_clone;
            *lock.lock().unwrap() += 1;
            cv.notify_all();
        });
        (cb, pair)
    }

    fn wait_event(ch: &StdioChannelCore, pair: &Arc<(Mutex<usize>, Condvar)>) -> Vec<ChannelEvent> {
        let (lock, cv) = &**pair;
        for _ in 0..50 {
            let (batch, _) = ch.drain_batch(64);
            if !batch.is_empty() {
                return batch;
            }
            let guard = lock.lock().unwrap();
            let _ = cv.wait_timeout(guard, Duration::from_millis(50)).unwrap();
        }
        Vec::new()
    }

    #[cfg(unix)]
    #[test]
    fn spawns_cat_coalesces_writes_and_records_wire_tap() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let (waker, signal) = make_waker();

        let ch = StdioChannelCore::spawn(
            SpawnConfig {
                program: "cat".into(),
                args: vec![],
                cwd: None,
                env: HashMap::new(),
                clear_env: false,
                kill_on_exit: true,
                reject_windows_batch: true,
            },
            ChannelConfig {
                framing: Framing::Ndjson,
                rpc_mode: true,
                record_path: Some(tmp.path().to_path_buf()),
                ..ChannelConfig::default()
            },
            Some(waker),
        )
        .unwrap();

        for i in 0..100 {
            ch.send_rpc_notification("ping", Some(format!(r#"{{"i":{i}}}"#).as_bytes()))
                .unwrap();
        }
        ch.flush_blocking(Duration::from_secs(2)).unwrap();

        let mut received = 0;
        while received < 100 {
            let batch = wait_event(&ch, &signal);
            assert!(!batch.is_empty(), "timed out at {received}");
            for ev in batch {
                if let ChannelEvent::Rpc(RpcFrame::Notification { method, .. }) = ev {
                    assert_eq!(method, "ping");
                    received += 1;
                }
            }
        }

        let stats = ch.stats();
        assert_eq!(stats.frames_in, 100);
        assert_eq!(stats.frames_out, 100);
        assert!(stats.write_batches <= 100);

        let code = ch.close_blocking(Duration::from_secs(1), Duration::from_secs(1));
        assert_eq!(code, Some(0));

        let recorded = std::fs::read_to_string(tmp.path()).unwrap();
        assert!(recorded.lines().count() >= 200);
    }

    #[cfg(unix)]
    #[test]
    fn captures_stderr_tail_and_nonzero_exit_code() {
        let (waker, signal) = make_waker();
        let ch = StdioChannelCore::spawn(
            SpawnConfig {
                program: "sh".into(),
                args: vec![
                    "-c".into(),
                    "echo err-1 >&2; echo err-2 >&2; echo '{\"ok\":1}'; exit 7".into(),
                ],
                cwd: None,
                env: HashMap::new(),
                clear_env: false,
                kill_on_exit: true,
                reject_windows_batch: true,
            },
            ChannelConfig::default(),
            Some(waker),
        )
        .unwrap();

        let mut saw_frame = false;
        let mut saw_eof_code = None;
        while saw_eof_code.is_none() {
            let batch = wait_event(&ch, &signal);
            assert!(!batch.is_empty(), "timed out waiting for eof");
            for ev in batch {
                match ev {
                    ChannelEvent::Frame(b) => {
                        assert_eq!(b, br#"{"ok":1}"#);
                        saw_frame = true;
                    }
                    ChannelEvent::Eof { returncode } => saw_eof_code = Some(returncode),
                    _ => {}
                }
            }
        }
        assert!(saw_frame);
        assert_eq!(saw_eof_code, Some(Some(7)));
        assert_eq!(ch.stderr_tail(), vec!["err-1".to_string(), "err-2".to_string()]);
    }
}
