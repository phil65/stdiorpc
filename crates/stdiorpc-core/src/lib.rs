pub mod channel;
pub mod framing;
pub mod process;
pub mod recorder;
pub mod rpc;

pub use channel::{
    ChannelConfig, ChannelError, ChannelEvent, ChannelStats, ControlEvent, StdioChannelCore,
    WakeCallback, io_runtime,
};
pub use framing::{
    DEFAULT_MAX_FRAME_BYTES, DecodedItem, DecodedSlice, FrameDecoder, Framing, SkipReason,
    encode_frame_into,
};
pub use process::{SpawnConfig, is_windows_batch_path, terminate_all_groups};
pub use rpc::{
    RpcFrame, RpcId, encode_rpc_error, encode_rpc_notification, encode_rpc_request,
    encode_rpc_response, parse_rpc_frame,
};

#[cfg(test)]
mod integration_tests {
    use super::*;
    use std::collections::HashMap;
    use std::ffi::OsString;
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

    fn base_spawn(program: &str, args: Vec<OsString>) -> SpawnConfig {
        SpawnConfig {
            program: program.into(),
            args,
            cwd: None,
            env: HashMap::new(),
            env_remove: vec![],
            clear_env: false,
            uid: None,
            gid: None,
            kill_on_exit: true,
            reject_windows_batch: true,
        }
    }

    #[cfg(unix)]
    #[test]
    fn spawns_cat_coalesces_writes_and_records_wire_tap() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let (waker, signal) = make_waker();

        let ch = StdioChannelCore::spawn(
            base_spawn("cat", vec![]),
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

        let code = ch.close_blocking(
            Duration::from_secs(1),
            Duration::from_millis(500),
            Duration::from_secs(1),
        );
        assert_eq!(code, Some(0));

        let recorded = std::fs::read_to_string(tmp.path()).unwrap();
        assert!(recorded.lines().count() >= 200);
    }

    #[cfg(unix)]
    #[test]
    fn captures_stderr_tail_and_nonzero_exit_code() {
        let (waker, signal) = make_waker();
        let ch = StdioChannelCore::spawn(
            base_spawn(
                "sh",
                vec![
                    "-c".into(),
                    "printf 'progress 0\\rprogress 1\\rdone\\nnext\\n' >&2; echo '{\"ok\":1}'; exit 7"
                        .into(),
                ],
            ),
            ChannelConfig {
                emit_stderr_events: true,
                ..ChannelConfig::default()
            },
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
        assert_eq!(
            ch.stderr_tail(),
            vec![
                "progress 0".to_string(),
                "progress 1".to_string(),
                "done".to_string(),
                "next".to_string(),
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn signal_killed_child_reports_negative_signal_returncode() {
        let ch = StdioChannelCore::spawn(
            base_spawn("sleep", vec!["10".into()]),
            ChannelConfig::default(),
            None,
        )
        .unwrap();

        let code = ch.close_blocking(
            Duration::from_millis(100),
            Duration::from_millis(50),
            Duration::from_millis(500),
        );
        assert_eq!(code, Some(-libc::SIGTERM));
    }

    #[cfg(unix)]
    #[test]
    fn a_second_close_waits_for_the_running_one() {
        let ch = StdioChannelCore::spawn(
            base_spawn("sleep", vec!["10".into()]),
            ChannelConfig::default(),
            None,
        )
        .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        ch.close_with_callback(
            Duration::from_millis(100),
            Duration::from_millis(50),
            Duration::from_secs(5),
            Box::new(move |code| tx.send(code).unwrap()),
        );

        let ms = Duration::from_millis(1);
        assert_eq!(ch.close_blocking(ms, ms, ms), Some(-libc::SIGTERM));
        assert_eq!(rx.recv().unwrap(), Some(-libc::SIGTERM));
        assert_eq!(ch.close_blocking(ms, ms, ms), Some(-libc::SIGTERM));
    }

    #[cfg(unix)]
    #[test]
    fn close_stdin_allows_half_close_before_reading_output() {
        let (waker, signal) = make_waker();
        let ch = StdioChannelCore::spawn(
            base_spawn(
                "sh",
                vec!["-c".into(), "cat >/dev/null; echo '{\"done\":true}'".into()],
            ),
            ChannelConfig::default(),
            Some(waker),
        )
        .unwrap();

        ch.send_nowait(br#"{"in":1}"#).unwrap();
        ch.close_stdin();
        assert!(ch.stdin_closed());

        let mut got = None;
        while got.is_none() {
            let batch = wait_event(&ch, &signal);
            assert!(!batch.is_empty(), "timed out waiting for half-close output");
            for ev in batch {
                if let ChannelEvent::Frame(b) = ev {
                    got = Some(b);
                }
            }
        }
        assert_eq!(got, Some(br#"{"done":true}"#.to_vec()));
    }

    #[cfg(unix)]
    #[test]
    fn stderr_that_nobody_takes_is_limited_and_does_not_hold_up_close() {
        let ch = StdioChannelCore::spawn(
            base_spawn(
                "sh",
                vec![
                    "-c".into(),
                    "lines() { head -c 5000000 /dev/zero | tr '\\0' '\\n' >&2; }; lines; cat; lines"
                        .into(),
                ],
            ),
            ChannelConfig {
                emit_stderr_events: true,
                max_incoming_frames: 100,
                ..ChannelConfig::default()
            },
            None,
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(500));
        assert!(ch.drain_control(usize::MAX).0.len() < 100 + 8 * 1024);

        let code = ch.close_blocking(
            Duration::from_millis(100),
            Duration::from_secs(20),
            Duration::from_millis(500),
        );
        assert_eq!(code, Some(0));
        assert!(ch.drain_control(usize::MAX).0.len() < 100 + 8 * 1024);
    }
}
