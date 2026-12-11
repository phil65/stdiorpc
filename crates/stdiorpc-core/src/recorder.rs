use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use memchr::memchr2;
use serde_json::value::RawValue;

/// Zero-Python-allocation wire-level JSONL tap recording incoming and outgoing frames.
pub struct WireRecorder {
    writer: Mutex<BufWriter<File>>,
}

impl WireRecorder {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            writer: Mutex::new(BufWriter::with_capacity(64 * 1024, file)),
        })
    }

    pub fn record(&self, direction: &'static str, payload: &[u8]) {
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let Ok(mut w) = self.writer.lock() else {
            return;
        };
        let _ = write!(w, r#"{{"dir":"{direction}","ts":{ts_ms},"msg":"#);
        let trimmed = payload.trim_ascii();
        // Embed the frame as JSON only if it is valid JSON (in `rpc_mode`, Content-Length mode
        // or with `skip_non_json=False` frames reach us unvalidated), and keep it on one line:
        // outside strings, CR / LF in valid JSON are whitespace, so blanking them is lossless.
        if matches!(trimmed.first(), Some(b'{' | b'['))
            && serde_json::from_slice::<&RawValue>(trimmed).is_ok()
        {
            if memchr2(b'\r', b'\n', trimmed).is_none() {
                let _ = w.write_all(trimmed);
            } else {
                let one_line: Vec<u8> = trimmed
                    .iter()
                    .map(|&b| if b == b'\r' || b == b'\n' { b' ' } else { b })
                    .collect();
                let _ = w.write_all(&one_line);
            }
        } else {
            let lossy = String::from_utf8_lossy(payload);
            let _ = serde_json::to_writer(&mut *w, &lossy);
        }
        let _ = w.write_all(b"}\n");
    }

    pub fn flush(&self) {
        if let Ok(mut w) = self.writer.lock() {
            let _ = w.flush();
        }
    }
}
