use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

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
        if !trimmed.is_empty() && (trimmed[0] == b'{' || trimmed[0] == b'[') {
            let _ = w.write_all(trimmed);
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
