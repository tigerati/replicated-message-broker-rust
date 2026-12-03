//! A checksummed, append-only WAL. Only an incomplete final record is truncated.
//! Complete records with bad checksums fail closed instead of hiding corruption.
use crate::{invalid, protocol::MAX_PAYLOAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const MAX_RECORD: usize = MAX_PAYLOAD + 2048;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub offset: u64,
    pub event_id: String,
    pub payload: Value,
}

impl Record {
    pub fn validate(&self) -> io::Result<()> {
        if self.event_id.is_empty() || self.event_id.len() > 256 {
            return Err(invalid("event_id must contain 1 to 256 UTF-8 bytes"));
        }
        let bytes = serde_json::to_vec(&self.payload).map_err(|e| invalid(e.to_string()))?;
        if bytes.len() > MAX_PAYLOAD {
            return Err(invalid("payload exceeds 16 KiB of encoded JSON"));
        }
        Ok(())
    }
}

pub struct Log {
    pub records: Vec<Record>,
    pub committed: u64,
    dir: PathBuf,
    wal: File,
    // An advisory OS lock is released even after SIGKILL; no stale PID file.
    _directory_lock: File,
    poisoned: bool,
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let temp = path.with_extension("tmp");
    let mut file = File::create(&temp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&temp, path)?;
    // This project targets Unix/macOS/Linux, where directory syncing is supported.
    File::open(
        path.parent()
            .ok_or_else(|| invalid("missing parent directory"))?,
    )?
    .sync_all()
}

pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

impl Log {
    pub fn open(dir: &Path, identity: &str) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("data directory already in use: {e}")))?;
        let config = dir.join("identity.json");
        if config.exists() {
            if fs::read_to_string(&config)? != identity {
                return Err(invalid(
                    "data directory belongs to a different cluster or role",
                ));
            }
        } else {
            atomic_write(&config, identity.as_bytes())?;
        }
        let wal_path = dir.join("messages.wal");
        let mut wal = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(wal_path)?;
        File::open(dir)?.sync_all()?;
        let total = wal.metadata()?.len();
        let mut valid_end = 0u64;
        let mut records = Vec::new();
        while valid_end < total {
            // A partial header/body is a torn append and can be discarded safely.
            if total - valid_end < 8 {
                break;
            }
            let mut header = [0; 8];
            wal.read_exact(&mut header)?;
            let len = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
            let checksum = u32::from_be_bytes(header[4..].try_into().unwrap());
            if len == 0 || len > MAX_RECORD {
                return Err(invalid(format!("corrupt WAL length at byte {valid_end}")));
            }
            if total - valid_end - 8 < len as u64 {
                break;
            }
            let mut bytes = vec![0; len];
            wal.read_exact(&mut bytes)?;
            if crc32(&bytes) != checksum {
                return Err(invalid(format!(
                    "WAL checksum mismatch at byte {valid_end}"
                )));
            }
            let record: Record =
                serde_json::from_slice(&bytes).map_err(|e| invalid(e.to_string()))?;
            record.validate()?;
            if record.offset != records.len() as u64 {
                return Err(invalid("non-contiguous WAL offsets"));
            }
            records.push(record);
            valid_end += 8 + len as u64;
        }
        if valid_end != total {
            wal.set_len(valid_end)?;
            wal.sync_all()?;
        }
        wal.seek(SeekFrom::End(0))?;
        let committed_path = dir.join("committed.json");
        let committed = if committed_path.exists() {
            serde_json::from_slice::<u64>(&fs::read(committed_path)?)
                .map_err(|e| invalid(e.to_string()))?
        } else {
            0
        };
        if committed > records.len() as u64 {
            return Err(invalid(
                "committed watermark exceeds recovered log: possible data loss",
            ));
        }
        Ok(Self {
            records,
            committed,
            dir: dir.into(),
            wal,
            _directory_lock: lock,
            poisoned: false,
        })
    }

    pub fn len(&self) -> u64 {
        self.records.len() as u64
    }
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn append(&mut self, record: &Record) -> io::Result<()> {
        if self.poisoned {
            return Err(invalid(
                "storage I/O failed earlier; restart and recover this broker",
            ));
        }
        record.validate()?;
        if record.offset < self.len() {
            return if self.records[record.offset as usize] == *record {
                Ok(())
            } else {
                Err(invalid("conflicting record at an existing offset"))
            };
        }
        if record.offset != self.len() {
            return Err(invalid("replication gap: reconcile logs before appending"));
        }
        let bytes = serde_json::to_vec(record).map_err(|e| invalid(e.to_string()))?;
        let result = (|| {
            self.wal.write_all(&(bytes.len() as u32).to_be_bytes())?;
            self.wal.write_all(&crc32(&bytes).to_be_bytes())?;
            self.wal.write_all(&bytes)?;
            self.wal.sync_all()
        })();
        if result.is_err() {
            self.poisoned = true;
        }
        result?;
        self.records.push(record.clone());
        Ok(())
    }

    pub fn commit_all(&mut self) -> io::Result<()> {
        if self.poisoned {
            return Err(invalid("storage is poisoned; restart required"));
        }
        if self.committed == self.len() {
            return Ok(());
        }
        let result = atomic_write(
            &self.dir.join("committed.json"),
            self.len().to_string().as_bytes(),
        );
        if result.is_err() {
            self.poisoned = true;
        }
        result?;
        self.committed = self.len();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    fn directory() -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "rmb-log-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&p).unwrap();
        p
    }
    fn record() -> Record {
        Record {
            offset: 0,
            event_id: "one".into(),
            payload: serde_json::json!({"event":"view"}),
        }
    }

    #[test]
    fn crc_matches_standard_test_vector() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn durable_reopen_and_idempotent_replica_append() {
        let p = directory();
        {
            let mut log = Log::open(&p, "leader").unwrap();
            log.append(&record()).unwrap();
            log.append(&record()).unwrap();
            assert_eq!(log.len(), 1);
            log.commit_all().unwrap();
            let mut changed = record();
            changed.event_id = "different".into();
            assert!(log.append(&changed).is_err());
            changed.offset = 3;
            assert!(log.append(&changed).is_err());
        }
        let log = Log::open(&p, "leader").unwrap();
        assert_eq!(log.records, vec![record()]);
        assert_eq!(log.committed, 1);
        drop(log);
        fs::remove_dir_all(p).unwrap();
    }

    #[test]
    fn torn_tail_is_truncated_but_complete_corruption_is_rejected() {
        let p = directory();
        {
            let mut log = Log::open(&p, "leader").unwrap();
            log.append(&record()).unwrap();
            log.commit_all().unwrap();
        }
        {
            let mut f = OpenOptions::new()
                .append(true)
                .open(p.join("messages.wal"))
                .unwrap();
            f.write_all(&[0, 0, 0]).unwrap();
        }
        {
            let log = Log::open(&p, "leader").unwrap();
            assert_eq!(log.len(), 1);
        }
        {
            let mut f = OpenOptions::new()
                .write(true)
                .open(p.join("messages.wal"))
                .unwrap();
            f.seek(SeekFrom::Start(9)).unwrap();
            f.write_all(b"!").unwrap();
        }
        assert!(Log::open(&p, "leader").is_err());
        fs::remove_dir_all(p).unwrap();
    }

    #[test]
    fn locks_directory_and_checks_identity_and_committed_watermark() {
        let p = directory();
        let log = Log::open(&p, "leader").unwrap();
        assert!(Log::open(&p, "leader").is_err());
        drop(log);
        assert!(Log::open(&p, "backup").is_err());
        atomic_write(&p.join("committed.json"), b"1").unwrap();
        assert!(Log::open(&p, "leader").is_err());
        fs::remove_dir_all(p).unwrap();
    }
}
