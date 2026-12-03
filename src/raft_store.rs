//! Small durable OpenRaft store. Atomic, checksummed whole-state replacement is
//! intentionally simple and expensive; all filesystem work runs off the runtime.
use crate::{
    invalid,
    log::{Record, atomic_write, crc32},
    raft_types::{Entry, TypeConfig},
};
use openraft::storage::{LogFlushed, RaftLogStorage, RaftStateMachine};
use openraft::{
    BasicNode, EntryPayload, LogId, LogState, RaftLogReader, RaftSnapshotBuilder, Snapshot,
    SnapshotMeta, StorageError, StoredMembership, Vote,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Cursor},
    ops::RangeBounds,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

type Result<T> = std::result::Result<T, StorageError<u64>>;
fn storage_error(error: impl std::error::Error + 'static) -> StorageError<u64> {
    openraft::StorageIOError::new(
        openraft::ErrorSubject::Store,
        openraft::ErrorVerb::Write,
        openraft::AnyError::new(&error),
    )
    .into()
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Machine {
    pub last_applied: Option<LogId<u64>>,
    pub membership: StoredMembership<u64, BasicNode>,
    pub records: Vec<Record>,
    pub ids: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMeta<u64, BasicNode>,
    machine: Machine,
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    vote: Option<Vote<u64>>,
    committed: Option<LogId<u64>>,
    purged: Option<LogId<u64>>,
    logs: BTreeMap<u64, Entry>,
    machine: Machine,
    snapshot: Option<StoredSnapshot>,
    snapshot_sequence: u64,
}

struct Disk {
    state: State,
    path: PathBuf,
    _lock: File,
    poisoned: bool,
}

#[derive(Clone)]
pub struct Store {
    inner: Arc<Mutex<Disk>>,
}

impl Store {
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
        let identity_path = dir.join("identity.json");
        if identity_path.exists() {
            if fs::read_to_string(&identity_path)? != identity {
                return Err(invalid(
                    "Raft node identity/membership differs; use the original configuration or a fresh directory",
                ));
            }
        } else {
            atomic_write(&identity_path, identity.as_bytes())?;
        }
        let path = dir.join("raft.state");
        let state = if path.exists() {
            let bytes = fs::read(&path)?;
            if bytes.len() < 4
                || crc32(&bytes[4..]) != u32::from_be_bytes(bytes[..4].try_into().unwrap())
            {
                return Err(invalid(
                    "Raft state checksum mismatch; refusing corrupt storage",
                ));
            }
            serde_json::from_slice(&bytes[4..])?
        } else {
            State::default()
        };
        Self::validate_machine(&state.machine)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(Disk {
                state,
                path,
                _lock: lock,
                poisoned: false,
            })),
        })
    }

    fn validate_machine(machine: &Machine) -> io::Result<()> {
        if machine.ids.len() != machine.records.len() {
            return Err(invalid("invalid event-ID index"));
        }
        for (offset, record) in machine.records.iter().enumerate() {
            record.validate()?;
            if record.offset != offset as u64
                || machine.ids.get(&record.event_id) != Some(&record.offset)
            {
                return Err(invalid("invalid message offsets/event-ID index"));
            }
        }
        Ok(())
    }

    async fn access<T, F>(&self, write: bool, operation: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut State) -> io::Result<T> + Send + 'static,
    {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let mut disk = inner
                .lock()
                .map_err(|_| storage_error(invalid("store lock poisoned")))?;
            if disk.poisoned {
                return Err(storage_error(invalid("storage failed; restart required")));
            }
            let result = operation(&mut disk.state).map_err(storage_error)?;
            if write {
                let persist = (|| -> io::Result<()> {
                    let data = serde_json::to_vec(&disk.state)?;
                    let mut bytes = crc32(&data).to_be_bytes().to_vec();
                    bytes.extend_from_slice(&data);
                    atomic_write(&disk.path, &bytes)
                })();
                if let Err(error) = persist {
                    disk.poisoned = true;
                    return Err(storage_error(error));
                }
            }
            Ok(result)
        })
        .await
        .map_err(storage_error)?
    }

    pub async fn machine(&self) -> Result<Machine> {
        self.access(false, |s| Ok(s.machine.clone())).await
    }
}

impl RaftLogReader<TypeConfig> for Store {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>> {
        // Materialize bounds so the blocking closure does not borrow its caller.
        let start = range.start_bound().cloned();
        let end = range.end_bound().cloned();
        self.access(false, move |s| {
            Ok(s.logs.range((start, end)).map(|(_, e)| e.clone()).collect())
        })
        .await
    }
}

impl RaftLogStorage<TypeConfig> for Store {
    type LogReader = Self;
    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>> {
        self.access(false, |s| {
            Ok(LogState {
                last_purged_log_id: s.purged,
                last_log_id: s.logs.last_key_value().map(|(_, e)| e.log_id).or(s.purged),
            })
        })
        .await
    }
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }
    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<()> {
        let vote = *vote;
        self.access(true, move |s| {
            s.vote = Some(vote);
            Ok(())
        })
        .await
    }
    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>> {
        self.access(false, |s| Ok(s.vote)).await
    }
    async fn save_committed(&mut self, committed: Option<LogId<u64>>) -> Result<()> {
        self.access(true, move |s| {
            s.committed = committed;
            Ok(())
        })
        .await
    }
    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>> {
        self.access(false, |s| Ok(s.committed)).await
    }
    async fn append<I>(&mut self, entries: I, callback: LogFlushed<TypeConfig>) -> Result<()>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        self.access(true, move |s| {
            for e in entries {
                s.logs.insert(e.log_id.index, e);
            }
            Ok(())
        })
        .await?;
        callback.log_io_completed(Ok(()));
        Ok(())
    }
    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<()> {
        self.access(true, move |s| {
            s.logs.split_off(&log_id.index);
            Ok(())
        })
        .await
    }
    async fn purge(&mut self, log_id: LogId<u64>) -> Result<()> {
        self.access(true, move |s| {
            s.logs.retain(|index, _| *index > log_id.index);
            s.purged = Some(log_id);
            Ok(())
        })
        .await
    }
}

impl RaftStateMachine<TypeConfig> for Store {
    type SnapshotBuilder = Self;
    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>)> {
        self.access(false, |s| {
            Ok((s.machine.last_applied, s.machine.membership.clone()))
        })
        .await
    }
    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Value>>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        self.access(true, move |s| {
            let mut responses = Vec::new();
            for entry in entries {
                s.machine.last_applied = Some(entry.log_id);
                let response = match entry.payload {
                    EntryPayload::Blank => json!({}),
                    EntryPayload::Membership(membership) => {
                        s.machine.membership =
                            StoredMembership::new(Some(entry.log_id), membership);
                        json!({})
                    }
                    EntryPayload::Normal(command) => {
                        if let Some(offset) = s.machine.ids.get(&command.event_id).copied() {
                            if s.machine.records[offset as usize].payload != command.payload {
                                json!({"error":"event_id already exists with a different payload"})
                            } else {
                                json!({"offset":offset,"duplicate":true})
                            }
                        } else {
                            let record = Record {
                                offset: s.machine.records.len() as u64,
                                event_id: command.event_id,
                                payload: command.payload,
                            };
                            record.validate()?;
                            s.machine.ids.insert(record.event_id.clone(), record.offset);
                            let response = json!({"offset":record.offset,"duplicate":false});
                            s.machine.records.push(record);
                            response
                        }
                    }
                };
                responses.push(response);
            }
            Ok(responses)
        })
        .await
    }
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn begin_receiving_snapshot(&mut self) -> Result<Box<Cursor<Vec<u8>>>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<()> {
        let meta = meta.clone();
        let machine: Machine = serde_json::from_slice(snapshot.get_ref()).map_err(storage_error)?;
        Self::validate_machine(&machine).map_err(storage_error)?;
        if machine.last_applied != meta.last_log_id || machine.membership != meta.last_membership {
            return Err(storage_error(invalid("snapshot metadata mismatch")));
        }
        self.access(true, move |s| {
            s.machine = machine.clone();
            s.snapshot = Some(StoredSnapshot { meta, machine });
            Ok(())
        })
        .await
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<TypeConfig>>> {
        self.access(false, |s| s.snapshot.as_ref().map(snapshot).transpose())
            .await
    }
}

fn snapshot(stored: &StoredSnapshot) -> io::Result<Snapshot<TypeConfig>> {
    Ok(Snapshot {
        meta: stored.meta.clone(),
        snapshot: Box::new(Cursor::new(serde_json::to_vec(&stored.machine)?)),
    })
}

impl RaftSnapshotBuilder<TypeConfig> for Store {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>> {
        self.access(true, |s| {
            s.snapshot_sequence += 1;
            let meta = SnapshotMeta {
                last_log_id: s.machine.last_applied,
                last_membership: s.machine.membership.clone(),
                snapshot_id: format!("{:?}-{}", s.machine.last_applied, s.snapshot_sequence),
            };
            let stored = StoredSnapshot {
                meta,
                machine: s.machine.clone(),
            };
            let result = snapshot(&stored)?;
            s.snapshot = Some(stored);
            Ok(result)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft_types::Publish;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "rmb-store-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    struct Builder;
    impl openraft::testing::StoreBuilder<TypeConfig, Store, Store, Directory> for Builder {
        async fn build(&self) -> Result<(Directory, Store, Store)> {
            let directory = Directory::new();
            let store = Store::open(&directory.0, "test").map_err(storage_error)?;
            Ok((directory, store.clone(), store))
        }
    }
    #[test]
    fn openraft_storage_conformance_suite() {
        openraft::testing::Suite::test_all(Builder).unwrap();
    }
    fn entry(index: u64, id: &str, payload: Value) -> Entry {
        Entry {
            log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(Publish {
                event_id: id.into(),
                payload,
            }),
        }
    }
    #[tokio::test]
    async fn durable_vote_machine_deduplication_snapshot_and_identity() {
        let directory = Directory::new();
        let mut store = Store::open(&directory.0, "node1").unwrap();
        assert!(Store::open(&directory.0, "node1").is_err());
        let vote = Vote::new_committed(7, 1);
        store.save_vote(&vote).await.unwrap();
        let replies = store
            .apply(vec![
                entry(0, "id", json!({"x":1})),
                entry(1, "id", json!({"x":1})),
                entry(2, "id", json!({"x":2})),
            ])
            .await
            .unwrap();
        assert_eq!(replies[0]["offset"], 0);
        assert_eq!(replies[1]["duplicate"], true);
        assert!(replies[2]["error"].is_string());
        let snap = store.build_snapshot().await.unwrap();
        drop(store);
        let mut reopened = Store::open(&directory.0, "node1").unwrap();
        assert_eq!(reopened.read_vote().await.unwrap(), Some(vote));
        assert_eq!(reopened.machine().await.unwrap().records.len(), 1);
        assert_eq!(
            reopened.get_current_snapshot().await.unwrap().unwrap().meta,
            snap.meta
        );
        let destination = Directory::new();
        let mut other = Store::open(&destination.0, "node2").unwrap();
        other
            .install_snapshot(&snap.meta, snap.snapshot)
            .await
            .unwrap();
        let retry = other
            .apply(vec![entry(3, "id", json!({"x":1}))])
            .await
            .unwrap();
        assert_eq!(retry[0]["offset"], 0);
        assert_eq!(retry[0]["duplicate"], true);
        drop(reopened);
        assert!(Store::open(&directory.0, "wrong identity").is_err());
        let path = directory.0.join("raft.state");
        let mut bytes = fs::read(&path).unwrap();
        bytes[5] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(Store::open(&directory.0, "node1").is_err());
    }
}
