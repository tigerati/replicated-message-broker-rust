//! At-least-once delivery to PostgreSQL: commit rows before saving the local
//! checkpoint. Stable event IDs make a repeated batch harmless.
use crate::{
    client::fetch_batch,
    invalid,
    log::{Record, atomic_write},
    protocol::MAX_BATCH,
};
use postgres::{Client, Config, NoTls};
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS public.rmb_events (
    stream_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    broker_offset BIGINT NOT NULL CHECK (broker_offset >= 0),
    payload JSONB NOT NULL,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (stream_id,event_id),
    UNIQUE (stream_id,broker_offset)
)";

pub struct PostgresConsumer {
    client: Client,
    source: String,
    next_offset: u64,
    checkpoint: PathBuf,
    _lock: File,
    poisoned: bool,
}

impl PostgresConsumer {
    pub fn open(dir: &Path, name: &str, source: &str, database_url: &str) -> io::Result<Self> {
        if name.is_empty() || source.is_empty() {
            return Err(invalid("consumer name and source must not be empty"));
        }
        let mut config: Config = database_url
            .parse()
            .map_err(|_| invalid("invalid PostgreSQL configuration"))?;
        config.connect_timeout(Duration::from_secs(3));
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("consumer directory already in use: {e}")))?;
        let mut client = config.connect(NoTls).map_err(io::Error::other)?;
        client
            .batch_execute("SET statement_timeout = '10s'; SET lock_timeout = '5s'")
            .map_err(io::Error::other)?;
        let database = client
            .query_one("SELECT current_database(),current_user", &[])
            .map_err(io::Error::other)?;
        // No connection string or password is persisted in the local identity.
        let identity =
            serde_json::to_vec(&json!({"mode":"postgres","consumer":name,"source":source,
            "database":database.get::<_,String>(0),"user":database.get::<_,String>(1),
            "hosts":format!("{:?}",config.get_hosts()),"ports":config.get_ports()}))?;
        let identity_path = dir.join("identity.json");
        if identity_path.exists() {
            if fs::read(&identity_path)? != identity {
                return Err(invalid(
                    "consumer identity/database differs; use the original configuration or a fresh directory",
                ));
            }
        } else {
            atomic_write(&identity_path, &identity)?;
        }
        let checkpoint = dir.join("next_offset.json");
        let next_offset = if checkpoint.exists() {
            serde_json::from_slice(&fs::read(&checkpoint)?)?
        } else {
            0
        };
        client.batch_execute(SCHEMA).map_err(io::Error::other)?;
        Ok(Self {
            client,
            source: source.into(),
            next_offset,
            checkpoint,
            _lock: lock,
            poisoned: false,
        })
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    pub fn poll(&mut self, addresses: &[SocketAddr]) -> io::Result<usize> {
        let records = fetch_batch(addresses, self.next_offset)?;
        self.process_batch(&records)?;
        Ok(records.len())
    }

    /// Public to support importing a previously fetched batch and deterministic
    /// recovery tests. A batch must begin at this consumer's current checkpoint.
    pub fn process_batch(&mut self, records: &[Record]) -> io::Result<()> {
        if self.poisoned {
            return Err(invalid(
                "checkpoint persistence failed; restart consumer before retrying",
            ));
        }
        if records.len() > MAX_BATCH {
            return Err(invalid("batch exceeds 64 records"));
        }
        for (index, record) in records.iter().enumerate() {
            if self.next_offset.checked_add(index as u64) != Some(record.offset) {
                return Err(invalid("batch must begin at next_offset and be contiguous"));
            }
            record.validate()?;
        }
        if records.is_empty() {
            return Ok(());
        }
        let next = self
            .next_offset
            .checked_add(records.len() as u64)
            .ok_or_else(|| invalid("offset overflow"))?;
        let mut tx = self.client.transaction().map_err(io::Error::other)?;
        tx.batch_execute("SET LOCAL synchronous_commit = on")
            .map_err(io::Error::other)?;
        let insert = tx
            .prepare(
                "INSERT INTO public.rmb_events (stream_id,event_id,broker_offset,payload)
            VALUES ($1,$2,$3,$4) ON CONFLICT (stream_id,event_id) DO NOTHING",
            )
            .map_err(io::Error::other)?;
        for record in records {
            let offset = i64::try_from(record.offset)
                .map_err(|_| invalid("offset exceeds PostgreSQL BIGINT"))?;
            let inserted = tx
                .execute(
                    &insert,
                    &[&self.source, &record.event_id, &offset, &record.payload],
                )
                .map_err(io::Error::other)?;
            if inserted == 0 {
                let previous=tx.query_one("SELECT broker_offset,payload FROM public.rmb_events WHERE stream_id=$1 AND event_id=$2",
                    &[&self.source,&record.event_id]).map_err(io::Error::other)?;
                if previous.get::<_, i64>(0) != offset
                    || previous.get::<_, Value>(1) != record.payload
                {
                    return Err(invalid(
                        "event_id conflicts with an existing database row; check stream identity",
                    ));
                }
            }
        }
        tx.commit().map_err(io::Error::other)?;
        // A crash here repeats the batch after restart. The database's unique
        // key preserves one row per event even though delivery is at least once.
        if let Err(error) = atomic_write(&self.checkpoint, serde_json::to_string(&next)?.as_bytes())
        {
            self.poisoned = true;
            return Err(error);
        }
        self.next_offset = next;
        Ok(())
    }
}
