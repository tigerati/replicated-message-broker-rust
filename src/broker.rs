//! Fixed roles; the leader serializes publishes and reconciles with its backup.
use crate::{
    invalid,
    log::{Log, Record},
    protocol::{MAX_BATCH, Request, rpc},
};
use serde_json::{Value, json};
use std::{io, net::SocketAddr, path::Path, time::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Leader,
    Backup,
}

pub struct Broker {
    log: Log,
    role: Role,
    cluster_id: String,
    backup: Option<SocketAddr>,
    timeout: Duration,
}

impl Broker {
    pub fn open(
        dir: &Path,
        role: Role,
        cluster_id: &str,
        backup: Option<SocketAddr>,
    ) -> io::Result<Self> {
        if cluster_id.is_empty() {
            return Err(invalid("cluster ID must not be empty"));
        }
        if (role == Role::Leader) != backup.is_some() {
            return Err(invalid(
                "leader requires exactly one backup address; backup accepts none",
            ));
        }
        let identity =
            serde_json::to_string(&json!({"cluster_id":cluster_id,"role":format!("{role:?}")}))?;
        Ok(Self {
            log: Log::open(dir, &identity)?,
            role,
            cluster_id: cluster_id.into(),
            backup,
            timeout: Duration::from_secs(3),
        })
    }

    fn leader(&self) -> io::Result<()> {
        if self.role != Role::Leader {
            return Err(invalid("operation requires the fixed leader"));
        }
        Ok(())
    }

    fn replica(&self, cluster: &str) -> io::Result<()> {
        if self.role != Role::Backup || cluster != self.cluster_id {
            return Err(invalid(
                "replication requires the backup and matching cluster ID",
            ));
        }
        Ok(())
    }

    fn peer(&self, request: Request) -> io::Result<Value> {
        rpc(
            self.backup.ok_or_else(|| invalid("missing backup"))?,
            &request,
            self.timeout,
        )
    }

    /// Verify every overlapping record, then send the missing suffix. No truncation
    /// or automatic promotion is safe in this fixed-leader design.
    pub fn sync(&mut self) -> io::Result<()> {
        self.leader()?;
        let status = self.peer(Request::ReplicaStatus {
            cluster_id: self.cluster_id.clone(),
        })?;
        let remote_len = status["next_offset"]
            .as_u64()
            .ok_or_else(|| invalid("invalid replica status"))?;
        if remote_len > self.log.len() {
            return Err(invalid(
                "backup is ahead of leader; manual recovery required",
            ));
        }
        let mut offset = 0;
        while offset < remote_len {
            let data = self.peer(Request::ReplicaFetch {
                cluster_id: self.cluster_id.clone(),
                offset,
                limit: MAX_BATCH,
            })?;
            let records: Vec<Record> = serde_json::from_value(data["records"].clone())?;
            if records.is_empty() || records.len() as u64 > remote_len - offset {
                return Err(invalid("invalid replica batch"));
            }
            for record in records {
                if record.offset != offset || self.log.records[offset as usize] != record {
                    return Err(invalid(format!(
                        "replica history conflicts at offset {offset}"
                    )));
                }
                offset += 1;
            }
        }
        for index in remote_len..self.log.len() {
            self.replicate(self.log.records[index as usize].clone())?;
        }
        self.log.commit_all()
    }

    fn replicate(&self, record: Record) -> io::Result<()> {
        let expected = record.offset + 1;
        let result = self.peer(Request::ReplicaAppend {
            cluster_id: self.cluster_id.clone(),
            record,
        })?;
        if result["next_offset"].as_u64() != Some(expected) {
            return Err(invalid("invalid replica acknowledgement"));
        }
        Ok(())
    }

    fn fetch(&self, offset: u64, limit: usize, end: u64) -> io::Result<Value> {
        if limit == 0 || limit > MAX_BATCH {
            return Err(invalid("limit must be between 1 and 64"));
        }
        if offset > end {
            return Err(invalid("offset exceeds available log"));
        }
        let next = offset.saturating_add(limit as u64).min(end);
        Ok(
            json!({"records":&self.log.records[offset as usize..next as usize],"next_offset":next,"high_watermark":end}),
        )
    }

    pub fn handle(&mut self, request: Request) -> io::Result<Value> {
        match request {
            Request::Status => Ok(
                json!({"role":format!("{:?}",self.role).to_lowercase(),"next_offset":self.log.len(),"high_watermark":self.log.committed}),
            ),
            Request::Sync => {
                self.sync()?;
                Ok(json!({"high_watermark":self.log.committed}))
            }
            Request::Publish { event_id, payload } => {
                self.leader()?;
                let mut record = Record {
                    offset: self.log.len(),
                    event_id,
                    payload,
                };
                record.validate()?;
                let existing = self
                    .log
                    .records
                    .iter()
                    .find(|r| r.event_id == record.event_id)
                    .cloned();
                if let Some(previous) = &existing {
                    if previous.payload != record.payload {
                        return Err(invalid("event_id already exists with a different payload"));
                    }
                    record = previous.clone();
                }
                // Reconcile before each publish, including retries after an ambiguous failure.
                self.sync()?;
                if existing.is_none() {
                    self.log.append(&record)?;
                    self.replicate(record.clone())?;
                    self.log.commit_all()?;
                }
                Ok(json!({"offset":record.offset,"duplicate":existing.is_some()}))
            }
            Request::Fetch { offset, limit } => {
                self.leader()?;
                self.fetch(offset, limit, self.log.committed)
            }
            Request::ReplicaStatus { cluster_id } => {
                self.replica(&cluster_id)?;
                Ok(json!({"next_offset":self.log.len()}))
            }
            Request::ReplicaFetch {
                cluster_id,
                offset,
                limit,
            } => {
                self.replica(&cluster_id)?;
                self.fetch(offset, limit, self.log.len())
            }
            Request::ReplicaAppend { cluster_id, record } => {
                self.replica(&cluster_id)?;
                if self
                    .log
                    .records
                    .iter()
                    .any(|r| r.event_id == record.event_id && r != &record)
                {
                    return Err(invalid("conflicting replicated event_id"));
                }
                self.log.append(&record)?;
                Ok(json!({"next_offset":self.log.len()}))
            }
        }
    }
}
