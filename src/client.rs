//! Each consumer owns a durable local journal and its own next-offset checkpoint.
use crate::{
    invalid,
    log::{Log, Record},
    protocol::{MAX_BATCH, Request, cluster_rpc},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, io, net::SocketAddr, path::Path, time::Duration};

pub struct Consumer {
    journal: Log,
}

/// Fetch and validate a batch without advancing any consumer's checkpoint.
pub fn fetch_batch(addresses: &[SocketAddr], offset: u64) -> io::Result<Vec<Record>> {
    let data = cluster_rpc(
        addresses,
        &Request::Fetch {
            offset,
            limit: MAX_BATCH,
        },
        Duration::from_secs(30),
    )?;
    let records: Vec<Record> = serde_json::from_value(data["records"].clone())?;
    let expected = offset
        .checked_add(records.len() as u64)
        .ok_or_else(|| invalid("fetch offset overflow"))?;
    if records.len() > MAX_BATCH || data["next_offset"].as_u64() != Some(expected) {
        return Err(invalid("invalid fetch response"));
    }
    for (index, record) in records.iter().enumerate() {
        if record.offset != offset + index as u64 {
            return Err(invalid("non-contiguous fetch response"));
        }
        record.validate()?;
    }
    Ok(records)
}

impl Consumer {
    pub fn open(dir: &Path, name: &str, source: &str) -> io::Result<Self> {
        let identity = serde_json::to_string(&json!({"consumer":name,"source":source}))?;
        let mut journal = Log::open(dir, &identity)?;
        // The journal is the sink. A fully synced record is already processed;
        // restore its checkpoint if the process died before the watermark update.
        journal.commit_all()?;
        Ok(Self { journal })
    }

    pub fn next_offset(&self) -> u64 {
        self.journal.committed
    }

    pub fn poll(&mut self, address: SocketAddr) -> io::Result<Vec<Record>> {
        self.poll_cluster(&[address])
    }

    pub fn poll_cluster(&mut self, addresses: &[SocketAddr]) -> io::Result<Vec<Record>> {
        let records = fetch_batch(addresses, self.next_offset())?;
        for record in &records {
            self.journal.append(record)?;
        }
        self.journal.commit_all()?;
        Ok(records)
    }

    pub fn analytics(&self) -> Value {
        let mut counts = BTreeMap::<String, u64>::new();
        let mut product_views = BTreeMap::<String, u64>::new();
        for record in &self.journal.records {
            let kind = record.payload["event"].as_str().unwrap_or("other");
            *counts.entry(kind.into()).or_default() += 1;
            if kind == "view"
                && let Some(item) = record.payload["itemid"].as_u64()
            {
                *product_views.entry(item.to_string()).or_default() += 1;
            }
        }
        json!({"next_offset":self.next_offset(),"event_counts":counts,"product_view_counts":product_views})
    }
}
