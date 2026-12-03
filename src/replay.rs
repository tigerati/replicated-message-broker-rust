//! Retailrocket CSV replay. Stable IDs make repeating the same input idempotent.
use crate::{
    invalid,
    protocol::{Request, cluster_rpc},
};
use serde::Deserialize;
use serde_json::json;
use std::{io, net::SocketAddr, path::Path, time::Duration};

#[derive(Deserialize)]
struct Event {
    timestamp: u64,
    visitorid: u64,
    event: String,
    itemid: u64,
    #[serde(default)]
    transactionid: Option<u64>,
}

pub fn replay(path: &Path, address: SocketAddr, source: &str, limit: usize) -> io::Result<usize> {
    replay_cluster(path, &[address], source, limit)
}

pub fn replay_cluster(
    path: &Path,
    addresses: &[SocketAddr],
    source: &str,
    limit: usize,
) -> io::Result<usize> {
    if source.is_empty() {
        return Err(invalid("source must not be empty"));
    }
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_path(path)?;
    let mut count = 0;
    for (index, row) in reader.deserialize::<Event>().take(limit).enumerate() {
        let event = row.map_err(|e| invalid(format!("CSV row {}: {e}", index + 2)))?;
        if !matches!(event.event.as_str(), "view" | "addtocart" | "transaction") {
            return Err(invalid("unknown Retailrocket event type"));
        }
        cluster_rpc(
            addresses,
            &Request::Publish {
                event_id: format!("{source}:{index}"),
                payload: json!({"timestamp":event.timestamp,"visitorid":event.visitorid,"event":event.event,"itemid":event.itemid,"transactionid":event.transactionid}),
            },
            Duration::from_secs(30),
        )?;
        count += 1;
    }
    Ok(count)
}
