//! Broker operations are commands applied by OpenRaft after majority commitment.
use crate::{
    invalid,
    log::Record,
    protocol::{MAX_BATCH, Request, Response},
    raft_network::Network,
    raft_store::Store,
    raft_types::{Publish, Raft},
};
use openraft::{BasicNode, Config, SnapshotPolicy};
use serde_json::json;
use std::{collections::BTreeMap, io, net::SocketAddr, path::Path, sync::Arc};

pub struct Broker {
    pub raft: Raft,
    pub store: Store,
    pub id: u64,
    cluster_id: String,
    members: BTreeMap<u64, BasicNode>,
}

impl Broker {
    pub async fn open(
        dir: &Path,
        id: u64,
        cluster_id: String,
        members: BTreeMap<u64, BasicNode>,
    ) -> io::Result<Self> {
        Self::open_mode(dir, id, cluster_id, members, false).await
    }

    /// Single-node mode is an explicit evaluation baseline, not fault tolerant.
    pub async fn open_mode(
        dir: &Path,
        id: u64,
        cluster_id: String,
        members: BTreeMap<u64, BasicNode>,
        standalone: bool,
    ) -> io::Result<Self> {
        let expected = if standalone { 1 } else { 3 };
        if cluster_id.is_empty()
            || id == 0
            || members.len() != expected
            || !members.contains_key(&id)
        {
            return Err(invalid(
                "requires nonempty cluster ID, positive node IDs, and exactly three members (one only with --standalone)",
            ));
        }
        let addresses: std::collections::BTreeSet<_> = members.values().map(|n| &n.addr).collect();
        if addresses.len() != expected {
            return Err(invalid("member addresses must be distinct"));
        }
        let identity = serde_json::to_string(
            &json!({"format":"raft-v1","cluster_id":cluster_id,"node_id":id,"members":members}),
        )?;
        let store = Store::open(dir, &identity)?;
        let config = Config {
            cluster_name: cluster_id.clone(),
            heartbeat_interval: 150,
            election_timeout_min: 600,
            election_timeout_max: 1200,
            max_payload_entries: 32,
            snapshot_max_chunk_size: 128 * 1024,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(64),
            max_in_snapshot_log_to_keep: 16,
            purge_batch_size: 1,
            ..Config::default()
        }
        .validate()
        .map_err(io::Error::other)?;
        let raft = Raft::new(
            id,
            Arc::new(config),
            Network {
                cluster_id: cluster_id.clone(),
            },
            store.clone(),
            store.clone(),
        )
        .await
        .map_err(io::Error::other)?;
        Ok(Self {
            raft,
            store,
            id,
            cluster_id,
            members,
        })
    }
    fn check_peer(&self, cluster: &str, target: u64) -> io::Result<()> {
        if cluster != self.cluster_id || target != self.id {
            return Err(invalid("wrong replication cluster or destination node"));
        }
        Ok(())
    }
    fn redirect(&self) -> Response {
        let metrics = self.raft.metrics().borrow().clone();
        let leader = metrics
            .current_leader
            .and_then(|id| self.members.get(&id))
            .and_then(|n| n.addr.parse::<SocketAddr>().ok());
        Response::Redirect { leader }
    }
    pub async fn handle(&self, request: Request) -> io::Result<Response> {
        let data = match request {
            Request::Status => {
                let metrics = self.raft.metrics().borrow().clone();
                let machine = self.store.machine().await.map_err(io::Error::other)?;
                json!({"node_id":self.id,"cluster_id":self.cluster_id,"state":format!("{:?}",metrics.state),
                    "pid":std::process::id(),
                    "leader_id":metrics.current_leader,"term":metrics.current_term,"high_watermark":machine.records.len(),
                    "last_applied":machine.last_applied,"last_log_index":metrics.last_log_index,
                    "snapshot":metrics.snapshot,"purged":metrics.purged,"running":metrics.running_state.is_ok()})
            }
            Request::Initialize => {
                if self.id != *self.members.keys().next().unwrap() {
                    return Err(invalid(
                        "initialize only the lowest-ID node, once, on a fresh cluster",
                    ));
                }
                self.raft
                    .initialize(self.members.clone())
                    .await
                    .map_err(io::Error::other)?;
                json!({"initialized":true})
            }
            Request::Publish { event_id, payload } => {
                Record {
                    offset: 0,
                    event_id: event_id.clone(),
                    payload: payload.clone(),
                }
                .validate()?;
                if self.raft.current_leader().await != Some(self.id) {
                    return Ok(self.redirect());
                }
                match self.raft.client_write(Publish { event_id, payload }).await {
                    Ok(result) => {
                        if let Some(error) = result.data["error"].as_str() {
                            return Err(invalid(error));
                        }
                        result.data
                    }
                    Err(error) => {
                        return Ok(Response::Unavailable {
                            message: error.to_string(),
                        });
                    }
                }
            }
            Request::Fetch { offset, limit } => {
                if limit == 0 || limit > MAX_BATCH {
                    return Err(invalid("limit must be between 1 and 64"));
                }
                if self.raft.current_leader().await != Some(self.id) {
                    return Ok(self.redirect());
                }
                // A stale isolated leader must not serve reads as if it still leads.
                if let Err(error) = self.raft.ensure_linearizable().await {
                    return Ok(Response::Unavailable {
                        message: error.to_string(),
                    });
                }
                let machine = self.store.machine().await.map_err(io::Error::other)?;
                let end = machine.records.len() as u64;
                if offset > end {
                    return Err(invalid("offset exceeds available log"));
                }
                let next = offset.saturating_add(limit as u64).min(end);
                json!({"records":&machine.records[offset as usize..next as usize],"next_offset":next,"high_watermark":end})
            }
            Request::RaftAppend {
                cluster_id,
                target,
                rpc,
            } => {
                self.check_peer(&cluster_id, target)?;
                serde_json::to_value(self.raft.append_entries(serde_json::from_value(rpc)?).await)?
            }
            Request::RaftVote {
                cluster_id,
                target,
                rpc,
            } => {
                self.check_peer(&cluster_id, target)?;
                serde_json::to_value(self.raft.vote(serde_json::from_value(rpc)?).await)?
            }
            Request::RaftSnapshot {
                cluster_id,
                target,
                rpc,
            } => {
                self.check_peer(&cluster_id, target)?;
                serde_json::to_value(
                    self.raft
                        .install_snapshot(serde_json::from_value(rpc)?)
                        .await,
                )?
            }
        };
        Ok(Response::Ok { data })
    }
}
