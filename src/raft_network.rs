//! Framed JSON transport for OpenRaft. Every request checks cluster and node ID.
use crate::{
    protocol::{Request, Response, read_async, write_async},
    raft_types::TypeConfig,
};
use openraft::error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, RaftNetwork, RaftNetworkFactory};
use serde::de::DeserializeOwned;
use std::{io, time::Duration};

pub struct Network {
    pub cluster_id: String,
}
pub struct Connection {
    cluster_id: String,
    target: u64,
    address: String,
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Connection;
    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Connection {
        Connection {
            cluster_id: self.cluster_id.clone(),
            target,
            address: node.addr.clone(),
        }
    }
}

impl Connection {
    async fn send<T, E>(
        &self,
        request: Request,
        option: RPCOption,
    ) -> Result<T, RPCError<u64, BasicNode, RaftError<u64, E>>>
    where
        T: DeserializeOwned,
        E: std::error::Error + DeserializeOwned,
    {
        let result = tokio::time::timeout(option.hard_ttl().min(Duration::from_secs(3)), async {
            let mut stream = tokio::net::TcpStream::connect(&self.address).await?;
            stream.set_nodelay(true)?;
            write_async(&mut stream, &request).await?;
            let data = read_async::<Response>(&mut stream).await?.into_data()?;
            serde_json::from_value::<Result<T, RaftError<u64, E>>>(data).map_err(io::Error::other)
        })
        .await
        .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?
        .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        result.map_err(|e| RPCError::RemoteError(RemoteError::new(self.target, e)))
    }
}

impl RaftNetwork<TypeConfig> for Connection {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.send(
            Request::RaftAppend {
                cluster_id: self.cluster_id.clone(),
                target: self.target,
                rpc: serde_json::to_value(rpc)
                    .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?,
            },
            option,
        )
        .await
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.send(
            Request::RaftVote {
                cluster_id: self.cluster_id.clone(),
                target: self.target,
                rpc: serde_json::to_value(rpc)
                    .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?,
            },
            option,
        )
        .await
    }
    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        self.send(
            Request::RaftSnapshot {
                cluster_id: self.cluster_id.clone(),
                target: self.target,
                rpc: serde_json::to_value(rpc)
                    .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?,
            },
            option,
        )
        .await
    }
}
