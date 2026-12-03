//! One ordered message stream, replicated by a three-node Raft cluster.
pub mod broker;
pub mod client;
pub mod log;
pub mod postgres_sink;
pub mod protocol;
pub mod raft_network;
pub mod raft_store;
pub mod raft_types;
pub mod replay;
pub mod server;

use std::io;

pub fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}
