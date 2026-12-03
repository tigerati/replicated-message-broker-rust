//! Raft indices include blank/membership entries; message offsets do not.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Cursor;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Publish {
    pub event_id: String,
    pub payload: Value,
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Publish,
        R = Value,
);

pub type Raft = openraft::Raft<TypeConfig>;
pub type Entry = openraft::Entry<TypeConfig>;
