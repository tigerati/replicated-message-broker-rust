//! Wire format: a four-byte unsigned big-endian length, then UTF-8 JSON.
use crate::invalid;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

pub const MAX_FRAME: usize = 2 * 1024 * 1024;
pub const MAX_PAYLOAD: usize = 16 * 1024;
pub const MAX_BATCH: usize = 64;

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Publish {
        event_id: String,
        payload: Value,
    },
    Fetch {
        offset: u64,
        limit: usize,
    },
    Status,
    Initialize,
    RaftAppend {
        cluster_id: String,
        target: u64,
        // Decode the Raft payload separately: serde's internally tagged enum
        // buffer cannot decode Membership's numeric JSON map keys directly.
        rpc: Value,
    },
    RaftVote {
        cluster_id: String,
        target: u64,
        rpc: Value,
    },
    RaftSnapshot {
        cluster_id: String,
        target: u64,
        rpc: Value,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Response {
    Ok { data: Value },
    Error { message: String },
    Redirect { leader: Option<SocketAddr> },
    Unavailable { message: String },
}

impl Response {
    pub fn from_result(result: io::Result<Value>) -> Self {
        match result {
            Ok(data) => Self::Ok { data },
            Err(error) => Self::Error {
                message: error.to_string(),
            },
        }
    }

    pub fn into_data(self) -> io::Result<Value> {
        match self {
            Self::Ok { data } => Ok(data),
            Self::Error { message } => Err(io::Error::other(message)),
            Self::Unavailable { message } => {
                Err(io::Error::new(io::ErrorKind::WouldBlock, message))
            }
            Self::Redirect { leader } => {
                Err(io::Error::other(format!("not leader; leader: {leader:?}")))
            }
        }
    }
}

/// Retry only transient failures; a stable event ID makes ambiguous writes safe.
pub fn cluster_rpc(
    addresses: &[SocketAddr],
    request: &Request,
    timeout: Duration,
) -> io::Result<Value> {
    let deadline = std::time::Instant::now() + timeout;
    if addresses.is_empty() {
        return Err(invalid("at least one broker address is required"));
    }
    let mut targets = addresses.to_vec();
    let mut last = "cluster unavailable".to_string();
    while std::time::Instant::now() < deadline {
        let round = targets.clone();
        for address in round {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let result = (|| -> io::Result<Response> {
                let duration = remaining.min(Duration::from_secs(5));
                let mut stream = TcpStream::connect_timeout(&address, duration)?;
                stream.set_nodelay(true)?;
                stream.set_read_timeout(Some(duration))?;
                stream.set_write_timeout(Some(duration))?;
                write_frame(&mut stream, request)?;
                read_frame(&mut stream)
            })();
            match result {
                Ok(Response::Ok { data }) => return Ok(data),
                Ok(Response::Error { message }) => return Err(invalid(message)),
                Ok(Response::Redirect { leader }) => {
                    if let Some(leader) = leader
                        && !targets.contains(&leader)
                    {
                        targets.insert(0, leader);
                    }
                    last = "election in progress or request sent to follower".into();
                }
                Ok(Response::Unavailable { message }) => last = message,
                Err(error) => last = error.to_string(),
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        format!(
            "cluster request timed out: {last}; publish outcome may be unknown; retry with the same event_id"
        ),
    ))
}

pub async fn read_async<T: DeserializeOwned>(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
) -> io::Result<T> {
    use tokio::io::AsyncReadExt;
    let size = reader.read_u32().await? as usize;
    if size == 0 || size > MAX_FRAME {
        return Err(invalid("invalid frame length"));
    }
    let mut data = vec![0; size];
    reader.read_exact(&mut data).await?;
    serde_json::from_slice(&data).map_err(|e| invalid(e.to_string()))
}

pub async fn write_async<T: Serialize>(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    value: &T,
) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let data = serde_json::to_vec(value)?;
    if data.len() > MAX_FRAME {
        return Err(invalid("frame exceeds 2 MiB"));
    }
    writer.write_u32(data.len() as u32).await?;
    writer.write_all(&data).await?;
    writer.flush().await
}

pub fn write_frame<T: Serialize>(writer: &mut impl Write, value: &T) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|e| invalid(e.to_string()))?;
    if bytes.len() > MAX_FRAME {
        return Err(invalid("frame exceeds 2 MiB"));
    }
    writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
    writer.write_all(&bytes)?;
    writer.flush()
}

pub fn read_frame<T: DeserializeOwned>(reader: &mut impl Read) -> io::Result<T> {
    let mut header = [0; 4];
    reader.read_exact(&mut header)?;
    let size = u32::from_be_bytes(header) as usize;
    if size == 0 || size > MAX_FRAME {
        return Err(invalid("invalid frame length (allowed: 1 byte to 2 MiB)"));
    }
    let mut data = vec![0; size];
    reader.read_exact(&mut data)?;
    serde_json::from_slice(&data).map_err(|e| invalid(e.to_string()))
}

pub fn rpc(address: SocketAddr, request: &Request, timeout: Duration) -> io::Result<Value> {
    let mut stream = TcpStream::connect_timeout(&address, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.set_nodelay(true)?;
    write_frame(&mut stream, request)?;
    read_frame::<Response>(&mut stream)?.into_data()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn raft_membership_survives_the_tagged_wire_envelope() {
        use crate::raft_types::{Entry, TypeConfig};
        use openraft::raft::AppendEntriesRequest;
        use openraft::{BasicNode, CommittedLeaderId, EntryPayload, LogId, Membership, Vote};
        use std::collections::{BTreeMap, BTreeSet};
        let members = BTreeMap::from([
            (1, BasicNode::new("127.0.0.1:7001")),
            (2, BasicNode::new("127.0.0.1:7002")),
            (3, BasicNode::new("127.0.0.1:7003")),
        ]);
        let append = AppendEntriesRequest::<TypeConfig> {
            vote: Vote::new_committed(1, 1),
            prev_log_id: None,
            leader_commit: None,
            entries: vec![Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), 0),
                payload: EntryPayload::Membership(Membership::new(
                    vec![BTreeSet::from([1, 2, 3])],
                    members,
                )),
            }],
        };
        let request = Request::RaftAppend {
            cluster_id: "test".into(),
            target: 2,
            rpc: serde_json::to_value(&append).unwrap(),
        };
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &request).unwrap();
        let Request::RaftAppend { rpc, .. } =
            read_frame::<Request>(&mut Cursor::new(bytes)).unwrap()
        else {
            panic!("wrong request")
        };
        let decoded: AppendEntriesRequest<TypeConfig> = serde_json::from_value(rpc).unwrap();
        assert_eq!(
            serde_json::to_value(decoded).unwrap(),
            serde_json::to_value(append).unwrap()
        );
    }

    #[test]
    fn rejects_oversized_header_without_reading_payload() {
        let mut frame = Cursor::new(((MAX_FRAME + 1) as u32).to_be_bytes());
        assert!(read_frame::<Value>(&mut frame).is_err());
    }

    #[test]
    fn round_trip_and_truncated_frame() {
        let input = serde_json::json!({"hello": "Bangkok \u{1f600}"});
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &input).unwrap();
        assert_eq!(
            read_frame::<Value>(&mut Cursor::new(&bytes)).unwrap(),
            input
        );
        bytes.pop();
        assert!(read_frame::<Value>(&mut Cursor::new(bytes)).is_err());
    }
}
