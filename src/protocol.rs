//! Wire format: a four-byte unsigned big-endian length, then UTF-8 JSON.
use crate::{invalid, log::Record};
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
    Sync,
    ReplicaStatus {
        cluster_id: String,
    },
    ReplicaFetch {
        cluster_id: String,
        offset: u64,
        limit: usize,
    },
    ReplicaAppend {
        cluster_id: String,
        record: Record,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Response {
    Ok { data: Value },
    Error { message: String },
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
        }
    }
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
