//! A deliberately small broker: one ordered log, a fixed leader, and one backup.
pub mod broker;
pub mod client;
pub mod log;
pub mod protocol;
pub mod replay;
pub mod server;

use std::io;

pub fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}
