//! Async sockets keep client requests from blocking Raft heartbeats and votes.
use crate::{
    broker::Broker,
    protocol::{Request, Response, read_async, write_async},
};
use std::{io, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore, time::timeout};

pub async fn serve(listener: TcpListener, broker: Broker) -> io::Result<()> {
    let broker = Arc::new(broker);
    // Reserve independent capacity for peer traffic so waiting client writes
    // cannot consume all workers and prevent the quorum they are waiting for.
    let client_slots = Arc::new(Semaphore::new(64));
    let peer_slots = Arc::new(Semaphore::new(32));
    let connections = Arc::new(Semaphore::new(128));
    loop {
        let (mut stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        let Ok(connection) = connections.clone().try_acquire_owned() else {
            continue;
        };
        let broker = broker.clone();
        let clients = client_slots.clone();
        let peers = peer_slots.clone();
        tokio::spawn(async move {
            let _connection = connection;
            let operation = async {
                let request = read_async::<Request>(&mut stream).await?;
                let peer = matches!(
                    &request,
                    Request::RaftAppend { .. }
                        | Request::RaftVote { .. }
                        | Request::RaftSnapshot { .. }
                );
                let slots = if peer { peers } else { clients };
                let response = match slots.try_acquire_owned() {
                    Ok(_permit) => {
                        match timeout(Duration::from_secs(4), broker.handle(request)).await {
                            Ok(Ok(response)) => response,
                            Ok(Err(error)) => Response::Error {
                                message: error.to_string(),
                            },
                            Err(_) => Response::Unavailable {
                                message: "request timed out; publish outcome may be unknown".into(),
                            },
                        }
                    }
                    Err(_) => Response::Unavailable {
                        message: "broker busy; retry later".into(),
                    },
                };
                write_async(&mut stream, &response).await
            };
            match timeout(Duration::from_secs(6), operation).await {
                Ok(Err(error)) => eprintln!("connection error: {error}"),
                Err(_) => eprintln!("connection timed out"),
                _ => {}
            }
        });
    }
}
