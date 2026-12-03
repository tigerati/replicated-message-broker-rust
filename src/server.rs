//! Bounded connection workers, one framed request per connection.
use crate::{
    broker::Broker,
    protocol::{Request, Response, read_frame, write_frame},
};
use std::{
    io,
    net::TcpListener,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

pub fn serve(listener: TcpListener, broker: Broker) -> io::Result<()> {
    let broker = Arc::new(Mutex::new(broker));
    let active = Arc::new(AtomicUsize::new(0));
    for connection in listener.incoming() {
        let mut stream = connection?;
        if active.load(Ordering::SeqCst) >= 64 {
            continue;
        }
        active.fetch_add(1, Ordering::SeqCst);
        let active = Arc::clone(&active);
        let broker = Arc::clone(&broker);
        thread::spawn(move || {
            let _ = (|| -> io::Result<()> {
                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                let response = match read_frame::<Request>(&mut stream) {
                    Ok(request) => Response::from_result(
                        broker
                            .lock()
                            .map_err(|_| io::Error::other("broker lock poisoned"))?
                            .handle(request),
                    ),
                    Err(error) => Response::from_result(Err(error)),
                };
                write_frame(&mut stream, &response)
            })();
            active.fetch_sub(1, Ordering::SeqCst);
        });
    }
    Ok(())
}
