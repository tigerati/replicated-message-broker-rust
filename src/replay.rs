//! Retailrocket CSV replay. Stable IDs make repeating the same input idempotent.
use crate::{
    invalid,
    protocol::{Request, cluster_rpc},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    io,
    net::SocketAddr,
    path::Path,
    time::{Duration, Instant},
};

struct RateLimiter {
    interval: Option<Duration>,
    last_start: Option<Instant>,
}
impl RateLimiter {
    fn new(rate: Option<f64>) -> io::Result<Self> {
        let interval = rate
            .map(|rate| {
                if !rate.is_finite() || rate <= 0.0 || rate > 1_000_000.0 {
                    return Err(invalid(
                        "rate must be finite and between 0 (exclusive) and 1000000 events/second",
                    ));
                }
                let interval = Duration::try_from_secs_f64(1.0 / rate)
                    .map_err(|_| invalid("rate is too small"))?;
                Instant::now()
                    .checked_add(interval)
                    .ok_or_else(|| invalid("rate interval exceeds clock range"))?;
                Ok(interval)
            })
            .transpose()?;
        Ok(Self {
            interval,
            last_start: None,
        })
    }
    fn delay(&self, now: Instant) -> Duration {
        match (self.interval, self.last_start) {
            (Some(interval), Some(last)) => {
                interval.saturating_sub(now.saturating_duration_since(last))
            }
            _ => Duration::ZERO,
        }
    }
    fn wait(&mut self) {
        let delay = self.delay(Instant::now());
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        self.last_start = Some(Instant::now());
    }
}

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
    replay_with_rate(path, addresses, source, limit, None)
}

pub fn replay_with_rate(
    path: &Path,
    addresses: &[SocketAddr],
    source: &str,
    limit: usize,
    rate: Option<f64>,
) -> io::Result<usize> {
    if source.is_empty() {
        return Err(invalid("source must not be empty"));
    }
    let mut limiter = RateLimiter::new(rate)?;
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_path(path)?;
    let mut count = 0;
    for (index, row) in reader.deserialize::<Event>().take(limit).enumerate() {
        let event = row.map_err(|e| invalid(format!("CSV row {}: {e}", index + 2)))?;
        if !matches!(event.event.as_str(), "view" | "addtocart" | "transaction") {
            return Err(invalid("unknown Retailrocket event type"));
        }
        limiter.wait();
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rate_validation_spacing_and_no_catch_up_burst() {
        for rate in [
            0.0,
            -1.0,
            f64::NAN,
            f64::INFINITY,
            1_000_001.0,
            f64::MIN_POSITIVE,
        ] {
            assert!(RateLimiter::new(Some(rate)).is_err());
        }
        let now = Instant::now();
        let mut limiter = RateLimiter::new(Some(10.0)).unwrap();
        assert_eq!(limiter.delay(now), Duration::ZERO);
        limiter.last_start = Some(now);
        assert_eq!(
            limiter.delay(now + Duration::from_millis(40)),
            Duration::from_millis(60)
        );
        assert_eq!(limiter.delay(now + Duration::from_secs(10)), Duration::ZERO);
        limiter.last_start = Some(now + Duration::from_secs(10));
        assert_eq!(
            limiter.delay(now + Duration::from_secs(10)),
            Duration::from_millis(100)
        );
        assert_eq!(RateLimiter::new(None).unwrap().delay(now), Duration::ZERO);
    }
}
