use rmb::{
    broker::{Broker, Role},
    client::Consumer,
    invalid,
    protocol::{Request, rpc},
    replay, server,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    env, io,
    net::{SocketAddr, TcpListener},
    path::Path,
    thread,
    time::Duration,
};

const HELP: &str = "rmb broker --role leader|backup --listen HOST:PORT --data DIR --cluster ID [--backup HOST:PORT]
rmb publish --addr HOST:PORT --id ID --json JSON
rmb fetch --addr HOST:PORT [--offset 0] [--limit 64]
rmb status|sync --addr HOST:PORT
rmb replay --addr HOST:PORT --csv FILE --source DATASET_ID [--limit N]
rmb consume --addr HOST:PORT --data DIR --name NAME --source CLUSTER_ID [--mode storage|analytics] [--follow]

Storage consumers print newly journaled records as JSON lines. Analytics consumers
print cumulative event counts. Both retain their own durable journal/checkpoint.
Use numeric IP addresses (for example 127.0.0.1:7000).";

struct Options(BTreeMap<String, String>);
impl Options {
    fn parse() -> io::Result<(String, Self)> {
        let mut args = env::args().skip(1);
        let command = args.next().unwrap_or_else(|| "help".into());
        let mut values = BTreeMap::new();
        while let Some(key) = args.next() {
            if !key.starts_with("--") {
                return Err(invalid(format!("expected option, got {key}")));
            }
            let value = if key == "--follow" {
                "true".into()
            } else {
                args.next()
                    .ok_or_else(|| invalid(format!("missing value for {key}")))?
            };
            if values.insert(key.clone(), value).is_some() {
                return Err(invalid(format!("duplicate option {key}")));
            }
        }
        Ok((command, Self(values)))
    }
    fn take(&mut self, key: &str) -> io::Result<String> {
        self.0
            .remove(key)
            .ok_or_else(|| invalid(format!("missing {key}")))
    }
    fn default(&mut self, key: &str, fallback: &str) -> String {
        self.0.remove(key).unwrap_or_else(|| fallback.into())
    }
    fn finish(self) -> io::Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(invalid(format!("unknown options: {:?}", self.0.keys())))
        }
    }
}
fn number<T: std::str::FromStr>(text: &str) -> io::Result<T> {
    text.parse()
        .map_err(|_| invalid(format!("invalid value: {text}")))
}

fn run() -> io::Result<()> {
    let (command, mut options) = Options::parse()?;
    if matches!(command.as_str(), "help" | "--help" | "-h") {
        println!("{HELP}");
        return Ok(());
    }
    if command == "broker" {
        let role = match options.take("--role")?.as_str() {
            "leader" => Role::Leader,
            "backup" => Role::Backup,
            _ => return Err(invalid("role must be leader or backup")),
        };
        let listen: SocketAddr = number(&options.take("--listen")?)?;
        let data = options.take("--data")?;
        let cluster = options.take("--cluster")?;
        let backup = options
            .0
            .remove("--backup")
            .map(|s| number(&s))
            .transpose()?;
        options.finish()?;
        let broker = Broker::open(Path::new(&data), role, &cluster, backup)?;
        let listener = TcpListener::bind(listen)?;
        eprintln!("{role:?} listening on {}", listener.local_addr()?);
        return server::serve(listener, broker);
    }
    let address: SocketAddr = number(&options.take("--addr")?)?;
    if command == "replay" {
        let path = options.take("--csv")?;
        let source = options.take("--source")?;
        let limit = number(&options.default("--limit", &usize::MAX.to_string()))?;
        options.finish()?;
        println!(
            "{}",
            serde_json::json!({"replayed":replay::replay(Path::new(&path),address,&source,limit)?})
        );
        return Ok(());
    }
    if command == "consume" {
        let data = options.take("--data")?;
        let name = options.take("--name")?;
        let source = options.take("--source")?;
        let mode = options.default("--mode", "storage");
        if mode != "storage" && mode != "analytics" {
            return Err(invalid("mode must be storage or analytics"));
        }
        let follow = options.0.remove("--follow").is_some();
        options.finish()?;
        let mut consumer = Consumer::open(Path::new(&data), &name, &source)?;
        loop {
            let records = consumer.poll(address)?;
            for record in &records {
                if mode == "storage" {
                    println!("{}", serde_json::to_string(record)?);
                }
            }
            if mode == "analytics" && (!records.is_empty() || !follow) {
                println!("{}", consumer.analytics());
            }
            if records.is_empty() {
                if !follow {
                    break;
                }
                thread::sleep(Duration::from_millis(250));
            }
        }
        return Ok(());
    }
    let request = match command.as_str() {
        "status" => Request::Status,
        "sync" => Request::Sync,
        "publish" => Request::Publish {
            event_id: options.take("--id")?,
            payload: serde_json::from_str::<Value>(&options.take("--json")?)?,
        },
        "fetch" => Request::Fetch {
            offset: number(&options.default("--offset", "0"))?,
            limit: number(&options.default("--limit", "64"))?,
        },
        _ => return Err(invalid(format!("unknown command: {command}\n{HELP}"))),
    };
    options.finish()?;
    println!("{}", rpc(address, &request, Duration::from_secs(30))?);
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}
