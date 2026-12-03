use rmb::{
    broker::Broker,
    client::Consumer,
    invalid,
    postgres_sink::PostgresConsumer,
    protocol::{Request, cluster_rpc},
    replay, server,
};
use serde_json::Value;
use std::{collections::BTreeMap, env, io, net::SocketAddr, path::Path, thread, time::Duration};

const HELP: &str = "rmb broker --id N --listen IP:PORT --data DIR --cluster ID --members 1=IP:PORT,2=IP:PORT,3=IP:PORT [--standalone]
rmb init --addr IP:PORT
rmb publish --addr IP:PORT,IP:PORT,IP:PORT --id ID --json JSON
rmb fetch --addr IP:PORT,IP:PORT,IP:PORT [--offset 0] [--limit 64]
rmb status --addr IP:PORT
rmb replay --addr IP:PORT,IP:PORT,IP:PORT --csv FILE --source DATASET_ID [--limit N] [--rate EVENTS_PER_SECOND]
rmb consume --addr IP:PORT,IP:PORT,IP:PORT --data DIR --name NAME --source CLUSTER_ID [--mode storage|analytics|postgres] [--database-env RMB_DATABASE_URL] [--follow]

Storage consumers print newly journaled records as JSON lines. Analytics consumers
print cumulative event counts. Both retain their own durable journal/checkpoint.
Postgres mode uses a local checkpoint after a database transaction; configure its
connection using RMB_DATABASE_URL (or the environment variable named by --database-env).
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
            let value = if key == "--follow" || key == "--standalone" {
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
        let id: u64 = number(&options.take("--id")?)?;
        let listen: SocketAddr = number(&options.take("--listen")?)?;
        let data = options.take("--data")?;
        let cluster = options.take("--cluster")?;
        let mut members = BTreeMap::new();
        for member in options.take("--members")?.split(',') {
            let (node, address) = member
                .split_once('=')
                .ok_or_else(|| invalid("members must be ID=IP:PORT pairs"))?;
            let node: u64 = number(node)?;
            let address: SocketAddr = number(address)?;
            if node == 0
                || members
                    .insert(node, openraft::BasicNode::new(address.to_string()))
                    .is_some()
            {
                return Err(invalid("member IDs must be positive and distinct"));
            }
        }
        if members.get(&id).map(|n| n.addr.as_str()) != Some(listen.to_string().as_str()) {
            return Err(invalid(
                "listen address must match this node's member address",
            ));
        }
        let standalone = options.0.remove("--standalone").is_some();
        options.finish()?;
        return tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()?
            .block_on(async {
                let broker =
                    Broker::open_mode(Path::new(&data), id, cluster, members, standalone).await?;
                let listener = tokio::net::TcpListener::bind(listen).await?;
                eprintln!("Raft node {id} listening on {}", listener.local_addr()?);
                server::serve(listener, broker).await
            });
    }
    let addresses: Vec<SocketAddr> = options
        .take("--addr")?
        .split(',')
        .map(number)
        .collect::<io::Result<_>>()?;
    if command == "replay" {
        let path = options.take("--csv")?;
        let source = options.take("--source")?;
        let limit = number(&options.default("--limit", &usize::MAX.to_string()))?;
        let rate = options
            .0
            .remove("--rate")
            .map(|v| number::<f64>(&v))
            .transpose()?;
        options.finish()?;
        println!(
            "{}",
            serde_json::json!({"replayed":replay::replay_with_rate(Path::new(&path),&addresses,&source,limit,rate)?})
        );
        return Ok(());
    }
    if command == "consume" {
        let data = options.take("--data")?;
        let name = options.take("--name")?;
        let source = options.take("--source")?;
        let mode = options.default("--mode", "storage");
        if mode != "storage" && mode != "analytics" && mode != "postgres" {
            return Err(invalid("mode must be storage, analytics, or postgres"));
        }
        let follow = options.0.remove("--follow").is_some();
        let database_env = if mode == "postgres" {
            Some(options.default("--database-env", "RMB_DATABASE_URL"))
        } else {
            None
        };
        options.finish()?;
        if let Some(variable) = database_env {
            let url=env::var(&variable).map_err(|_|invalid(format!("set environment variable {variable} with the PostgreSQL connection configuration")))?;
            let mut consumer = PostgresConsumer::open(Path::new(&data), &name, &source, &url)?;
            loop {
                let count = consumer.poll(&addresses)?;
                if count > 0 || !follow {
                    println!(
                        "{}",
                        serde_json::json!({"processed":count,"next_offset":consumer.next_offset()})
                    );
                }
                if count == 0 {
                    if !follow {
                        break;
                    }
                    thread::sleep(Duration::from_millis(250));
                }
            }
            return Ok(());
        }
        let mut consumer = Consumer::open(Path::new(&data), &name, &source)?;
        loop {
            let records = consumer.poll_cluster(&addresses)?;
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
        "init" => Request::Initialize,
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
    println!(
        "{}",
        cluster_rpc(&addresses, &request, Duration::from_secs(15))?
    );
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}
