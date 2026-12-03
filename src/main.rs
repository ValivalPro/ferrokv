mod session;

use std::env;
use std::error::Error;
use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, PoisonError, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use ferrokv::{Db, Options};
use session::{Reply, Session};

const DEFAULT_ADDR: &str = "127.0.0.1:7878";
const DEFAULT_BENCH_COUNT: usize = 100_000;

const USAGE: &str = "usage: ferrokv [--dir <path>] [--sync] [--memtable-mb <n>] <command>

commands:
  repl              interactive shell (default)
  serve [addr]      start a TCP server (default 127.0.0.1:7878)
  bench [count]     run a write/read benchmark (default 100000)

options:
  --dir <path>      data directory (default ./data)
  --sync            fsync the write-ahead log after every write
  --memtable-mb <n> memtable size before flushing to disk (default 4)";

type AppResult = Result<(), Box<dyn Error>>;

struct Config {
    dir: PathBuf,
    options: Options,
    command: Vec<String>,
}

fn main() -> ExitCode {
    let config = match parse_args() {
        Ok(config) => config,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
    };
    let result = match config.command.first().map(String::as_str) {
        None | Some("repl") => run_repl(&config),
        Some("serve") => {
            let addr = config.command.get(1).map_or(DEFAULT_ADDR, String::as_str);
            run_server(&config, addr)
        }
        Some("bench") => match config.command.get(1).map(|n| n.parse::<usize>()).transpose() {
            Ok(count) => run_bench(&config, count.unwrap_or(DEFAULT_BENCH_COUNT)),
            Err(_) => Err("bench count must be a positive number".into()),
        },
        Some(other) => Err(format!("unknown command: {other}\n\n{USAGE}").into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn parse_args() -> Result<Config, String> {
    let mut args = env::args().skip(1);
    let mut dir = PathBuf::from("data");
    let mut options = Options::default();
    let mut command = Vec::new();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" => dir = args.next().map(PathBuf::from).ok_or("--dir requires a path")?,
            "--sync" => options.sync_writes = true,
            "--memtable-mb" => {
                let megabytes: usize = args
                    .next()
                    .and_then(|value| value.parse().ok())
                    .filter(|&value| value > 0)
                    .ok_or("--memtable-mb requires a positive number")?;
                options.memtable_size = megabytes * 1024 * 1024;
            }
            "-h" | "--help" => return Err(USAGE.to_string()),
            _ => command.push(arg),
        }
    }
    Ok(Config {
        dir,
        options,
        command,
    })
}

fn open_db(config: &Config) -> Result<Db, Box<dyn Error>> {
    Ok(Db::open_with(&config.dir, config.options.clone())?)
}

fn run_repl(config: &Config) -> AppResult {
    let db = RwLock::new(open_db(config)?);
    let mut session = Session::new();
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    println!("ferrokv - data in {} - type HELP", config.dir.display());
    loop {
        print!("ferrokv> ");
        stdout.flush()?;
        let mut line = String::new();
        if stdin.lock().read_line(&mut line)? == 0 {
            break;
        }
        match session.execute(&db, &line) {
            Reply::Text(text) if text.is_empty() => {}
            Reply::Text(text) => println!("{text}"),
            Reply::Quit => break,
        }
    }
    db.write().unwrap_or_else(PoisonError::into_inner).sync()?;
    Ok(())
}

fn run_server(config: &Config, addr: &str) -> AppResult {
    let db = Arc::new(RwLock::new(open_db(config)?));
    let listener = TcpListener::bind(addr)?;
    println!(
        "ferrokv listening on {} - data in {}",
        listener.local_addr()?,
        config.dir.display()
    );
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(stream) => stream,
            Err(error) => {
                eprintln!("connection failed: {error}");
                continue;
            }
        };
        let db = Arc::clone(&db);
        thread::spawn(move || {
            if let Err(error) = handle_client(stream, &db) {
                eprintln!("client error: {error}");
            }
        });
    }
    Ok(())
}

fn handle_client(stream: TcpStream, db: &RwLock<Db>) -> io::Result<()> {
    let peer = stream.peer_addr()?;
    println!("client connected: {peer}");
    let mut writer = stream.try_clone()?;
    let reader = BufReader::new(stream);
    let mut session = Session::new();
    for line in reader.lines() {
        match session.execute(db, &line?) {
            Reply::Text(text) => {
                writer.write_all(text.as_bytes())?;
                writer.write_all(b"\n")?;
            }
            Reply::Quit => {
                writer.write_all(b"BYE\n")?;
                break;
            }
        }
    }
    println!("client disconnected: {peer}");
    Ok(())
}

fn run_bench(config: &Config, count: usize) -> AppResult {
    if count == 0 {
        return Err("bench count must be a positive number".into());
    }
    let dir = config.dir.join("bench");
    let _ = fs::remove_dir_all(&dir);
    let mut db = Db::open_with(&dir, config.options.clone())?;
    let keys: Vec<Vec<u8>> = (0..count as u64)
        .map(|i| format!("key{:016x}", scramble(i)).into_bytes())
        .collect();
    let value = vec![b'x'; 100];

    println!("benchmark: {count} keys, 100-byte values, sync={}", config.options.sync_writes);

    let started = Instant::now();
    for key in &keys {
        db.put(key.clone(), value.clone())?;
    }
    report("random writes", count, started.elapsed());

    let started = Instant::now();
    for key in &keys {
        if db.get(key)?.is_none() {
            return Err("a key went missing during the benchmark".into());
        }
    }
    report("random reads", count, started.elapsed());

    let started = Instant::now();
    for i in 0..count as u64 {
        db.get(format!("missing{i}"))?;
    }
    report("missing-key reads", count, started.elapsed());

    let started = Instant::now();
    let scanned = db.scan("", None, usize::MAX)?.len();
    report("full scan", scanned, started.elapsed());

    let started = Instant::now();
    db.compact()?;
    println!("{:<20} {:>10.2?}", "compaction", started.elapsed());

    let stats = db.stats();
    println!(
        "\nsstables: {}, entries: {}, size on disk: {:.2} MiB, flushes: {}, compactions: {}",
        stats.sstables,
        stats.sstable_entries,
        stats.sstable_bytes as f64 / (1024.0 * 1024.0),
        stats.flushes,
        stats.compactions
    );

    drop(db);
    fs::remove_dir_all(&dir)?;
    Ok(())
}

fn report(label: &str, count: usize, elapsed: Duration) {
    let per_second = count as f64 / elapsed.as_secs_f64().max(f64::EPSILON);
    println!("{label:<20} {elapsed:>10.2?}   {per_second:>12.0} ops/s");
}

fn scramble(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}
