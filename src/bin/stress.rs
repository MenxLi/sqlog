//! Load generator for sqlog.
//!
//! Deliberately built on `std::thread` only: no new dependencies and no new dependency features
//! (clap and anyhow are already used by the server). Measurements back this up — the server
//! saturates at ~24k req/s with only 32-64 requests in flight, and one OS thread per keep-alive
//! connection costs ~0.0007 core per connection, so async would buy nothing where it matters.
//! If you ever need thousands of in-flight requests, that is the point where async would pay off.
//!
//! Two things to know about the numbers this prints:
//!
//! - Latency is measured from the moment a request was *scheduled*, not from when a thread got
//!   around to sending it. With `--rate` (open loop) client-side queueing therefore shows up in
//!   the percentiles instead of hiding — the classic coordinated-omission trap. Without `--rate`
//!   this is a closed loop: it reports maximum throughput, and only low-load latency is trusted.
//! - The HTTP/1.1 client is hand written on purpose (fewer client layers between us and the
//!   server, buffers reused per connection). Responses are read assuming a `Content-Length`
//!   header, which axum always sends.
//!
//! ```sh
//! cargo build --release --bin sqlog --bin stress
//! ./target/release/sqlog --n-shards 8 -q &
//! ./target/release/stress -c 64 --loggers 4 --records-per-logger 100000 --batch 8
//! ./target/release/stress --rate 120000 -c 96 --loggers 4 --records-per-logger 100000 --batch 8
//! ```

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;

/// Stress test the sqlog HTTP endpoints.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Base URL of the server
    #[arg(long, default_value = "http://127.0.0.1:3000")]
    base_url: String,

    /// Number of in-flight requests; one OS thread and one keep-alive connection each
    #[arg(long, short, visible_alias = "threads", default_value_t = 128)]
    concurrency: usize,

    /// Number of loggers to spread the load over (named logger-0000..)
    #[arg(long, default_value_t = 2)]
    loggers: usize,

    /// Explicit logger names, comma separated. Overrides --loggers.
    #[arg(long, value_delimiter = ',')]
    logger_names: Vec<String>,

    /// Log records to send per logger
    #[arg(long, default_value_t = 100_000)]
    records_per_logger: usize,

    /// Records per HTTP request. 1 uses /log, anything above uses /log_batch.
    #[arg(long, default_value_t = 8)]
    batch: usize,

    /// Target record rate in records/s. Enables open-loop mode.
    #[arg(long)]
    rate: Option<f64>,

    /// Log level sent with every record
    #[arg(long, default_value = "info")]
    level: String,

    /// Bearer token, required when the server was started with --token
    #[arg(long)]
    token: Option<String>,

    /// Per-request timeout in seconds
    #[arg(long, default_value_t = 10.0)]
    timeout: f64,

    /// Disable the live progress line
    #[arg(long, default_value_t = false)]
    quiet: bool,
}

/// Shared state of a running test.
struct Work {
    args: Arc<Args>,
    loggers: Vec<String>,
    host: String,
    port: u16,
    total_requests: usize,
    next: AtomicUsize,
    done: AtomicUsize,
    stop: AtomicBool,
    start: Instant,
    /// Time between two scheduled requests; only meaningful together with `scheduled_at`.
    slot: Option<Duration>,
}

impl Work {
    /// When request `index` was supposed to go out. Without `--rate` this is "as soon as possible".
    fn scheduled_at(&self, index: usize) -> Instant {
        match self.slot {
            // f64 seconds instead of slot * index, so a long run cannot overflow a Duration
            Some(slot) => self.start + Duration::from_secs_f64(index as f64 * slot.as_secs_f64()),
            None => Instant::now(),
        }
    }
}

/// Per-connection outcome, merged once all connections are done.
#[derive(Default)]
struct Summary {
    ok: usize,
    latency: Vec<f64>,
    errors: Vec<String>,
}

impl Summary {
    fn fail(&mut self, error: impl Into<String>) {
        self.errors.push(error.into());
    }

    fn merge(&mut self, other: Summary) {
        self.ok += other.ok;
        self.latency.extend(other.latency);
        self.errors.extend(other.errors);
    }
}

/// Append `items` as the contents of a JSON array.
fn push_array(out: &mut Vec<u8>, items: impl Iterator<Item = impl std::fmt::Display>) {
    for (i, item) in items.enumerate() {
        if i > 0 {
            out.push(b',');
        }
        let _ = write!(out, "{item}");
    }
}

/// Columnar batch body, or a single object when `records == 1`. Reuses `out`'s allocation.
fn build_body(out: &mut Vec<u8>, args: &Args, logger: &str, seq: usize, records: usize) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64();
    out.clear();

    if records == 1 {
        let _ = write!(
            out,
            r#"{{"timestamp":{now:.3},"level":"{}","code":1001,"message":"stress logger={logger} seq={seq}"}}"#,
            args.level,
        );
        return;
    }

    out.extend_from_slice(br#"{"timestamps":["#);
    push_array(out, (0..records).map(|i| format!("{:.3}", now + i as f64 * 0.001)));
    out.extend_from_slice(br#"],"levels":["#);
    push_array(out, (0..records).map(|_| format!(r#""{}""#, args.level)));
    out.extend_from_slice(br#"],"codes":["#);
    push_array(out, (0..records).map(|_| 1001));
    out.extend_from_slice(br#"],"messages":["#);
    push_array(out, (0..records).map(|i| format!("\"stress logger={logger} seq={}\"", seq + i)));
    out.extend_from_slice(b"]}");
}

/// Send one POST, then read the status line and drain the body so the connection stays in sync.
fn send_and_read(
    conn: &mut BufReader<TcpStream>,
    host_port: &str,
    args: &Args,
    path: &str,
    body: &[u8],
) -> Result<u16> {
    let mut request: Vec<u8> = Vec::with_capacity(256 + body.len());
    let _ = write!(
        request,
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/json\r\n\
         Connection: keep-alive\r\n",
    );
    if let Some(token) = &args.token {
        let _ = write!(request, "Authorization: Bearer {token}\r\n");
    }
    let _ = write!(request, "Content-Length: {}\r\n\r\n", body.len());
    request.extend_from_slice(body);

    conn.get_ref().write_all(&request)?;
    conn.get_ref().flush()?;

    let mut status = 0u16;
    let mut content_length = 0usize;
    let mut line: Vec<u8> = Vec::with_capacity(128);
    loop {
        line.clear();
        if conn.read_until(b'\n', &mut line)? == 0 {
            anyhow::bail!("connection closed by server");
        }
        let header = String::from_utf8_lossy(&line);
        let header = header.trim_end(); // the blank line ends the headers
        if header.is_empty() {
            break;
        }
        if let Some(rest) = header.strip_prefix("HTTP/1.1 ") {
            status = rest.split(' ').next().unwrap_or("0").parse().unwrap_or(0);
        } else if let Some((name, value)) = header.split_once(':')
            && name.trim().eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            }
    }

    if content_length > 0 {
        let mut body = vec![0u8; content_length];
        conn.read_exact(&mut body)?; // axum replies "OK", so this is tiny
    }
    Ok(status)
}

/// Drive one keep-alive connection until the schedule is exhausted.
fn drive(work: Arc<Work>) -> Summary {
    let args = Arc::clone(&work.args);
    let timeout = Duration::from_secs_f64(args.timeout);
    let host_port = format!("{}:{}", work.host, work.port);

    let mut summary = Summary::default();
    let mut conn: Option<BufReader<TcpStream>> = None;
    let mut body: Vec<u8> = Vec::with_capacity(4096);

    loop {
        let index = work.next.fetch_add(1, Ordering::Relaxed);
        if index >= work.total_requests {
            break;
        }
        let scheduled = work.scheduled_at(index);
        if scheduled > Instant::now() {
            thread::sleep(scheduled - Instant::now());
        }

        if conn.is_none() {
            match connect(&work.host, work.port, timeout) {
                Ok(stream) => conn = Some(BufReader::new(stream)),
                Err(e) => {
                    summary.fail(format!("connect: {e}"));
                    thread::sleep(Duration::from_millis(50));
                    continue;
                }
            }
        }

        // round-robin the work items over the loggers
        let logger = &work.loggers[index % work.loggers.len()];
        let seq = (index / work.loggers.len()) * args.batch + 1;
        let records = args.batch.min(args.records_per_logger - (seq - 1));
        let path = if records > 1 { "/{logger}/log_batch" } else { "/{logger}/log" };
        let path = path.replace("{logger}", logger);

        build_body(&mut body, &args, logger, seq, records);

        let stream = conn.as_mut().unwrap();
        match send_and_read(stream, &host_port, &args, &path, &body) {
            Ok(200) => {
                summary.ok += 1;
                summary.latency.push(scheduled.elapsed().as_secs_f64() * 1000.0);
            }
            Ok(status) => summary.fail(format!("http status {status}")),
            Err(e) => {
                summary.fail(format!("{e:#}"));
                conn = None; // the connection is unusable now, reconnect next round
            }
        }
        work.done.fetch_add(1, Ordering::Relaxed);
    }
    summary
}

fn connect(host: &str, port: u16, timeout: Duration) -> Result<TcpStream> {
    let addr = (host, port)
        .to_socket_addrs()?
        .next()
        .with_context(|| format!("cannot resolve {host}:{port}"))?;
    let stream = TcpStream::connect_timeout(&addr, timeout)?;
    stream.set_nodelay(true)?; // requests are small, no point delaying them
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    Ok(stream)
}

fn run(args: Args) -> Result<()> {
    let loggers = if args.logger_names.is_empty() {
        (0..args.loggers).map(|i| format!("logger-{i:04}")).collect()
    } else {
        args.logger_names.clone()
    };
    if loggers.is_empty() {
        anyhow::bail!("no logger names");
    }

    let batch = args.batch.max(1);
    let total_requests = args.records_per_logger.div_ceil(batch) * loggers.len();
    let total_records = args.records_per_logger * loggers.len();
    let concurrency = args.concurrency.clamp(1, total_requests);
    let records_per_request = batch.min(args.records_per_logger) as f64;

    // "http://host:port" -> ("host", port)
    let base = args
        .base_url
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string(); // owned, so `args` can be moved into the Arc below
    let Some((host, port)) = base.rsplit_once(':') else {
        anyhow::bail!("--base-url must include a port, e.g. http://127.0.0.1:3000");
    };
    let port = port.parse().context("bad --base-url port")?;

    let slot = match args.rate {
        Some(records_per_second) if records_per_second > 0.0 => {
            Some(Duration::from_secs_f64(records_per_second.recip() * records_per_request))
        }
        Some(_) => anyhow::bail!("--rate must be greater than 0"),
        None => None,
    };

    let work = Arc::new(Work {
        args: Arc::new(args),
        loggers,
        host: host.to_string(),
        port,
        total_requests,
        next: AtomicUsize::new(0),
        done: AtomicUsize::new(0),
        stop: AtomicBool::new(false),
        start: Instant::now(),
        slot,
    });

    println!(
        "base_url=http://{}:{} concurrency={concurrency} loggers={} batch={batch} \
         records={total_records} requests={total_requests} mode={}",
        work.host,
        work.port,
        work.loggers.len(),
        match work.args.rate {
            Some(rate) => format!("open-loop, target {rate:.0} records/s"),
            None => "closed-loop, max throughput".to_string(),
        },
    );

    // live progress line, refreshed twice a second from its own thread
    let reporter = if work.args.quiet {
        None
    } else {
        let work = Arc::clone(&work);
        Some(thread::spawn(move || {
            while !work.stop.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(500));
                let secs = work.start.elapsed().as_secs_f64();
                let done = work.done.load(Ordering::Relaxed);
                print!(
                    "\r{done:>9}/{:<9} reqs  {:>7.0} req/s  {:>9.0} records/s{:<8}",
                    work.total_requests,
                    done as f64 / secs,
                    done as f64 * records_per_request / secs,
                    "",
                );
                std::io::stdout().flush().ok();
            }
        }))
    };

    let handles: Vec<_> = (0..concurrency)
        .map(|_| {
            let work = Arc::clone(&work);
            thread::spawn(move || drive(work))
        })
        .collect();

    let mut summary = Summary::default();
    for handle in handles {
        let joined = handle
            .join()
            .map_err(|_| anyhow::anyhow!("a connection thread panicked"));
        summary.merge(joined?);
    }
    if let Some(reporter) = reporter {
        work.stop.store(true, Ordering::Relaxed);
        reporter.join().ok();
        print!("\r{:<80}\r", "");
        std::io::stdout().flush().ok();
    }

    let secs = work.start.elapsed().as_secs_f64();
    summary.latency.sort_unstable_by(|a, b| a.total_cmp(b));
    let sorted = &summary.latency;
    let percentile = |fraction: f64| -> f64 {
        sorted.get(((sorted.len() - 1).max(1) as f64 * fraction) as usize).copied().unwrap_or(0.0)
    };
    let failed = total_requests - summary.ok;

    println!("Completed stress test");
    println!("  successful HTTP requests: {}", summary.ok);
    println!("  failed HTTP requests:     {failed}");
    println!("  total log records:        {total_records}");
    println!("  total duration:           {secs:.3}s");
    println!("  HTTP throughput:          {:.0} req/s", total_requests as f64 / secs);
    println!("  record throughput:        {:.0} records/s", total_records as f64 / secs);
    println!("  client concurrency:       {concurrency}");
    println!("  latency p50:              {:.2} ms", percentile(0.50));
    println!("  latency p95:              {:.2} ms", percentile(0.95));
    println!("  latency p99:              {:.2} ms", percentile(0.99));
    println!("  latency max:              {:.2} ms", percentile(1.00));

    if !summary.errors.is_empty() {
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for error in &summary.errors {
            *counts.entry(error.as_str()).or_insert(0usize) += 1;
        }
        println!("  failures:");
        for (error, count) in counts {
            println!("    {error}: {count}");
        }
    }

    if failed > 0 {
        anyhow::bail!("{failed} of {total_requests} requests failed");
    }
    Ok(())
}

fn main() -> Result<()> {
    run(Args::parse())
}
