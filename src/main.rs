//! minimal veilid-core packet-size / ordering loss probe.
//!
//! two processes, one node each:
//!   veilid-mtu-sweep server DIR
//!   veilid-mtu-sweep client DIR [options]
//!
//! the server allocates a PreferOrdered and a PreferUnordered private route,
//! writes the importable blobs to DIR, and answers every app_call with a reply
//! of the size requested in the first 4 payload bytes.
//! the client sweeps route x safety sequencing x direction x payload size,
//! sends app_calls, and reports loss and latency per cell.
//!
//! requires veilid-core 0.6.0. no skirt code.

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::task::JoinSet;
use veilid_core::{
    api_startup, PrivateSpec, RouteId, Sequencing, Target, UpdateCallback, VeilidAPI,
    VeilidAPIError, VeilidConfig, VeilidConfigBlockStore, VeilidConfigProtectedStore,
    VeilidConfigTableStore, VeilidUpdate,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// veilid's app_call message/reply limit is 32768 bytes.
const MAX_PAYLOAD: usize = 32_000;
const SMALL_REPLY: usize = 64;
const DEFAULT_SIZES: &[usize] = &[64, 512, 1200, 1472, 1920, 4096, 16000, 30000];
/// server route allocation attempts before giving up (unordered pre-tests fail often).
const ALLOC_ATTEMPTS: usize = 10;
const ALLOC_RETRY_DELAY: Duration = Duration::from_millis(500);

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some((mode, rest)) = args.split_first() else {
        eprintln!("usage: veilid-mtu-sweep server|client DIR [options]");
        std::process::exit(2);
    };
    match mode.as_str() {
        "server" => {
            let dir = PathBuf::from(rest.first().map_or("mtu-sweep", String::as_str));
            run_server(dir).await
        }
        "client" => run_client(rest.to_vec()).await,
        _ => {
            eprintln!("unknown mode: {mode}");
            std::process::exit(2);
        }
    }
}

// ---------------------------------------------------------------------------
// node setup

async fn start_node(
    namespace: &str,
    dir: &Path,
) -> Result<(VeilidAPI, mpsc::UnboundedReceiver<VeilidUpdate>)> {
    let (tx, rx) = mpsc::unbounded_channel();
    let callback: UpdateCallback = Arc::new(move |update| {
        let _ = tx.send(update);
    });

    let base = dir.join(format!("node-{namespace}"));
    for sub in ["protected", "block", "table"] {
        fs::create_dir_all(base.join(sub))?;
    }
    let config = VeilidConfig {
        program_name: "veilid-mtu-sweep".into(),
        namespace: namespace.into(),
        protected_store: VeilidConfigProtectedStore {
            allow_insecure_fallback: true,
            directory: base.join("protected").to_string_lossy().to_string(),
            ..Default::default()
        },
        block_store: VeilidConfigBlockStore {
            directory: base.join("block").to_string_lossy().to_string(),
            ..Default::default()
        },
        table_store: VeilidConfigTableStore {
            directory: base.join("table").to_string_lossy().to_string(),
            ..Default::default()
        },
        ..Default::default()
    };

    let api = api_startup(callback, config).await?;
    api.attach().await?;
    eprintln!("[{namespace}] attaching, waiting for public internet ready...");
    loop {
        if api.get_state().await?.attachment.public_internet_ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    eprintln!("[{namespace}] ready");
    Ok((api, rx))
}

// ---------------------------------------------------------------------------
// server

async fn run_server(dir: PathBuf) -> Result<()> {
    fs::create_dir_all(&dir)?;
    let (api, mut rx) = start_node("server", &dir).await?;
    let alloc_retry = env_flag("SWEEP_ALLOC_RETRY", true);

    for (label, seq) in [
        ("ordered", Sequencing::PreferOrdered),
        ("unordered", Sequencing::PreferUnordered),
    ] {
        let spec = PrivateSpec {
            sequencing: seq,
            ..Default::default()
        };
        let attempts = if alloc_retry { ALLOC_ATTEMPTS } else { 1 };
        let blob = allocate_with_retry(&api, &spec, label, attempts).await?;
        let path = dir.join(format!("route-{label}.blob"));
        // write atomically so a waiting client never reads a partial blob
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, &blob.blob)?;
        fs::rename(&tmp, &path)?;
        println!("[{label}] route={} blob={}", blob.route_id, path.display());
    }

    // answer app_calls with a reply of the requested size and incompressible
    // bytes (veilid may compress envelopes; zeroes would not exercise sizes)
    let reply_api = api.clone();
    tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            if let VeilidUpdate::AppCall(call) = update {
                let reply_len = reply_len_from_request(call.message());
                if reply_len > MAX_PAYLOAD {
                    eprintln!("dropping oversized reply request: {reply_len}");
                    continue;
                }
                let reply_api = reply_api.clone();
                tokio::spawn(async move {
                    let mut reply = vec![0u8; reply_len];
                    fill_random(&mut reply, (reply_len as u64) ^ 0x5eed);
                    if let Err(e) = reply_api.app_call_reply(call.id(), reply).await {
                        eprintln!("reply failed: {e}");
                    }
                });
            }
        }
    });

    println!("server ready in {}", dir.display());
    println!(
        "run `veilid-mtu-sweep client {}` in another terminal",
        dir.display()
    );
    std::future::pending::<()>().await;
    Ok(())
}

fn reply_len_from_request(message: &[u8]) -> usize {
    if message.len() < 4 {
        return SMALL_REPLY;
    }
    u32::from_be_bytes([message[0], message[1], message[2], message[3]]) as usize
}

async fn allocate_with_retry(
    api: &VeilidAPI,
    spec: &PrivateSpec,
    label: &str,
    attempts: usize,
) -> Result<veilid_core::RouteBlob> {
    for attempt in 1..=attempts {
        match api.new_custom_private_route(spec.clone()).await {
            Ok(blob) => return Ok(blob),
            Err(e) if attempt < attempts => {
                eprintln!("[{label}] alloc attempt {attempt} failed: {e}, retrying");
                tokio::time::sleep(ALLOC_RETRY_DELAY).await;
            }
            Err(e) => return Err(e.into()),
        }
    }
    unreachable!()
}

fn env_flag(name: &str, default: bool) -> bool {
    match std::env::var(name) {
        Ok(v) => !matches!(v.as_str(), "0" | "false" | "no" | "off"),
        Err(_) => default,
    }
}

// ---------------------------------------------------------------------------
// client

#[derive(Clone)]
struct Job {
    route: &'static str,
    route_id: RouteId,
    /// the imported route's blob, for re-import when veilid drops the route
    blob: Arc<Vec<u8>>,
    safety: &'static str,
    sequencing: Sequencing,
    direction: &'static str,
    size: usize,
    request_size: usize,
    reply_size: usize,
}

enum Outcome {
    Ok(f64),
    Timeout,
    Error(String),
}

#[derive(Default)]
struct Stats {
    ok: usize,
    timeout: usize,
    error: usize,
    rtts: Vec<f64>,
}

impl Stats {
    fn total(&self) -> usize {
        self.ok + self.timeout + self.error
    }

    fn loss_pct(&self) -> f64 {
        let total = self.total();
        if total == 0 {
            0.0
        } else {
            100.0 * (self.timeout + self.error) as f64 / total as f64
        }
    }
}

async fn run_client(args: Vec<String>) -> Result<()> {
    let mut dir = PathBuf::from("mtu-sweep");
    let mut dir_set = false;
    let mut sizes: Vec<usize> = DEFAULT_SIZES.to_vec();
    let mut seqs: Vec<(&'static str, Sequencing)> = vec![
        ("pro", Sequencing::PreferOrdered),
        ("pru", Sequencing::PreferUnordered),
        ("eno", Sequencing::EnsureOrdered),
    ];
    let mut attempts = 5usize;
    let mut concurrency = 8usize;
    let mut timeout = Duration::from_secs(10);

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--sizes" => {
                i += 1;
                let Some(v) = args.get(i) else {
                    return Err("--sizes needs a comma separated list".into());
                };
                sizes = v
                    .split(',')
                    .map(|s| s.parse::<usize>())
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                sizes.sort_unstable();
                sizes.dedup();
            }
            "--safety-seqs" => {
                i += 1;
                let Some(v) = args.get(i) else {
                    return Err("--safety-seqs needs a comma separated list".into());
                };
                seqs = v
                    .split(',')
                    .map(|s| parse_seq(s).ok_or_else(|| format!("bad sequencing: {s}")))
                    .collect::<std::result::Result<Vec<_>, String>>()?;
            }
            "--attempts" => {
                i += 1;
                attempts = args.get(i).ok_or("--attempts needs a number")?.parse()?;
            }
            "--concurrency" => {
                i += 1;
                concurrency = args.get(i).ok_or("--concurrency needs a number")?.parse()?;
            }
            "--timeout-secs" => {
                i += 1;
                let secs: u64 = args
                    .get(i)
                    .ok_or("--timeout-secs needs a number")?
                    .parse()?;
                timeout = Duration::from_secs(secs);
            }
            positional if !positional.starts_with('-') && !dir_set => {
                dir = PathBuf::from(positional);
                dir_set = true;
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
        i += 1;
    }
    if let Some(bad) = sizes.iter().find(|&&s| s > MAX_PAYLOAD) {
        return Err(format!("size {bad} exceeds veilid app_call limit ({MAX_PAYLOAD})").into());
    }
    if concurrency == 0 || attempts == 0 {
        return Err("attempts and concurrency must be > 0".into());
    }

    run_sweep(dir, sizes, seqs, attempts, concurrency, timeout).await
}

fn parse_seq(s: &str) -> Option<(&'static str, Sequencing)> {
    match s {
        "pro" | "prefer-ordered" => Some(("pro", Sequencing::PreferOrdered)),
        "pru" | "prefer-unordered" => Some(("pru", Sequencing::PreferUnordered)),
        "eno" | "ensure-ordered" => Some(("eno", Sequencing::EnsureOrdered)),
        _ => None,
    }
}

async fn run_sweep(
    dir: PathBuf,
    sizes: Vec<usize>,
    seqs: Vec<(&'static str, Sequencing)>,
    attempts: usize,
    concurrency: usize,
    timeout: Duration,
) -> Result<()> {
    let (api, _rx) = start_node("client", &dir).await?;
    let reimport = env_flag("SWEEP_REIMPORT", true);

    let mut routes: Vec<(&'static str, RouteId, Arc<Vec<u8>>)> = Vec::new();
    for label in ["ordered", "unordered"] {
        let path = dir.join(format!("route-{label}.blob"));
        let bytes = wait_for_file(&path, Duration::from_secs(180)).await?;
        let bytes = Arc::new(bytes);
        let route_id = api.import_remote_private_route(bytes.to_vec())?;
        routes.push((label, route_id, bytes));
    }

    let mut jobs = Vec::new();
    for (route, route_id, blob) in &routes {
        for (safety, sequencing) in &seqs {
            for &size in &sizes {
                for (direction, request_size, reply_size) in
                    [("req", size, SMALL_REPLY), ("rep", SMALL_REPLY, size)]
                {
                    for _ in 0..attempts {
                        jobs.push(Job {
                            route,
                            route_id: route_id.clone(),
                            blob: Arc::clone(blob),
                            safety,
                            sequencing: *sequencing,
                            direction,
                            size,
                            request_size,
                            reply_size,
                        });
                    }
                }
            }
        }
    }
    shuffle(&mut jobs, 0x9e3779b97f4a7c15);

    let total = jobs.len();
    println!(
        "sweeping {} calls: {} routes x {} safety seqs x {} sizes x 2 directions x {} attempts, concurrency {concurrency}, reimport={reimport}",
        total,
        routes.len(),
        seqs.len(),
        sizes.len(),
        attempts
    );

    let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let reimports = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut set = JoinSet::new();
    for job in jobs {
        let api = api.clone();
        let sem = sem.clone();
        let reimports = Arc::clone(&reimports);
        set.spawn(async move {
            let permit = sem.acquire().await.expect("semaphore closed");
            let outcome = run_job(&api, &job, timeout, reimport, &reimports).await;
            drop(permit);
            (job, outcome)
        });
    }

    let mut cells: BTreeMap<(&'static str, &'static str, &'static str, usize), Stats> =
        BTreeMap::new();
    let mut errors: BTreeMap<String, usize> = BTreeMap::new();
    let mut done = 0usize;
    while let Some(joined) = set.join_next().await {
        let (job, outcome) = joined?;
        done += 1;
        if done % 50 == 0 || done == total {
            println!("progress {done}/{total}");
        }
        let stats = cells
            .entry((job.route, job.safety, job.direction, job.size))
            .or_default();
        match outcome {
            Outcome::Ok(ms) => {
                stats.ok += 1;
                stats.rtts.push(ms);
            }
            Outcome::Timeout => stats.timeout += 1,
            Outcome::Error(e) => {
                stats.error += 1;
                *errors.entry(e).or_insert(0) += 1;
            }
        }
    }

    print_table(&cells);
    let csv_path = dir.join("results.csv");
    write_csv(&cells, &csv_path)?;
    println!();
    println!("csv written to {}", csv_path.display());

    println!();
    println!("aggregate loss by route/safety/direction (size <= 1200 vs > 1200):");
    println!(
        "{:<8} {:<5} {:<4} {:<6} {:>9} {:>7} {:>8} {:>6} {:>8}",
        "route", "saf", "dir", "size", "ok/tot", "loss%", "timeout", "error", "p50_ms"
    );
    let mut aggs: BTreeMap<(&'static str, &'static str, &'static str, &'static str), Stats> =
        BTreeMap::new();
    for (&(route, safety, direction, size), stats) in &cells {
        let bucket = if size <= 1200 { "small" } else { "large" };
        let agg = aggs.entry((route, safety, direction, bucket)).or_default();
        agg.ok += stats.ok;
        agg.timeout += stats.timeout;
        agg.error += stats.error;
        agg.rtts.extend_from_slice(&stats.rtts);
    }
    for ((route, safety, direction, bucket), stats) in &aggs {
        print_row(route, safety, direction, bucket, stats);
    }

    if !errors.is_empty() {
        println!();
        println!("non-timeout errors:");
        for (e, count) in &errors {
            println!("  {count}x {e}");
        }
    }
    let reimports = reimports.load(std::sync::atomic::Ordering::Relaxed);
    if reimports > 0 {
        println!();
        println!("re-imported a dropped remote route {reimports}x");
    }

    println!();
    println!(
        "note: payload bytes only; veilid envelope/route framing adds ~100-800 bytes on the wire"
    );
    println!("rtts counted for successful calls only; timeouts are app_call rpc timeouts");

    api.shutdown().await;
    Ok(())
}

async fn run_job(
    api: &VeilidAPI,
    job: &Job,
    timeout: Duration,
    reimport: bool,
    reimports: &std::sync::atomic::AtomicUsize,
) -> Outcome {
    let ctx = match api.routing_context() {
        Ok(ctx) => ctx.with_sequencing(job.sequencing),
        Err(e) => return Outcome::Error(format!("routing_context: {e}")),
    };
    let mut route_id = job.route_id.clone();
    let mut reimported = false;
    loop {
        let start = Instant::now();
        let result = tokio::time::timeout(
            timeout,
            ctx.app_call(Target::RouteId(route_id.clone()), make_request(job)),
        )
        .await;
        let outcome = match result {
            Err(_) | Ok(Err(VeilidAPIError::Timeout)) => Outcome::Timeout,
            Ok(Ok(reply)) if reply.len() == job.reply_size => {
                Outcome::Ok(start.elapsed().as_secs_f64() * 1000.0)
            }
            Ok(Ok(reply)) => Outcome::Error(format!(
                "bad reply length {} != {}",
                reply.len(),
                job.reply_size
            )),
            // veilid releases an imported remote route after a single failed
            // ping. re-importing the blob locally puts it back; retry once.
            Ok(Err(VeilidAPIError::NoConnection { .. })) if reimport && !reimported => {
                reimported = true;
                match api.import_remote_private_route(job.blob.to_vec()) {
                    Ok(id) => {
                        reimports.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        route_id = id;
                        continue;
                    }
                    Err(e) => Outcome::Error(format!("reimport failed: {e}")),
                }
            }
            Ok(Err(e)) => Outcome::Error(e.to_string()),
        };
        return outcome;
    }
}

fn make_request(job: &Job) -> Vec<u8> {
    let mut request = vec![0u8; job.request_size.max(4)];
    request[..4].copy_from_slice(&(job.reply_size as u32).to_be_bytes());
    if request.len() > 4 {
        fill_random(
            &mut request[4..],
            (job.size as u64) ^ (job.reply_size as u64) ^ 0x1234,
        );
    }
    request
}

fn print_table(cells: &BTreeMap<(&'static str, &'static str, &'static str, usize), Stats>) {
    println!();
    println!(
        "{:<8} {:<5} {:<4} {:>6} {:>9} {:>7} {:>8} {:>6} {:>8}",
        "route", "saf", "dir", "size", "ok/tot", "loss%", "timeout", "error", "p50_ms"
    );
    for (&(route, safety, direction, size), stats) in cells {
        print_row(route, safety, direction, &size.to_string(), stats);
    }
}

fn write_csv(
    cells: &BTreeMap<(&'static str, &'static str, &'static str, usize), Stats>,
    path: &Path,
) -> Result<()> {
    let mut csv =
        String::from("route,safety,direction,size,total,ok,timeout,error,loss_pct,p50_ms\n");
    for (&(route, safety, direction, size), stats) in cells {
        csv.push_str(&format!(
            "{route},{safety},{direction},{size},{},{},{},{},{:.1},{:.1}\n",
            stats.total(),
            stats.ok,
            stats.timeout,
            stats.error,
            stats.loss_pct(),
            p50(&stats.rtts)
        ));
    }
    fs::write(path, csv)?;
    Ok(())
}

fn print_row(route: &str, safety: &str, direction: &str, label: &str, stats: &Stats) {
    let p50 = if stats.rtts.is_empty() {
        "-".to_string()
    } else {
        format!("{:.1}", p50(&stats.rtts))
    };
    println!(
        "{route:<8} {safety:<5} {direction:<4} {label:>6} {:>4}/{:<4} {:>6.1}% {:>8} {:>6} {:>8}",
        stats.ok,
        stats.total(),
        stats.loss_pct(),
        stats.timeout,
        stats.error,
        p50
    );
}

fn p50(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    sorted[sorted.len() / 2]
}

// ---------------------------------------------------------------------------
// helpers

async fn wait_for_file(path: &Path, timeout: Duration) -> Result<Vec<u8>> {
    let start = Instant::now();
    loop {
        if let Ok(bytes) = fs::read(path) {
            return Ok(bytes);
        }
        if start.elapsed() > timeout {
            return Err(format!("timed out waiting for {}", path.display()).into());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// deterministic incompressible-ish bytes so envelope compression cannot shrink payloads
fn fill_random(buf: &mut [u8], seed: u64) {
    let mut x = seed | 1;
    for chunk in buf.chunks_mut(8) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let bytes = x.to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&bytes[..n]);
    }
}

fn shuffle<T>(items: &mut [T], seed: u64) {
    let mut x = seed | 1;
    for i in (1..items.len()).rev() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let j = (x as usize) % (i + 1);
        items.swap(i, j);
    }
}
