use std::error::Error;
use std::io;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Args, Parser, Subcommand};
use hdrhistogram::Histogram;
use serde::Serialize;
use serde_json::json;
use sqliteq::{EnqueueOptions, Job, JobStatus, Queue, QueueStats, Sqliteq, SqliteqOptions};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::task::JoinSet;
use tracing::info;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const DEFAULT_DATABASE_PATH: &str = "sqliteq.db";
const DEFAULT_BENCH_JOBS: usize = 1_000;
const DEFAULT_IDLE_SECONDS: u64 = 60;
const DURATION_DAY_SECONDS: u64 = 86_400;
const DURATION_HOUR_SECONDS: u64 = 3_600;
const DURATION_MINUTE_SECONDS: u64 = 60;
const FALLBACK_BENCH_MILLIS: u64 = 50;
const STATUS_COMPLETED: &str = "completed";
const STATUS_DEAD: &str = "dead";
const STATUS_FAILED: &str = "failed";
const STATUS_PENDING: &str = "pending";
const STATUS_CLAIMED: &str = "claimed";

type CliResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Parser)]
#[command(name = "sqliteq")]
#[command(about = "Zero-polling job queues inside SQLite")]
struct Cli {
    #[arg(long, default_value = DEFAULT_DATABASE_PATH, global = true)]
    db: PathBuf,

    #[arg(long, global = true)]
    json: bool,

    #[arg(long, global = true)]
    verbose: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Enqueue(EnqueueArgs),
    Worker(WorkerArgs),
    Stats,
    Purge(PurgeArgs),
    Bench(BenchArgs),
    Init,
    Version,
}

#[derive(Args)]
struct EnqueueArgs {
    #[arg(long)]
    queue: String,

    #[arg(long, default_value_t = 0)]
    priority: i32,

    #[arg(long = "retries", default_value_t = 3)]
    max_retries: i32,

    #[arg(long = "timeout", default_value_t = 300)]
    timeout_s: i32,

    #[arg(long)]
    run_at: Option<String>,

    #[arg(long)]
    stdin: bool,

    payload: Option<String>,
}

#[derive(Args)]
struct WorkerArgs {
    #[arg(long)]
    queue: String,

    #[arg(long, default_value_t = 1)]
    concurrency: usize,

    #[arg(long)]
    id: Option<String>,

    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    command: Vec<String>,
}

#[derive(Args)]
struct PurgeArgs {
    #[arg(long)]
    status: Option<String>,

    #[arg(long)]
    older_than: String,
}

#[derive(Args)]
struct BenchArgs {
    #[arg(long, global = true)]
    markdown: bool,

    #[command(subcommand)]
    command: Option<BenchCommand>,
}

#[derive(Subcommand)]
enum BenchCommand {
    WakeLatency(WakeLatencyArgs),
    IdleCpu(IdleCpuArgs),
    Throughput(ThroughputArgs),
}

#[derive(Args)]
struct WakeLatencyArgs {
    #[arg(long, default_value_t = DEFAULT_BENCH_JOBS)]
    jobs: usize,
}

#[derive(Args)]
struct IdleCpuArgs {
    #[arg(long, default_value_t = DEFAULT_IDLE_SECONDS)]
    seconds: u64,
}

#[derive(Args)]
struct ThroughputArgs {
    #[arg(long, default_value_t = DEFAULT_BENCH_JOBS)]
    jobs: usize,
}

#[derive(Serialize)]
struct EnqueueOutput {
    id: i64,
}

#[derive(Serialize)]
struct PurgeOutput {
    deleted: usize,
}

#[derive(Serialize)]
struct WakeLatencyOutput {
    jobs: usize,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    fallback_wakes: u64,
}

#[derive(Serialize)]
struct IdleCpuOutput {
    seconds: u64,
    cpu_percent: Option<f64>,
    fallback_wakes: u64,
}

#[derive(Serialize)]
struct ThroughputOutput {
    jobs: usize,
    enqueue_jobs_per_second: f64,
    claim_jobs_per_second: f64,
}

#[tokio::main]
async fn main() -> CliResult<()> {
    let cli = Cli::parse();
    init_tracing(cli.verbose)?;

    match cli.command {
        Commands::Enqueue(args) => run_enqueue(cli.db, args, cli.json).await?,
        Commands::Worker(args) => run_worker(cli.db, args).await?,
        Commands::Stats => run_stats(cli.db, cli.json).await?,
        Commands::Purge(args) => run_purge(cli.db, args, cli.json).await?,
        Commands::Bench(args) => run_bench(cli.db, args, cli.json).await?,
        Commands::Init => run_init(cli.db).await?,
        Commands::Version => println!("{}", env!("CARGO_PKG_VERSION")),
    }

    Ok(())
}

fn init_tracing(verbose: bool) -> CliResult<()> {
    let default_filter = if verbose { "debug" } else { "warn" };
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .try_init()?;
    Ok(())
}

async fn run_enqueue(db_path: PathBuf, args: EnqueueArgs, output_json: bool) -> CliResult<()> {
    let sqliteq = Sqliteq::open(db_path).await?;
    let queue = sqliteq.queue(args.queue);
    let options = EnqueueOptions {
        priority: args.priority,
        max_retries: args.max_retries,
        timeout_s: args.timeout_s,
        run_at: args.run_at,
    };

    if args.stdin {
        let stdin = io::stdin();
        let mut ids = Vec::new();

        for line_result in stdin.lines() {
            let line = line_result?;

            if line.trim().is_empty() {
                continue;
            }

            let payload = serde_json::from_str(&line)?;
            let job_id = queue.enqueue_with(payload, options.clone()).await?;
            ids.push(job_id);
        }

        if output_json {
            println!("{}", serde_json::to_string(&ids)?);
        } else {
            println!("enqueued {} jobs", ids.len());
        }

        return Ok(());
    }

    let payload_text = args.payload.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "payload is required unless --stdin is used",
        )
    })?;
    let payload = serde_json::from_str(&payload_text)?;
    let job_id = queue.enqueue_with(payload, options).await?;

    if output_json {
        println!("{}", serde_json::to_string(&EnqueueOutput { id: job_id })?);
    } else {
        println!("enqueued job {}", job_id);
    }

    Ok(())
}

async fn run_worker(db_path: PathBuf, args: WorkerArgs) -> CliResult<()> {
    let sqliteq = Sqliteq::open(db_path).await?;
    let queue = sqliteq.queue(args.queue);
    let command = Arc::new(args.command);
    let worker_root = args
        .id
        .unwrap_or_else(|| format!("worker-{}", Uuid::new_v4().simple()));
    let mut join_set = JoinSet::new();

    for worker_index in 0..args.concurrency {
        let worker_id = format!("{}-{}", worker_root, worker_index + 1);
        let queue = queue.clone();
        let command = command.clone();

        join_set.spawn(async move { run_worker_loop(queue, worker_id, command).await });
    }

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("worker shutdown requested");
            join_set.abort_all();
        }
        result = join_set.join_next() => {
            if let Some(join_result) = result {
                join_result??;
            }
        }
    }

    Ok(())
}

async fn run_worker_loop(
    queue: Queue,
    worker_id: String,
    command: Arc<Vec<String>>,
) -> CliResult<()> {
    loop {
        let job = queue.claim(worker_id.clone()).await?;
        process_job(&job, &command).await?;
    }
}

async fn process_job(job: &Job, command: &[String]) -> CliResult<()> {
    let program = command
        .first()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "worker command is required"))?;
    let mut child = Command::new(program)
        .args(&command[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::inherit())
        .stderr(Stdio::piped())
        .spawn()?;

    let payload_text = serde_json::to_string(&job.payload)?;
    let mut stdin = child.stdin.take().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::BrokenPipe,
            "worker command stdin is unavailable",
        )
    })?;

    stdin.write_all(payload_text.as_bytes()).await?;
    stdin.shutdown().await?;
    drop(stdin);

    let output = child.wait_with_output().await?;

    if output.status.success() {
        job.ack().await?;
    } else {
        let error = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        job.nack(error).await?;
    }

    Ok(())
}

async fn run_stats(db_path: PathBuf, output_json: bool) -> CliResult<()> {
    let sqliteq = Sqliteq::open(db_path).await?;
    let stats = sqliteq.stats().await?;

    if output_json {
        println!("{}", serde_json::to_string(&stats)?);
    } else {
        print_stats(&stats);
    }

    Ok(())
}

async fn run_purge(db_path: PathBuf, args: PurgeArgs, output_json: bool) -> CliResult<()> {
    let sqliteq = Sqliteq::open(db_path).await?;
    let status = args.status.as_deref().map(parse_status).transpose()?;
    let older_than = parse_duration(&args.older_than)?;
    let deleted = sqliteq.purge(status, older_than).await?;

    if output_json {
        println!("{}", serde_json::to_string(&PurgeOutput { deleted })?);
    } else {
        println!("deleted {} jobs", deleted);
    }

    Ok(())
}

async fn run_init(db_path: PathBuf) -> CliResult<()> {
    let sqliteq = Sqliteq::open(db_path).await?;
    sqliteq.init().await?;
    println!("sqliteq tables initialized");
    Ok(())
}

async fn run_bench(db_path: PathBuf, args: BenchArgs, output_json: bool) -> CliResult<()> {
    match args.command {
        Some(BenchCommand::WakeLatency(command)) => {
            let result = run_wake_latency_bench(db_path, command.jobs).await?;
            print_wake_latency_bench(&result, args.markdown, output_json)?;
        }
        Some(BenchCommand::IdleCpu(command)) => {
            let result = run_idle_cpu_bench(db_path, command.seconds).await?;
            print_idle_cpu_bench(&result, args.markdown, output_json)?;
        }
        Some(BenchCommand::Throughput(command)) => {
            let result = run_throughput_bench(db_path, command.jobs).await?;
            print_throughput_bench(&result, args.markdown, output_json)?;
        }
        None => {
            let wake_latency = run_wake_latency_bench(db_path.clone(), DEFAULT_BENCH_JOBS).await?;
            let idle_cpu = run_idle_cpu_bench(db_path.clone(), DEFAULT_IDLE_SECONDS).await?;
            let throughput = run_throughput_bench(db_path, DEFAULT_BENCH_JOBS).await?;

            if output_json {
                println!(
                    "{}",
                    serde_json::to_string(&json!({
                        "wake_latency": wake_latency,
                        "idle_cpu": idle_cpu,
                        "throughput": throughput
                    }))?
                );
            } else {
                print_wake_latency_bench(&wake_latency, args.markdown, false)?;
                print_idle_cpu_bench(&idle_cpu, args.markdown, false)?;
                print_throughput_bench(&throughput, args.markdown, false)?;
            }
        }
    }

    Ok(())
}

async fn run_wake_latency_bench(db_path: PathBuf, jobs: usize) -> CliResult<WakeLatencyOutput> {
    let sqliteq = open_bench_sqliteq(db_path).await?;
    let queue = sqliteq.queue("sqliteq_bench_wake");
    let start = Instant::now();
    let worker_queue = queue.clone();
    let worker = tokio::spawn(async move {
        let mut histogram = Histogram::<u64>::new(3)?;

        for _ in 0..jobs {
            let job = worker_queue.claim("bench-worker").await?;
            let enqueued_at_ns = job.payload["enqueued_at_ns"].as_u64().unwrap_or_default();
            let claimed_at_ns = duration_to_nanos(start.elapsed());
            let latency_ns = claimed_at_ns.saturating_sub(enqueued_at_ns);
            histogram.record(latency_ns)?;
            job.ack().await?;
        }

        CliResult::Ok(histogram)
    });

    tokio::time::sleep(Duration::from_millis(FALLBACK_BENCH_MILLIS)).await;

    for _ in 0..jobs {
        let enqueued_at_ns = duration_to_nanos(start.elapsed());
        queue
            .enqueue(json!({ "enqueued_at_ns": enqueued_at_ns }))
            .await?;
    }

    let histogram = worker.await??;

    Ok(WakeLatencyOutput {
        jobs,
        p50_ms: nanos_to_millis(histogram.value_at_quantile(0.50)),
        p95_ms: nanos_to_millis(histogram.value_at_quantile(0.95)),
        p99_ms: nanos_to_millis(histogram.value_at_quantile(0.99)),
        fallback_wakes: sqliteq.fallback_wakes(),
    })
}

async fn run_idle_cpu_bench(db_path: PathBuf, seconds: u64) -> CliResult<IdleCpuOutput> {
    let sqliteq = open_bench_sqliteq(db_path).await?;
    let cpu_start = get_process_cpu_time();
    let wall_start = Instant::now();
    tokio::time::sleep(Duration::from_secs(seconds)).await;
    let wall_elapsed = wall_start.elapsed();
    let cpu_end = get_process_cpu_time();
    let cpu_percent = calculate_cpu_percent(cpu_start, cpu_end, wall_elapsed);

    Ok(IdleCpuOutput {
        seconds,
        cpu_percent,
        fallback_wakes: sqliteq.fallback_wakes(),
    })
}

async fn run_throughput_bench(db_path: PathBuf, jobs: usize) -> CliResult<ThroughputOutput> {
    let sqliteq = open_bench_sqliteq(db_path).await?;
    let queue = sqliteq.queue("sqliteq_bench_throughput");
    let enqueue_start = Instant::now();

    for job_index in 0..jobs {
        queue.enqueue(json!({ "job_index": job_index })).await?;
    }

    let enqueue_elapsed = enqueue_start.elapsed();
    let claim_start = Instant::now();

    for _ in 0..jobs {
        let job = queue.claim("bench-worker").await?;
        job.ack().await?;
    }

    let claim_elapsed = claim_start.elapsed();

    Ok(ThroughputOutput {
        jobs,
        enqueue_jobs_per_second: rate_per_second(jobs, enqueue_elapsed),
        claim_jobs_per_second: rate_per_second(jobs, claim_elapsed),
    })
}

async fn open_bench_sqliteq(db_path: PathBuf) -> CliResult<Sqliteq> {
    let options = SqliteqOptions {
        fallback_poll_interval: Duration::from_millis(FALLBACK_BENCH_MILLIS),
        ..SqliteqOptions::default()
    };
    let sqliteq = Sqliteq::open_with_options(db_path, options).await?;
    Ok(sqliteq)
}

fn print_stats(stats: &[QueueStats]) {
    for queue_stats in stats {
        println!("Queue: {}", queue_stats.queue);
        println!("  pending:   {}", queue_stats.pending);
        println!("  claimed:   {}", queue_stats.claimed);
        println!("  completed: {}", queue_stats.completed);
        println!("  failed:    {}", queue_stats.failed);
        println!("  dead:      {}", queue_stats.dead);
    }
}

fn print_wake_latency_bench(
    result: &WakeLatencyOutput,
    markdown: bool,
    output_json: bool,
) -> CliResult<()> {
    if output_json {
        println!("{}", serde_json::to_string(result)?);
    } else if markdown {
        println!("### Wake latency");
        println!();
        println!("- jobs: {}", result.jobs);
        println!("- p50: {:.3} ms", result.p50_ms);
        println!("- p95: {:.3} ms", result.p95_ms);
        println!("- p99: {:.3} ms", result.p99_ms);
        println!("- fallback wakes: {}", result.fallback_wakes);
    } else {
        println!(
            "wake latency: p50 {:.3}ms, p95 {:.3}ms, p99 {:.3}ms",
            result.p50_ms, result.p95_ms, result.p99_ms
        );
    }

    Ok(())
}

fn print_idle_cpu_bench(
    result: &IdleCpuOutput,
    markdown: bool,
    output_json: bool,
) -> CliResult<()> {
    if output_json {
        println!("{}", serde_json::to_string(result)?);
    } else if markdown {
        println!("### Idle CPU");
        println!();
        println!("- seconds: {}", result.seconds);
        print_cpu_percent(result.cpu_percent);
        println!("- fallback wakes: {}", result.fallback_wakes);
    } else {
        print!("idle CPU: ");
        print_cpu_percent_inline(result.cpu_percent);
        println!(", fallback wakes {}", result.fallback_wakes);
    }

    Ok(())
}

fn print_throughput_bench(
    result: &ThroughputOutput,
    markdown: bool,
    output_json: bool,
) -> CliResult<()> {
    if output_json {
        println!("{}", serde_json::to_string(result)?);
    } else if markdown {
        println!("### Throughput");
        println!();
        println!("- jobs: {}", result.jobs);
        println!("- enqueue: {:.0} jobs/sec", result.enqueue_jobs_per_second);
        println!("- claim: {:.0} jobs/sec", result.claim_jobs_per_second);
    } else {
        println!(
            "throughput: enqueue {:.0} jobs/sec, claim {:.0} jobs/sec",
            result.enqueue_jobs_per_second, result.claim_jobs_per_second
        );
    }

    Ok(())
}

fn print_cpu_percent(cpu_percent: Option<f64>) {
    if let Some(cpu_percent) = cpu_percent {
        println!("- cpu: {:.4}%", cpu_percent);
    } else {
        println!("- cpu: unavailable on this platform");
    }
}

fn print_cpu_percent_inline(cpu_percent: Option<f64>) {
    if let Some(cpu_percent) = cpu_percent {
        print!("{:.4}%", cpu_percent);
    } else {
        print!("unavailable");
    }
}

fn parse_status(status: &str) -> CliResult<JobStatus> {
    let status = match status {
        STATUS_PENDING => JobStatus::Pending,
        STATUS_CLAIMED => JobStatus::Claimed,
        STATUS_COMPLETED => JobStatus::Completed,
        STATUS_FAILED => JobStatus::Failed,
        STATUS_DEAD => JobStatus::Dead,
        _ => {
            return Err(Box::new(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid status '{}'", status),
            )));
        }
    };

    Ok(status)
}

fn parse_duration(value: &str) -> CliResult<Duration> {
    if value.is_empty() {
        return Err(Box::new(io::Error::new(
            io::ErrorKind::InvalidInput,
            "duration cannot be empty",
        )));
    }

    let suffix = value.chars().last().unwrap_or_default();
    let (number_text, multiplier) = match suffix {
        'd' => (&value[..value.len() - 1], DURATION_DAY_SECONDS),
        'h' => (&value[..value.len() - 1], DURATION_HOUR_SECONDS),
        'm' => (&value[..value.len() - 1], DURATION_MINUTE_SECONDS),
        's' => (&value[..value.len() - 1], 1),
        _ => (value, 1),
    };
    let number = number_text.parse::<u64>()?;
    let seconds = number
        .checked_mul(multiplier)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "duration is too large"))?;

    Ok(Duration::from_secs(seconds))
}

fn duration_to_nanos(duration: Duration) -> u64 {
    let nanos = duration.as_nanos();
    let max_nanos = u128::from(u64::MAX);

    if nanos > max_nanos {
        u64::MAX
    } else {
        nanos as u64
    }
}

fn nanos_to_millis(nanos: u64) -> f64 {
    nanos as f64 / 1_000_000.0
}

fn rate_per_second(count: usize, elapsed: Duration) -> f64 {
    let seconds = elapsed.as_secs_f64();

    if seconds == 0.0 {
        return 0.0;
    }

    count as f64 / seconds
}

fn calculate_cpu_percent(
    cpu_start: Option<Duration>,
    cpu_end: Option<Duration>,
    wall_elapsed: Duration,
) -> Option<f64> {
    let cpu_start = cpu_start?;
    let cpu_end = cpu_end?;
    let cpu_elapsed = cpu_end.checked_sub(cpu_start)?;
    let wall_seconds = wall_elapsed.as_secs_f64();

    if wall_seconds == 0.0 {
        return None;
    }

    Some(cpu_elapsed.as_secs_f64() / wall_seconds * 100.0)
}

#[cfg(unix)]
fn get_process_cpu_time() -> Option<Duration> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    let result = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };

    if result != 0 {
        return None;
    }

    let usage = unsafe { usage.assume_init() };
    let user_time = timeval_to_duration(usage.ru_utime)?;
    let system_time = timeval_to_duration(usage.ru_stime)?;
    user_time.checked_add(system_time)
}

#[cfg(unix)]
fn timeval_to_duration(timeval: libc::timeval) -> Option<Duration> {
    if timeval.tv_sec < 0 || timeval.tv_usec < 0 {
        return None;
    }

    let seconds = timeval.tv_sec as u64;
    let micros = timeval.tv_usec as u32;
    Some(Duration::new(seconds, micros.saturating_mul(1_000)))
}

#[cfg(not(unix))]
fn get_process_cpu_time() -> Option<Duration> {
    None
}
