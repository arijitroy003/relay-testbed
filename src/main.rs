//! `relay` — an asynchronous message-relay pipeline that measures its own
//! throughput and latency over a deterministic synthetic workload.
//!
//! Run it with `cargo run --release`. It builds a fixed corpus of structured
//! log lines, pushes them through a producer → transform → sink pipeline, and
//! prints a one-line machine-readable summary plus a short human report.

mod gen;
mod parse;
mod relay;
mod stats;

use anyhow::Result;
use clap::Parser;

use crate::relay::Config;

/// Command-line options.
#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    /// Total number of messages to push through the pipeline.
    #[arg(short, long, default_value_t = 1_000_000)]
    messages: u64,

    /// Number of concurrent producer tasks.
    #[arg(short, long, default_value_t = 2)]
    producers: u32,

    /// Number of concurrent transform workers.
    #[arg(short, long, default_value_t = 4)]
    workers: u32,

    /// Seed for the deterministic workload generator.
    #[arg(short, long, default_value_t = 0xC0FF_EE00)]
    seed: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    let args = Args::parse();
    let config = Config {
        messages: args.messages,
        producers: args.producers.max(1),
        workers: args.workers.max(1),
        seed: args.seed,
    };

    let summary = relay::run(config).await?;

    // Machine-readable line first (stable, easy to grep/parse), then a report.
    println!(
        "RESULT msgs={} producers={} workers={} elapsed_ms={:.1} throughput={:.1} p50_us={} p99_us={}",
        summary.messages,
        summary.producers,
        summary.workers,
        summary.elapsed_ms,
        summary.throughput,
        summary.p50_us,
        summary.p99_us,
    );
    println!();
    println!("relay pipeline summary");
    println!("  messages            {}", summary.messages);
    println!("  producers           {}", summary.producers);
    println!("  workers             {}", summary.workers);
    println!("  distinct services   {}", summary.distinct_services);
    println!("  elapsed             {:.1} ms", summary.elapsed_ms);
    println!("  throughput          {:.0} msgs/sec", summary.throughput);
    println!("  latency p50         {} us", summary.p50_us);
    println!("  latency p99         {} us", summary.p99_us);

    Ok(())
}
