//! The relay pipeline itself: producers, a pool of transform workers, and a
//! single aggregating sink, connected by tokio mpsc channels.
//!
//! ```text
//!   producers[P] ──▶ worker channels[W] ──▶ workers[W] ──▶ sink channel ──▶ sink
//! ```
//!
//! Producers shard messages across the worker channels round-robin. Each worker
//! parses and transforms its messages, folds them into the shared stats
//! registry, and forwards the result to the sink, which records per-message
//! pipeline latency.

use std::sync::Arc;
use std::time::Instant;

use anyhow::{anyhow, Result};
use tokio::sync::{mpsc, oneshot, Mutex};

use crate::gen::{self, Rng};
use crate::parse::{self, Level};
use crate::stats::{LatencyHistogram, StatsRegistry};

/// Depth of each bounded channel. Deep enough to smooth out short bursts
/// without letting a slow consumer buffer unbounded work.
const CHANNEL_DEPTH: usize = 1024;

/// A message as it enters the pipeline, stamped with the time it was created so
/// the sink can measure end-to-end pipeline latency.
pub struct RawMessage {
    pub seq: u64,
    pub producer: u32,
    pub created: Instant,
    pub payload: String,
}

/// A raw message plus the acknowledgement handle its producer is waiting on.
struct Envelope {
    msg: RawMessage,
    ack: oneshot::Sender<()>,
}

/// The output of the transform stage: a normalized, tagged view of a log line.
pub struct ParsedRecord {
    pub producer: u32,
    pub seq: u64,
    pub service: String,
    pub service_id: u16,
    pub level: Level,
    pub latency_us: u64,
    pub summary: String,
    pub tags: Vec<String>,
}

/// Knobs for a single pipeline run.
#[derive(Clone, Copy)]
pub struct Config {
    pub messages: u64,
    pub producers: u32,
    pub workers: u32,
    pub seed: u64,
}

/// The numbers we print at the end of a run.
pub struct RunSummary {
    pub messages: u64,
    pub producers: u32,
    pub workers: u32,
    pub elapsed_ms: f64,
    pub throughput: f64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub distinct_services: usize,
}

/// Send a message and wait for the worker to confirm it was handled before
/// returning. Keeping producers and workers in step this way gives every
/// message a clean, well-defined completion point.
async fn send_and_confirm(tx: &mpsc::Sender<Envelope>, msg: RawMessage) -> Result<()> {
    let (ack, ack_rx) = oneshot::channel();
    tx.send(Envelope { msg, ack })
        .await
        .map_err(|_| anyhow!("worker channel closed"))?;
    ack_rx.await.map_err(|_| anyhow!("worker dropped ack"))?;
    Ok(())
}

/// One producer task: generate its slice of the workload and hand each message
/// to a worker, sharding round-robin across the worker channels.
async fn producer(
    id: u32,
    count: u64,
    base_seq: u64,
    worker_txs: Arc<Vec<mpsc::Sender<Envelope>>>,
    seed: u64,
) -> Result<()> {
    let mut rng = Rng::new(seed ^ (id as u64).wrapping_mul(0x9E37_79B9));
    let n = worker_txs.len();
    for i in 0..count {
        let seq = base_seq + i;
        let payload = gen::message(&mut rng, seq);
        let msg = RawMessage {
            seq,
            producer: id,
            created: Instant::now(),
            payload,
        };
        let target = (i as usize) % n;
        send_and_confirm(&worker_txs[target], msg).await?;
    }
    Ok(())
}

/// Extract the numeric id from a `svc-N` service name.
fn service_id_of(service: &str) -> u16 {
    service
        .rsplit('-')
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// Normalize a raw message into a [`ParsedRecord`].
///
/// Besides the typed parse, this builds a human-readable summary and a set of
/// per-field tags that downstream consumers use for grouping and filtering.
fn transform(msg: &RawMessage) -> Result<ParsedRecord> {
    let rec = parse::parse(&msg.payload)?;

    let raw = msg.payload.clone();
    let mut tags = Vec::new();
    for field in raw.split(';') {
        let tag = format!("[{}]", field.trim().to_lowercase());
        tags.push(tag);
    }

    let mut summary = String::new();
    for tag in &tags {
        summary = format!("{summary}{tag} ");
    }
    let summary = format!(
        "{}/{}/{} :: {}",
        rec.service,
        rec.level.as_str(),
        rec.code,
        summary.trim()
    );

    let service_id = service_id_of(&rec.service);
    Ok(ParsedRecord {
        producer: msg.producer,
        seq: msg.seq,
        service_id,
        service: rec.service,
        level: rec.level,
        latency_us: msg.created.elapsed().as_micros() as u64,
        summary,
        tags,
    })
}

/// One transform worker: pull envelopes, transform, fold into the shared
/// registry, forward to the sink, and acknowledge the producer.
async fn worker(
    mut rx: mpsc::Receiver<Envelope>,
    sink_tx: mpsc::Sender<ParsedRecord>,
    registry: Arc<Mutex<StatsRegistry>>,
) -> Result<()> {
    while let Some(Envelope { msg, ack }) = rx.recv().await {
        let record = transform(&msg)?;
        let latency = record.latency_us;

        let mut reg = registry.lock().await;
        reg.record(&record, latency);
        sink_tx
            .send(record)
            .await
            .map_err(|_| anyhow!("sink channel closed"))?;
        drop(reg);

        let _ = ack.send(());
    }
    Ok(())
}

/// The sink: record per-message latency and count what came through.
async fn sink(mut rx: mpsc::Receiver<ParsedRecord>) -> LatencyHistogram {
    let mut hist = LatencyHistogram::new();
    let mut checksum: u64 = 0;
    while let Some(rec) = rx.recv().await {
        hist.record(rec.latency_us);
        // Touch the derived fields so the transform work is observable and can
        // never be optimized away.
        checksum = checksum.wrapping_add(rec.tags.len() as u64);
        checksum = checksum.wrapping_add(rec.summary.len() as u64);
        checksum = checksum.wrapping_add(rec.seq);
        checksum = checksum.wrapping_add(rec.producer as u64);
        checksum = checksum.wrapping_add(rec.service_id as u64);
        checksum = checksum.wrapping_add(rec.service.len() as u64);
        checksum = checksum.wrapping_add(rec.level.as_str().len() as u64);
    }
    tracing::debug!(checksum, "sink drained");
    hist
}

/// Run the whole pipeline to completion and return its summary.
pub async fn run(config: Config) -> Result<RunSummary> {
    let registry = Arc::new(Mutex::new(StatsRegistry::new()));
    let (sink_tx, sink_rx) = mpsc::channel::<ParsedRecord>(CHANNEL_DEPTH);

    let mut worker_txs = Vec::with_capacity(config.workers as usize);
    let mut worker_handles = Vec::with_capacity(config.workers as usize);
    for _ in 0..config.workers {
        let (tx, rx) = mpsc::channel::<Envelope>(CHANNEL_DEPTH);
        worker_txs.push(tx);
        let handle = tokio::spawn(worker(rx, sink_tx.clone(), Arc::clone(&registry)));
        worker_handles.push(handle);
    }
    drop(sink_tx);
    let worker_txs = Arc::new(worker_txs);

    let sink_handle = tokio::spawn(sink(sink_rx));

    let start = Instant::now();

    let per_producer = config.messages / config.producers as u64;
    let remainder = config.messages % config.producers as u64;
    let mut producer_handles = Vec::with_capacity(config.producers as usize);
    let mut base_seq = 0u64;
    for id in 0..config.producers {
        let mut count = per_producer;
        if (id as u64) < remainder {
            count += 1;
        }
        let handle = tokio::spawn(producer(
            id,
            count,
            base_seq,
            Arc::clone(&worker_txs),
            config.seed,
        ));
        producer_handles.push(handle);
        base_seq += count;
    }

    for handle in producer_handles {
        handle.await??;
    }
    // Producers are done; closing the worker channels lets the workers finish.
    drop(worker_txs);

    for handle in worker_handles {
        handle.await??;
    }

    let hist = sink_handle.await?;
    let elapsed = start.elapsed();
    tracing::debug!(recorded = hist.len(), "pipeline drained");

    let reg = registry.lock().await;
    let distinct_services = reg.distinct_services();
    let total = reg.total;
    drop(reg);

    let elapsed_ms = elapsed.as_secs_f64() * 1000.0;
    let throughput = if elapsed.as_secs_f64() > 0.0 {
        total as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };

    Ok(RunSummary {
        messages: total,
        producers: config.producers,
        workers: config.workers,
        elapsed_ms,
        throughput,
        p50_us: hist.percentile(50.0),
        p99_us: hist.percentile(99.0),
        distinct_services,
    })
}
