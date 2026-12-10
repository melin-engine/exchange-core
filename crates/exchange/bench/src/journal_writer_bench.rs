//! Minimal benchmark for the journal writer.
//!
//! Drives `flush_batch_sync` directly — encode a batch into the writer's
//! buffer, then one `pwrite + fdatasync` — without any pipeline or
//! matching engine overhead. Useful to isolate the raw disk cost of a
//! batch from the sequencing work in front of it.
//!
//! # What this does and does not model
//!
//! In production the journal is split in two: the sequencer encodes into
//! a hand-off ring, and a separate disk thread drains it. That thread
//! writes *every batch it finds staged* with one `pwritev` and then
//! issues a single `fdatasync` for the whole backlog. So:
//!
//! * While the disk keeps up, each drain finds exactly one batch, and
//!   the syscall shape is the same one measured here — this bench is a
//!   fair read of per-batch cost in the steady state.
//! * Once the disk falls behind, production amortises one `fdatasync`
//!   across the whole backlog while this bench keeps paying one per
//!   batch. The numbers here are then an upper bound, and the gap widens
//!   with the backlog.
//!
//! Read a result as "what one batch costs when the disk is keeping up",
//! not as a prediction of journal cost under load. For the latter, run
//! `melin-ec-bench --mode pipeline`, which exercises the real hand-off.
//!
//! Usage:
//!     cargo run --release -p melin-ec-bench --bin journal_writer_bench -- [OPTIONS]
//!
//! Options:
//!     --events <N>               Events to write (default: 1_000_000)
//!     --batch-size <N>           Events per fsync batch (default: 1_024)

use clap::Parser;
use std::num::NonZero;
use std::path::Path;
use std::time::Instant;

use melin_ec_trading::trading_event::{TradingEvent, TradingRequest};
use melin_journal::BufferedWriter;
use melin_journal::JournalEvent;
use melin_journal::JournalWrite;
use melin_journal::Prealloc;

#[derive(Parser)]
struct Args {
    /// Total events to write.
    #[arg(long, default_value_t = 1_000_000)]
    events: usize,

    /// Events per fsync batch.
    #[arg(long, default_value_t = 1_024)]
    batch_size: usize,
}

fn main() {
    let args = Args::parse();

    println!("=== Journal Writer Benchmark ===");
    println!("Events: {}", args.events);
    println!("Batch size: {}", args.batch_size);
    println!();

    let journal_path = std::path::PathBuf::from("/tmp/journal_writer_bench.journal");
    // A missing file is the expected state on a fresh run.
    let _ = std::fs::remove_file(&journal_path);

    let writer = BufferedWriter::create(&journal_path, Prealloc::DEFAULT).expect("create journal");
    run_sync_mode(writer, args.events, args.batch_size, &journal_path);
}

/// Build a `SubmitOrder` event for slot `i`. Alternates Buy/Sell so the
/// generated stream is not trivially compressible.
fn make_event(i: usize) -> JournalEvent<TradingRequest> {
    let nz = |v: u64| NonZero::new(v).expect("non-zero");
    let order_id = melin_ec_types::types::OrderId((i as u64) + 1);
    let side = if i.is_multiple_of(2) {
        melin_ec_types::types::Side::Buy
    } else {
        melin_ec_types::types::Side::Sell
    };
    // Sequenced as a client would: the entry is the size production
    // writes.
    JournalEvent::App(TradingRequest {
        request_seq: i as u64 + 1,
        event: TradingEvent::SubmitOrder {
            symbol: melin_ec_types::types::Symbol(1),
            order: melin_ec_types::types::Order {
                id: order_id,
                account: melin_ec_types::types::AccountId(1),
                side,
                order_type: melin_ec_types::types::OrderType::Limit {
                    price: melin_ec_types::types::Price(nz(100)),
                    post_only: false,
                },
                time_in_force: melin_ec_types::types::TimeInForce::GTC,
                quantity: melin_ec_types::types::Quantity(nz(1)),
                stp: melin_ec_types::types::SelfTradeProtection::Allow,
                expiry_ns: 0,
            },
        },
    })
}

fn report(num_events: usize, elapsed_us: u128, journal_path: &Path) {
    let throughput = (num_events as f64 * 1_000_000.0) / elapsed_us as f64;
    println!("  Events: {}", num_events);
    println!("  Time: {} us", elapsed_us);
    println!("  Throughput: {:.2} events/sec", throughput);
    println!(
        "  Latency: {:.2} us/event",
        elapsed_us as f64 / num_events as f64
    );
    println!();
    if let Ok(metadata) = std::fs::metadata(journal_path) {
        let size_bytes = metadata.len();
        println!(
            "  Journal file size: {} bytes ({:.2} MB)",
            size_bytes,
            size_bytes as f64 / 1_048_576.0
        );
    }
}

/// `flush_batch_sync` path — encodes a batch into the writer's internal
/// buffer, then issues a single sync. This is the combined writer call,
/// not the split sequencer/disk-thread pair production runs; it matches
/// production's syscall shape only while the disk keeps up. See the
/// module docs.
fn run_sync_mode<W: JournalWrite<TradingRequest>>(
    mut writer: W,
    num_events: usize,
    batch_size: usize,
    journal_path: &Path,
) {
    println!("Measurement phase...");
    let start = Instant::now();

    let num_batches = num_events.div_ceil(batch_size);
    let mut events_written = 0;
    for batch_idx in 0..num_batches {
        let batch_start = batch_idx * batch_size;
        let batch_end = std::cmp::min(batch_start + batch_size, num_events);
        for i in batch_start..batch_end {
            let event = make_event(i);
            writer
                .batch_append_with_ts(&event, 0, 0)
                .expect("batch_append_with_ts");
            events_written += 1;
            if events_written % 10_000 == 0 {
                println!("  Written {} events", events_written);
            }
        }
        writer.flush_batch_sync().expect("sync");
    }

    report(num_events, start.elapsed().as_micros(), journal_path);
}

// Use jemalloc for better performance.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
