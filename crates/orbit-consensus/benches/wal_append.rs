use orbit_consensus::Wal;
use std::hint::black_box;
use std::time::Instant;

fn main() {
    let path = std::env::temp_dir().join(format!("orbit-wal-bench-{}.wal", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let mut wal = Wal::open(&path).expect("open benchmark WAL");
    let payload = [0x5a_u8; 256];
    let iterations = 1_000_u64;
    let started = Instant::now();
    for index in 1..=iterations {
        black_box(wal.append(1, index, black_box(&payload)).expect("durable WAL append"));
    }
    let elapsed = started.elapsed();
    println!("WAL durable appends: {iterations}; total_ms: {:.3}; ms_per_append: {:.6}", elapsed.as_secs_f64() * 1000.0, elapsed.as_secs_f64() * 1000.0 / iterations as f64);
    drop(wal);
    std::fs::remove_file(path).expect("remove benchmark WAL");
}
