//! A short chaos run: real processes, killed, paused and partitioned, and a
//! linearizable history at the end.

use std::process::Command;

const BIN: &str = env!("CARGO_BIN_EXE_raft-kv");

#[test]
fn a_short_chaos_run_passes() {
    let dir = tempfile::tempdir().expect("temp dir");
    let output = Command::new(BIN)
        .args([
            "chaos",
            "--runs",
            "1",
            "--seed",
            "7",
            "--duration",
            "6",
            "--nodes",
            "3",
            "--clients",
            "4",
            "--dir",
        ])
        .arg(dir.path())
        .output()
        .expect("run raft-kv chaos");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "chaos run failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(stdout.contains("seed 7: ok"), "{stdout}");
    // Something happened: operations completed and faults were injected.
    let faults: u64 = ["kills", "pauses", "partitions"]
        .iter()
        .filter_map(|what| {
            stdout
                .split(&format!(" {what}"))
                .next()?
                .rsplit(' ')
                .next()?
                .parse::<u64>()
                .ok()
        })
        .sum();
    assert!(faults > 0, "no faults injected: {stdout}");
}
