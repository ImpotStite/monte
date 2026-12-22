#![cfg(feature = "profiling")]

use std::{fs, path::Path, process::Command};

#[test]
fn shared_profile_counts_each_input_and_times_loading_once() {
    let root = std::env::temp_dir().join(format!("sampling-profile-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let spec = root.join("spec.json");
    fs::write(&spec, serde_json::json!({
        "start_ts": "2026-06-29T01:00:00Z", "end_ts": "2026-06-29T01:01:00Z",
        "feeds": [{"instrument": "COINBASE.MONUSD"}],
        "signals": [{"id": "BookField:ask", "type": "BookField", "instrument": "COINBASE.MONUSD",
                     "side": "ask", "field": "price", "level": 0}],
        "output_signals": ["BookField:ask"],
        "samplers": [{"id": "ClockSampler:second", "type": "ClockSampler", "interval_ms": 1000}]
    }).to_string()).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_signal_sampling"))
        .env("MONTE_PROFILE", "1")
        .arg("--market-data-root")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data"))
        .arg("--spec")
        .arg(&spec)
        .arg("--output-path")
        .arg(root.join("first.csv"))
        .arg("--also-sample")
        .arg(&spec)
        .arg(root.join("second.csv"))
        .output()
        .unwrap();
    fs::remove_dir_all(root).unwrap();
    let stderr = String::from_utf8(result.stderr).unwrap();
    assert!(result.status.success(), "{stderr}");
    for label in ["packets_loaded: ", "updates_loaded: "] {
        let counts: Vec<u64> = stderr
            .lines()
            .filter_map(|line| line.trim().strip_prefix(label))
            .map(|n| n.parse().unwrap())
            .collect();
        assert_eq!(counts.len(), 2, "{stderr}");
        assert!(counts[0] > 0);
        assert_eq!(counts[0], counts[1]);
    }
    assert_eq!(stderr.matches("replay_load_total: count=1 ").count(), 1);
}
