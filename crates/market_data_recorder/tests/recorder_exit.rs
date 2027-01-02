//! A recorder that stops on an error says so in an event alerts can match.

use std::process::Command;

#[test]
fn an_error_exit_is_logged_as_an_event() {
    let output = Command::new(env!("CARGO_BIN_EXE_recorder"))
        .arg("no_such_venue")
        .env("MONTE_LOG_FORMAT", "json")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    let last = stderr.lines().last().unwrap();
    for field in [
        r#""event":"market_data.recorder.failed""#,
        r#""level":"ERROR""#,
        r#""venue":"no_such_venue""#,
        "unknown venue",
    ] {
        assert!(last.contains(field), "{field} not in {stderr}");
    }
}
