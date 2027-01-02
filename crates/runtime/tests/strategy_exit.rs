//! A strategy process that stops on an error says so in an event alerts can
//! match, with the execution mode they filter on.

use std::process::Command;

fn stderr_of_a_failed_run(mode: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_monte_bot"))
        .args(["--config", "no_such_config.json"])
        .args(["--strategy", "no_such_strategy.json"])
        .args(mode)
        .env_remove("NATS_URL")
        .env_remove("NATS_ADDR")
        .env("MONTE_LOG_FORMAT", "json")
        .output()
        .unwrap();
    assert!(!output.status.success());
    String::from_utf8(output.stderr).unwrap()
}

#[test]
fn an_error_exit_is_logged_as_an_event_with_its_mode() {
    for (mode, name) in [
        (&["--live", "--allow-unauthenticated-nats"][..], "live"),
        (
            &["--live-sim", "--sim-config", "no_such_sim.json"],
            "live-sim",
        ),
        (&["--shadow-live"], "shadow-live"),
    ] {
        let stderr = stderr_of_a_failed_run(mode);
        let last = stderr.lines().last().unwrap();
        for field in [
            r#""event":"strategy.process.failed""#,
            r#""level":"ERROR""#,
            &format!(r#""execution_mode":"{name}""#),
        ] {
            assert!(last.contains(field), "{field} not in {stderr}");
        }
    }
}

#[test]
fn a_mode_that_runs_no_strategy_logs_no_event() {
    for mode in ["--validate-only", "--dry-run"] {
        let stderr = stderr_of_a_failed_run(&[mode]);
        assert!(!stderr.contains("strategy.process"), "{stderr}");
    }
}
