//! Whether a host has the backend: asked only when the operator asks, from
//! the connection step. ssh carries one request to the port on the server
//! (`-W`, its own stdio forwarding): nothing runs there and no local port
//! opens. ssh runs as for the tunnel, without a terminal to ask anything.

use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use serde::Serialize;

/// How long a host gets: the login, then the backend's answer.
const CONNECT_TIMEOUT_S: u32 = 6;
const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Found {
    /// The backend answered its health check through this host.
    Backend,
    /// ssh logged in, but nothing healthy answers on that port there.
    NoBackend,
    /// ssh could not log in (or took too long).
    Unreachable,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Probe {
    pub found: Found,
    /// ssh's last words, when it said something.
    pub detail: String,
}

pub fn probe(host: &str, port: u16) -> Probe {
    probe_with(&crate::tunnel::ssh_program(), host, port)
}

fn probe_with(program: &str, host: &str, port: u16) -> Probe {
    let spawned = Command::new(program)
        .args([
            "-T",
            "-o",
            "BatchMode=yes",
            "-o",
            &format!("ConnectTimeout={CONNECT_TIMEOUT_S}"),
            // Forwards in the host's block would open ports on this Mac: not for a question.
            "-o",
            "ClearAllForwardings=yes",
            "-W",
            &format!("127.0.0.1:{port}"),
            host,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn();
    let mut child = match spawned {
        Ok(child) => child,
        Err(error) => {
            return Probe {
                found: Found::Unreachable,
                detail: format!("could not start ssh: {error}"),
            };
        }
    };
    if let Some(mut stdin) = child.stdin.take() {
        // Kept open until the answer: closing it early can end the forward first.
        let _ = stdin
            .write_all(b"GET /healthz HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
        let _ = stdin.flush();
        thread::spawn(move || {
            thread::sleep(ANSWER_TIMEOUT);
            drop(stdin);
        });
    }
    // Read apart, with a limit: a shared connection (ControlPersist) can keep it open.
    let (said_sender, said_answer) = mpsc::channel();
    if let Some(mut stderr) = child.stderr.take() {
        thread::spawn(move || {
            let mut said = String::new();
            let _ = stderr.read_to_string(&mut said);
            let _ = said_sender.send(said);
        });
    }
    let (sender, answer) = mpsc::channel();
    if let Some(stdout) = child.stdout.take() {
        thread::spawn(move || {
            let mut head = Vec::new();
            // The health endpoint closes the HTTP/1.0 connection. Cap the
            // reply so an unrelated service cannot stream an unbounded page.
            if stdout.take(8193).read_to_end(&mut head).is_err() {
                head.clear();
            }
            let _ = sender.send(head);
        });
    }
    let head = answer.recv_timeout(ANSWER_TIMEOUT).unwrap_or_default();
    let _ = child.kill();
    let _ = child.wait();
    let said = said_answer
        .recv_timeout(Duration::from_millis(500))
        .unwrap_or_default();
    classify(&head, &said)
}

fn classify(head: &[u8], said: &str) -> Probe {
    let status_line = String::from_utf8_lossy(head);
    let healthy = status_line
        .strip_prefix("HTTP/1.")
        .and_then(|rest| rest.get(2..5))
        .and_then(|code| code.parse::<u16>().ok())
        .is_some_and(|code| (200..300).contains(&code))
        && head.len() <= 8192
        && status_line.split_once("\r\n\r\n").is_some_and(|(_, body)| body.trim() == "ok");
    let detail = said
        .lines()
        .map(str::trim)
        .rfind(|line| !line.is_empty() && !line.starts_with("Warning: Permanently added"))
        .unwrap_or_default()
        .to_string();
    let found = if healthy {
        Found::Backend
    } else if !head.is_empty()
        || detail.contains("open failed")
        || detail.contains("forwarding failed")
    {
        // Logged in: something else answers there, or nothing listens.
        Found::NoBackend
    } else {
        Found::Unreachable
    };
    Probe { found, detail }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_healthy_answer_is_the_backend() {
        assert_eq!(classify(b"HTTP/1.1 200 OK\r\n\r\nok", "").found, Found::Backend);
        assert_eq!(
            classify(b"HTTP/1.0 200 OK\r\n\r\n<html>", "").found,
            Found::NoBackend
        );
    }

    #[test]
    fn logged_in_with_nothing_on_the_port() {
        let probe = classify(
            b"",
            "channel 0: open failed: connect failed: Connection refused\nstdio forwarding failed\n",
        );
        assert_eq!(probe.found, Found::NoBackend);
        assert_eq!(probe.detail, "stdio forwarding failed");
        assert_eq!(
            classify(b"HTTP/1.1 404 Not Found\r\n", "").found,
            Found::NoBackend
        );
    }

    #[test]
    fn no_login_is_unreachable() {
        let probe = classify(
            b"",
            "Warning: Permanently added 'x' to the list of known hosts.\nops@x: Permission denied (publickey).\n",
        );
        assert_eq!(probe.found, Found::Unreachable);
        assert_eq!(probe.detail, "ops@x: Permission denied (publickey).");
    }

    #[test]
    fn through_a_stand_in_for_ssh() {
        // A script in ssh's place: reads the request, answers as the backend would.
        let dir = std::env::temp_dir().join(format!("monte-probe-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let fake = dir.join("ssh");
        std::fs::write(&fake, "#!/bin/sh\nread line\n[ \"$line\" = \"GET /healthz HTTP/1.0\r\" ] && printf 'HTTP/1.0 200 OK\\r\\n\\r\\nok'\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let probe = probe_with(fake.to_str().unwrap(), "box", 8787);
        assert_eq!(probe.found, Found::Backend, "{probe:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
