//! The hosts named in the operator's `~/.ssh/config`, offered at the
//! introduction's connection step so the host is picked rather than recalled.
//! Only read: nothing is connected to until the operator chooses.

use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;

/// Enough of a host's block to recognise it by.
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SshHost {
    pub alias: String,
    pub host_name: Option<String>,
    pub user: Option<String>,
    /// The block forwards a local port to this remote port: a viewer tunnel
    /// the operator already opens by hand.
    pub forwards_viewer: bool,
}

/// Includes nested deeper than this are left out, against a loop.
const MAX_DEPTH: usize = 8;

/// The aliases in `~/.ssh/config` and what it includes, the likeliest first:
/// those that already forward `remote_port`, then those whose name says
/// viewer, then the rest in the file's order. Wildcard patterns are left out.
pub fn ssh_hosts(remote_port: u16) -> Vec<SshHost> {
    let Some(home) = std::env::var_os("HOME").map(PathBuf::from) else {
        return Vec::new();
    };
    let ssh_dir = home.join(".ssh");
    let mut hosts = Vec::new();
    read(
        &ssh_dir.join("config"),
        &ssh_dir,
        remote_port,
        0,
        &mut hosts,
    );
    rank(hosts)
}

fn rank(mut hosts: Vec<SshHost>) -> Vec<SshHost> {
    let score = |host: &SshHost| {
        let name = host.alias.to_ascii_lowercase();
        let named = ["viewer", "live", "monte", "mm"]
            .iter()
            .any(|word| name.contains(word));
        (!host.forwards_viewer, !named)
    };
    // Stable: equals keep the file's order.
    hosts.sort_by_key(score);
    hosts
}

fn read(path: &Path, ssh_dir: &Path, remote_port: u16, depth: usize, hosts: &mut Vec<SshHost>) {
    let Ok(text) = fs::read_to_string(path) else {
        return;
    };
    parse(&text, ssh_dir, remote_port, depth, hosts);
}

/// Folds the lines of one file into `hosts`. Values set before any Host, or
/// under a Match, belong to no alias here and are skipped.
fn parse(text: &str, ssh_dir: &Path, remote_port: u16, depth: usize, hosts: &mut Vec<SshHost>) {
    // The aliases of the block being read, as indexes into `hosts`.
    let mut current: Vec<usize> = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = split(line);
        let value = value.trim_matches('"');
        match key.to_ascii_lowercase().as_str() {
            "host" => {
                current.clear();
                for alias in value.split_whitespace() {
                    if alias.contains(['*', '?', '!']) {
                        continue;
                    }
                    match hosts.iter().position(|host| host.alias == alias) {
                        // ssh takes the first value it meets: a later block adds, never overrides.
                        Some(at) => current.push(at),
                        None => {
                            hosts.push(SshHost {
                                alias: alias.to_string(),
                                ..SshHost::default()
                            });
                            current.push(hosts.len() - 1);
                        }
                    }
                }
            }
            "match" => current.clear(),
            "include" if depth < MAX_DEPTH => {
                for pattern in value.split_whitespace() {
                    for file in expand(pattern, ssh_dir) {
                        read(&file, ssh_dir, remote_port, depth + 1, hosts);
                    }
                }
            }
            "hostname" => {
                for &at in &current {
                    hosts[at].host_name.get_or_insert_with(|| value.to_string());
                }
            }
            "user" => {
                for &at in &current {
                    hosts[at].user.get_or_insert_with(|| value.to_string());
                }
            }
            "localforward" => {
                // `[bind:]port host:hostport`: the remote end is after the last colon.
                let forwards = value
                    .split_whitespace()
                    .nth(1)
                    .and_then(|target| target.rsplit(':').next())
                    .and_then(|port| port.parse::<u16>().ok())
                    == Some(remote_port);
                if forwards {
                    for &at in &current {
                        hosts[at].forwards_viewer = true;
                    }
                }
            }
            _ => {}
        }
    }
}

/// `Key value` or `Key=value`.
fn split(line: &str) -> (&str, &str) {
    let end = line
        .find(|c: char| c.is_whitespace() || c == '=')
        .unwrap_or(line.len());
    let rest = line[end..].trim_start_matches(|c: char| c.is_whitespace() || c == '=');
    (&line[..end], rest.trim())
}

/// An Include's files: `~/` is home, a relative path is under `~/.ssh`, and
/// a `*` in the file name matches within that directory.
fn expand(pattern: &str, ssh_dir: &Path) -> Vec<PathBuf> {
    let path = match pattern.strip_prefix("~/") {
        Some(rest) => ssh_dir.parent().unwrap_or(ssh_dir).join(rest),
        None if Path::new(pattern).is_absolute() => PathBuf::from(pattern),
        None => ssh_dir.join(pattern),
    };
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string();
    if !name.contains('*') {
        return vec![path];
    }
    let Some(dir) = path.parent() else {
        return Vec::new();
    };
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = entries
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|file| {
            file.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| wildcard(&name, n))
        })
        .collect();
    files.sort();
    files
}

/// `*` matches any run of characters; everything else matches itself.
fn wildcard(pattern: &str, name: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if !name.starts_with(first) || !name.ends_with(last) || name.len() < first.len() + last.len() {
        return false;
    }
    let mut rest = &name[first.len()..name.len() - last.len()];
    for part in &parts[1..parts.len() - 1] {
        match rest.find(part) {
            Some(at) => rest = &rest[at + part.len()..],
            None => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hosts(text: &str) -> Vec<SshHost> {
        let mut out = Vec::new();
        parse(text, Path::new("/nonexistent/.ssh"), 8787, 0, &mut out);
        rank(out)
    }

    #[test]
    fn aliases_with_what_identifies_them() {
        let found = hosts(
            "Host *\n  User nobody\n\nHost box  other\n  HostName 10.0.0.2\n  User me\nHost=web-?\n  User x\n",
        );
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].alias, "box");
        assert_eq!(found[0].host_name.as_deref(), Some("10.0.0.2"));
        assert_eq!(found[0].user.as_deref(), Some("me"));
        assert_eq!(found[1].alias, "other");
    }

    #[test]
    fn the_first_value_wins_as_in_ssh() {
        let found = hosts("Host a\n  User first\nHost a\n  User second\n");
        assert_eq!(found[0].user.as_deref(), Some("first"));
    }

    #[test]
    fn a_host_that_forwards_the_viewer_comes_first_then_a_name_that_says_so() {
        let found =
            hosts("Host plain\nHost live-box\nHost tunnel\n  LocalForward 9000 127.0.0.1:8787\n");
        let order: Vec<&str> = found.iter().map(|h| h.alias.as_str()).collect();
        assert_eq!(order, ["tunnel", "live-box", "plain"]);
        assert!(found[0].forwards_viewer);
    }

    #[test]
    fn values_under_match_belong_to_no_alias() {
        let found = hosts("Host a\nMatch host b\n  User other\n");
        assert_eq!(found[0].user, None);
    }

    #[test]
    fn include_wildcards() {
        assert!(wildcard("*.conf", "work.conf"));
        assert!(wildcard("a*b*c", "axxbyyc"));
        assert!(!wildcard("*.conf", "work.config"));
        assert!(!wildcard("ab*ba", "aba"));
    }
}
