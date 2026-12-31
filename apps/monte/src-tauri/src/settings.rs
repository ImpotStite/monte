//! What the operator chose at the introduction's connection step, kept on this Mac only.

use std::fs;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// The port the LiveViewer backend listens on, on the far side of the tunnel.
pub const DEFAULT_REMOTE_PORT: u16 = 8787;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    /// A host from `~/.ssh/config` (or `user@host`). Empty until the operator sets it.
    #[serde(default)]
    pub ssh_host: String,
    #[serde(default = "default_remote_port")]
    pub remote_port: u16,
}

fn default_remote_port() -> u16 {
    DEFAULT_REMOTE_PORT
}

impl Settings {
    pub fn load(path: &PathBuf) -> Settings {
        fs::read_to_string(path)
            .ok()
            .and_then(|text| serde_json::from_str::<Settings>(&text).ok())
            .filter(|settings| settings.ssh_host.is_empty() || valid_host(&settings.ssh_host))
            .unwrap_or_else(|| Settings {
                remote_port: DEFAULT_REMOTE_PORT,
                ..Settings::default()
            })
    }

    pub fn save(&self, path: &PathBuf) -> std::io::Result<()> {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let text = serde_json::to_string_pretty(self).map_err(std::io::Error::other)?;
        fs::write(path, text)
    }
}

/// A host name, an alias from `~/.ssh/config` or `user@host`. Nothing that ssh
/// could read as an option or that a shell would treat specially.
pub fn valid_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && !host.starts_with('-')
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '@'))
        && host.matches('@').count() <= 1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosts_that_ssh_could_read_as_options_are_refused() {
        assert!(valid_host("liveviewer"));
        assert!(valid_host("ops@liveviewer-1.example.com"));
        assert!(!valid_host(""));
        assert!(!valid_host("-oProxyCommand=touch"));
        assert!(!valid_host("host name"));
        assert!(!valid_host("host;rm"));
        assert!(!valid_host("a@b@c"));
    }

    #[test]
    fn a_missing_or_broken_file_gives_empty_settings() {
        let dir = std::env::temp_dir().join(format!("monte-settings-{}", std::process::id()));
        let path = dir.join("settings.json");
        assert_eq!(Settings::load(&path).remote_port, DEFAULT_REMOTE_PORT);
        fs::create_dir_all(&dir).unwrap();
        fs::write(&path, "{\"sshHost\":\"-oBad\"}").unwrap();
        assert_eq!(Settings::load(&path).ssh_host, "");
        let saved = Settings {
            ssh_host: "liveviewer".into(),
            remote_port: 9000,
        };
        saved.save(&path).unwrap();
        assert_eq!(Settings::load(&path), saved);
        fs::remove_dir_all(&dir).unwrap();
    }
}
