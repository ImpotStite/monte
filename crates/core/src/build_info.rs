//! What a deployed binary logs at startup so an operator can tell which build
//! a service runs and where it was started from.

/// `<binary> git_commit=<hash> exe=<path>` for the calling binary. Expands in
/// the binary's own crate, which must use `crates/build_git_commit.rs` as its
/// build script to define `MONTE_GIT_COMMIT`.
#[macro_export]
macro_rules! startup_line {
    () => {
        $crate::build_info::startup_line(env!("CARGO_BIN_NAME"), env!("MONTE_GIT_COMMIT"))
    };
}

/// Build metadata for a downstream extension repo wrapping Monte's CLIs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtensionBuildInfo<'a> {
    pub name: &'a str,
    pub git_commit: &'a str,
}

impl<'a> ExtensionBuildInfo<'a> {
    pub const fn new(name: &'a str, git_commit: &'a str) -> Self {
        Self { name, git_commit }
    }
}

pub fn startup_line(binary: &str, git_commit: &str) -> String {
    startup_line_with_extension(binary, git_commit, None)
}

pub fn startup_line_with_extension(
    binary: &str,
    git_commit: &str,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> String {
    // Resolved now, at startup: once a rebuild replaces the file, Linux
    // reports a running process's executable as `<path> (deleted)`.
    let exe = std::env::current_exe()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|_| "unknown".to_owned());
    match extension {
        Some(ext) => format!(
            "{binary} git_commit={git_commit} ext={}@{} exe={exe}",
            ext.name, ext.git_commit
        ),
        None => format!("{binary} git_commit={git_commit} exe={exe}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_line_without_extension_preserves_format() {
        let line = startup_line("monte_bot", "0123456789ab");
        assert!(line.starts_with("monte_bot git_commit=0123456789ab exe="));
        assert!(!line.contains(" ext="));
    }

    #[test]
    fn startup_line_with_extension_includes_name_and_commit() {
        let ext = ExtensionBuildInfo::new("my-signals", "fedcba987654-dirty");
        let line = startup_line_with_extension("monte_bot", "0123456789ab", Some(ext));
        assert!(
            line.starts_with(
                "monte_bot git_commit=0123456789ab ext=my-signals@fedcba987654-dirty exe="
            ),
            "unexpected startup line: {line}"
        );
    }
}
