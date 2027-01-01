//! The binary embeds the viewer page from `ui/` at compile time. With
//! `--ui-from-source`, it reads those files from disk on every page load.

use anyhow::{Context, Result};
use std::borrow::Cow;
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

enum Part {
    Markup(&'static str),
    /// A path relative to `src/`, and the file's contents at build time.
    File(&'static str, &'static str),
}

macro_rules! file_part {
    ($path:literal) => {
        Part::File($path, include_str!($path))
    };
}

const PARTS: &[Part] = &[
    Part::Markup(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>LiveViewer</title>
<link rel="icon" type="image/png" sizes="32x32" href="data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAYAAABzenr0AAABE0lEQVR4AexUsQqCUBS9CjVUEP1AQy0tNbSUEE19QHu/V3N9QGN/0OLiFoQgRKtS9o4pPF/P1EF0uOLRe73n3Xs44DX3x1dYJ0yq+WIB7AA70GwHRkOi3dbMBOryGlnOjRR3vTDksjbOdADNrXlmOWqGOnhIlmL4eJge2G6h8h/aCd0OkSUNd72QVPhBGHUGb7MyqCfOqBz0mU4MArLEaAWgWdRdPGwnpPPlF7YjivHteqTl3O5EMyEAGPRjsvLSCpA5fiBn5eIiZ3MFlBtZns0C2AF2oJkOFFkgQbyK8efLMfIy0DrweBIdTu8IV/u789WmWMUJB7FaR46zCQfrGt9UaAWopCpzFsAOsAOVO5D3C38AAAD//7CYR9cAAAAGSURBVAMAZiTbIbnOIQcAAAAASUVORK5CYII=">
<script>
try {
  const theme = localStorage.getItem("live-viewer-theme") ?? localStorage.getItem("market-data-viewer-theme");
  if (theme === "light" || theme === "dark") document.documentElement.dataset.theme = theme;
} catch (_) { /* Storage can be unavailable in private browser contexts. */ }
</script>
<style>
"#,
    ),
    file_part!("ui/fonts.css"),
    file_part!("ui/viewer.css"),
    Part::Markup(
        r#"
</style>
</head>
"#,
    ),
    file_part!("ui/body.html"),
    Part::Markup("<script>\n"),
    file_part!("ui/strategy_chart.js"),
    Part::Markup("\n\n"),
    file_part!("ui/strategy_filters.js"),
    Part::Markup("\n\n"),
    file_part!("ui/ladder_motion.js"),
    Part::Markup("\n\n"),
    file_part!("ui/order_log.js"),
    Part::Markup("\n\n"),
    file_part!("ui/viewer.js"),
    Part::Markup(
        r#"</script>
</body>
</html>
"#,
    ),
];

pub(crate) static INDEX_HTML: LazyLock<String> = LazyLock::new(|| {
    PARTS
        .iter()
        .map(|part| match part {
            Part::Markup(text) | Part::File(_, text) => *text,
        })
        .collect()
});

/// Show the mode from server configuration, independent of browser state, and
/// embed the per-launch control token for same-origin browser use when allowed.
pub(crate) fn render_index_html<'a>(
    page: &'a str,
    read_only: bool,
    embedded_control_token: Option<&str>,
) -> Cow<'a, str> {
    if !read_only && embedded_control_token.is_none() {
        return Cow::Borrowed(page);
    }
    let mut rendered = page.to_owned();
    if read_only {
        rendered = rendered.replacen(
            "class=\"read-only-tag\" hidden",
            "class=\"read-only-tag\"",
            1,
        );
    }
    if !read_only
        && let Some(token) = embedded_control_token
    {
        let meta = format!("<meta name=\"live-viewer-control-token\" content=\"{token}\">\n</head>");
        rendered = rendered.replacen("</head>", &meta, 1);
    }
    Cow::Owned(rendered)
}

/// The page as the source tree this binary was built from has it now, so a UI
/// edit shows on the next refresh without a rebuild or restart.
pub(crate) fn index_html_from_source() -> Result<String> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut page = String::new();
    for part in PARTS {
        match part {
            Part::Markup(text) => page.push_str(text),
            Part::File(path, _) => {
                let path = src.join(path);
                let text = fs::read_to_string(&path)
                    .with_context(|| format!("failed to read {}", path.display()))?;
                page.push_str(&text);
            }
        }
    }
    Ok(page)
}
