//! The instruments a recorder records.
//!
//! Which markets a host records is a local choice. The recorder unit sets
//! [`RECORDED_INSTRUMENTS_ENV`] to the path of this recorder's recorded
//! instruments file, `{"instruments": [...]}`, and the recorder records
//! exactly those. There is no "everything": a recorder without the file fails
//! at startup instead of recording whatever a checked-in config happens to
//! list.
//!
//! Every venue resolves its own market definitions, so the file lists the
//! venue's native IDs, such as Hyperliquid's `{"coin": "xyz:ANT"}`, never an
//! instrument ID. Each recorder reads them with [`load_recorded`] into its
//! own entry type, which refuses any other shape.

use anyhow::{Context, Result, anyhow, ensure};
use serde::{Deserialize, de::DeserializeOwned};
use std::{env, fs, path::PathBuf};

/// Path of this recorder's recorded instruments file.
pub const RECORDED_INSTRUMENTS_ENV: &str = "MARKET_DATA_RECORDED_INSTRUMENTS";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedInstrumentsFile<T> {
    instruments: Vec<T>,
}

/// Where [`RECORDED_INSTRUMENTS_ENV`] points, which must be set.
pub(crate) fn recorded_instruments_path() -> Result<PathBuf> {
    let value = env::var(RECORDED_INSTRUMENTS_ENV).map_err(|_| {
        anyhow!(
            "{RECORDED_INSTRUMENTS_ENV} is required: set it to the path of this recorder's \
             recorded instruments file, such as {{\"instruments\": [{{\"market_address\": \"0x...\"}}]}}."
        )
    })?;
    let value = value.trim();
    ensure!(
        !value.is_empty(),
        "{RECORDED_INSTRUMENTS_ENV} is blank: set it to the path of this recorder's recorded \
         instruments file."
    );
    Ok(PathBuf::from(value))
}

/// The entries of this recorder's recorded instruments file, which must list
/// at least one.
pub fn load_recorded<T: DeserializeOwned>() -> Result<Vec<T>> {
    let path = recorded_instruments_path()?;
    let raw = fs::read_to_string(&path).with_context(|| {
        format!(
            "failed to read {RECORDED_INSTRUMENTS_ENV} file {}",
            path.display()
        )
    })?;
    parse_recorded(&raw)
        .with_context(|| format!("invalid {RECORDED_INSTRUMENTS_ENV} file {}", path.display()))
}

/// An entry may carry a `comment` naming the market for whoever reads the
/// file, such as `"KURU2.MONUSDC"` beside an address. It is a string, and the
/// recorder ignores it: it is never checked against the market resolved.
pub(crate) const COMMENT_KEY: &str = "comment";

fn parse_recorded<T: DeserializeOwned>(json: &str) -> Result<Vec<T>> {
    let file: RecordedInstrumentsFile<serde_json::Value> = serde_json::from_str(json)?;
    ensure!(
        !file.instruments.is_empty(),
        "the instruments list is empty: list the instruments to record"
    );
    file.instruments
        .into_iter()
        .map(|mut entry| {
            if let Some(object) = entry.as_object_mut()
                && let Some(comment) = object.remove(COMMENT_KEY)
            {
                ensure!(
                    comment.is_string(),
                    "an entry's {COMMENT_KEY} must be a string: {comment}"
                );
            }
            Ok(serde_json::from_value(entry)?)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_env::with_env;

    /// A venue's entry type, as recorders declare theirs.
    #[derive(Debug, Deserialize, PartialEq)]
    #[serde(deny_unknown_fields)]
    struct Entry {
        market_address: String,
    }

    fn entry(market_address: &str) -> Entry {
        Entry {
            market_address: market_address.to_owned(),
        }
    }

    #[test]
    fn a_malformed_list_is_refused() {
        assert_eq!(
            parse_recorded::<Entry>(r#"{"instruments": [{"market_address": "0xa"}]}"#).unwrap(),
            vec![entry("0xa")]
        );
        for json in [
            r#"{"instruments": []}"#,
            r#"{"instruments": "all"}"#,
            r#"{"instruments": ["all"]}"#,
            // An instrument ID is not an entry.
            r#"{"instruments": ["KURU2.MONUSDC"]}"#,
            r#"{"instruments": [{"market_address": "0xa", "symbol": "MONUSDC"}]}"#,
            r#"{"instruments": [{"market_address": "0xa"}], "extra": 1}"#,
            r#"[{"market_address": "0xa"}]"#,
            r#"{"instruments": [{"market_address": "0xa", "comment": 7}]}"#,
            r#"{"instruments": [{"comment": "KURU2.MONUSDC"}]}"#,
        ] {
            assert!(parse_recorded::<Entry>(json).is_err(), "accepted {json}");
        }
    }

    /// A comment names the market for a reader; the recorder ignores it.
    #[test]
    fn an_entry_may_carry_a_comment() {
        assert_eq!(
            parse_recorded::<Entry>(
                r#"{"instruments": [{"market_address": "0xa", "comment": "KURU2.MONUSDC"}]}"#
            )
            .unwrap(),
            vec![entry("0xa")]
        );
    }

    #[test]
    fn the_variable_names_a_file() {
        let path =
            env::temp_dir().join(format!("recorded_instruments_{}.json", std::process::id()));
        fs::write(&path, r#"{"instruments": [{"market_address": "0xa"}]}"#).unwrap();
        let path_text = path.to_string_lossy().into_owned();
        with_env(&[(RECORDED_INSTRUMENTS_ENV, Some(&path_text))], || {
            assert_eq!(load_recorded::<Entry>().unwrap(), vec![entry("0xa")]);
        });
        for value in [
            None,
            Some(""),
            Some("all"),
            Some("/nonexistent/instruments.json"),
        ] {
            with_env(&[(RECORDED_INSTRUMENTS_ENV, value)], || {
                assert!(load_recorded::<Entry>().is_err(), "{value:?}");
            });
        }
        let _ = fs::remove_file(path);
    }
}
