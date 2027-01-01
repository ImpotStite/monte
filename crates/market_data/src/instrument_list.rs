//! Each recorder's list of the markets it publishes on the live stream.
//!
//! A consumer that only wants to know what is live, such as LiveViewer's
//! instrument picker, would otherwise have to read the whole stream: every
//! envelope on `md.*.*.*`, megabytes a second on a production host, which a
//! tunnelled consumer cannot carry. Instead every publisher sends, every
//! [`INSTRUMENT_LIST_INTERVAL`], one small message per venue on
//! `md.<venue>.instruments` naming each market it has published since it
//! started, and the consumer reads only those.
//!
//! The message is a `Heartbeat` envelope with an `instruments` field. A
//! market-data consumer whose wildcard takes it in (`md.>`, `md.okx.>`) parses
//! it as a heartbeat and passes over it: it names no instrument, so it is no
//! envelope of any feed. Its subject has three tokens, so `md.*.*.*` does not
//! take it in at all.

use crate::live_consume::{canonical_instrument, subject_matches};
use anyhow::{Context, Result};
use monte_core::InstrumentId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::time::Duration;

/// How often a publisher sends its lists, so how soon a consumer that
/// subscribes hears from every publisher.
#[cfg(not(test))]
pub const INSTRUMENT_LIST_INTERVAL: Duration = Duration::from_secs(2);
#[cfg(test)]
pub const INSTRUMENT_LIST_INTERVAL: Duration = Duration::from_millis(100);

const LIST_TOKEN: &str = "instruments";

/// A market a publisher has published, as its list names it.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ListedMarket {
    /// The subject its envelopes go to.
    pub subject: String,
    /// Its envelopes' `exchange` and `instrument`, as published.
    pub exchange: String,
    pub instrument: String,
}

#[derive(Serialize, Deserialize)]
struct InstrumentList<M> {
    packet_type: String,
    instruments: M,
}

/// The subject the list for `market_subject`'s venue goes to:
/// `md.<venue>.instruments`. None for a subject that is not a market's.
pub fn instrument_list_subject(market_subject: &str) -> Option<String> {
    let mut tokens = market_subject.split('.');
    match (tokens.next(), tokens.next()) {
        (Some("md"), Some(venue)) if !venue.is_empty() => Some(format!("md.{venue}.{LIST_TOKEN}")),
        _ => None,
    }
}

/// The list subjects that cover the markets `patterns` subscribe to: one per
/// venue a pattern names, or `md.*.instruments` for a pattern over every
/// venue. A pattern outside `md` covers no market.
pub fn instrument_list_subjects(patterns: &[String]) -> Vec<String> {
    let mut venues = BTreeSet::new();
    for pattern in patterns {
        let mut tokens = pattern.split('.');
        let venue = match (tokens.next(), tokens.next()) {
            (Some(">"), _) | (Some("md" | "*"), None | Some(">")) => "*",
            (Some("md" | "*"), Some(venue)) => venue,
            _ => continue,
        };
        venues.insert(venue);
    }
    if venues.contains("*") {
        return vec![format!("md.*.{LIST_TOKEN}")];
    }
    venues
        .into_iter()
        .map(|venue| format!("md.{venue}.{LIST_TOKEN}"))
        .collect()
}

/// The list's payload.
pub(crate) fn encode_instrument_list(markets: &[ListedMarket]) -> Vec<u8> {
    serde_json::to_vec(&InstrumentList {
        packet_type: "Heartbeat".to_owned(),
        instruments: markets,
    })
    .expect("an instrument list serializes")
}

/// The instruments a list names, by canonical ID, whose subjects match one of
/// `patterns`. None for a payload that is not a list, such as a bare
/// heartbeat.
pub fn instruments_in_list(
    payload: &[u8],
    patterns: &[String],
) -> Result<Option<BTreeSet<InstrumentId>>> {
    #[derive(Deserialize)]
    struct Maybe {
        #[serde(default)]
        instruments: Option<Vec<ListedMarket>>,
    }
    let list: Maybe = serde_json::from_slice(payload).context("invalid instrument list")?;
    let Some(markets) = list.instruments else {
        return Ok(None);
    };
    Ok(Some(
        markets
            .into_iter()
            .filter(|market| {
                patterns
                    .iter()
                    .any(|pattern| subject_matches(pattern, &market.subject))
            })
            .map(|market| {
                InstrumentId::from(
                    canonical_instrument(&market.exchange, &market.instrument).as_str(),
                )
            })
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_consume::parse_market_data_envelope;

    fn market(subject: &str, exchange: &str, instrument: &str) -> ListedMarket {
        ListedMarket {
            subject: subject.to_owned(),
            exchange: exchange.to_owned(),
            instrument: instrument.to_owned(),
        }
    }

    #[test]
    fn a_list_goes_to_its_venue_and_never_to_a_market_subject() {
        assert_eq!(
            instrument_list_subject("md.binance.btcusdtp.default").as_deref(),
            Some("md.binance.instruments")
        );
        assert_eq!(instrument_list_subject("strategy.x.status"), None);
        assert!(!subject_matches("md.*.*.*", "md.binance.instruments"));
        assert!(subject_matches("md.>", "md.binance.instruments"));
    }

    #[test]
    fn list_subjects_cover_the_venues_patterns_name() {
        let subjects = |patterns: &[&str]| {
            let patterns: Vec<String> = patterns.iter().map(|p| (*p).to_owned()).collect();
            instrument_list_subjects(&patterns)
        };
        for every in [
            &["md.*.*.*"][..],
            &["md.>"],
            &[">"],
            &["md.binance.*.*", "*.*.*.*"],
        ] {
            assert_eq!(subjects(every), ["md.*.instruments"], "{every:?}");
        }
        assert_eq!(
            subjects(&[
                "md.okx.>",
                "md.binance.btcusdtp.*",
                "md.binance.ethusdtp.default"
            ]),
            ["md.binance.instruments", "md.okx.instruments"]
        );
        assert!(subjects(&["strategy.>"]).is_empty());
        assert!(subjects(&[]).is_empty());
    }

    #[test]
    fn a_list_names_canonical_instruments_the_patterns_match() {
        let payload = encode_instrument_list(&[
            market("md.kuru.monusdc.default", "KURU", "MONUSDC"),
            market("md.kuru.monusdc.proposed", "KURU", "MONUSDC"),
            market("md.binance.btcusdtp.default", "BINANCE", "BINANCE.BTCUSDTP"),
            market("md.binance.ethusdtp.default", "BINANCE", "ETHUSDTP"),
        ]);
        let named = |patterns: &[&str]| {
            let patterns: Vec<String> = patterns.iter().map(|p| (*p).to_owned()).collect();
            instruments_in_list(&payload, &patterns)
                .unwrap()
                .unwrap()
                .into_iter()
                .map(|id| id.as_str().to_owned())
                .collect::<Vec<_>>()
        };
        // A renamed venue's markets are named as consumers name them.
        assert_eq!(
            named(&["md.*.*.*"]),
            ["BINANCE.BTCUSDTP", "BINANCE.ETHUSDTP", "KURU1.MONUSDC"]
        );
        assert_eq!(named(&["md.binance.btcusdtp.*"]), ["BINANCE.BTCUSDTP"]);
        assert_eq!(named(&["md.*.*.proposed"]), ["KURU1.MONUSDC"]);
        assert!(named(&["md.okx.*.*"]).is_empty());
    }

    #[test]
    fn a_market_data_consumer_reads_a_list_as_a_heartbeat() {
        let payload = encode_instrument_list(&[market("md.okx.btcusdt.default", "OKX", "BTCUSDT")]);
        assert!(parse_market_data_envelope(&payload).unwrap().is_none());
        assert!(
            crate::live_consume::envelope_instrument(&payload)
                .unwrap()
                .is_none()
        );
        // And a bare heartbeat is no list.
        assert!(
            instruments_in_list(br#"{"packet_type":"Heartbeat"}"#, &["md.>".to_owned()])
                .unwrap()
                .is_none()
        );
        assert!(instruments_in_list(b"not json", &[]).is_err());
    }
}
