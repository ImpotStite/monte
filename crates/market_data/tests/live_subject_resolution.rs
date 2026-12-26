use monte_core::InstrumentId;
use monte_market_data::live_consume::{FeedSubjectOverride, SubjectCheckPolicy, resolve_subjects};
use std::collections::BTreeMap;

#[test]
fn an_override_cannot_put_a_wildcard_in_the_concrete_subject_map() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    let policy = SubjectCheckPolicy::signal_runner();
    let wildcard = String::from("md.binance.btcusdt.*");
    let resolve = |overrides: &BTreeMap<_, _>, configured: &[String]| {
        resolve_subjects(
            std::slice::from_ref(&id),
            Default::default(),
            overrides,
            configured,
            policy,
            "no feeds",
        )
    };
    assert!(resolve(&BTreeMap::new(), std::slice::from_ref(&wildcard)).is_err());
    let feed = FeedSubjectOverride {
        channel: None,
        subject: Some(wildcard),
    };
    let result = resolve(&BTreeMap::from([(id.clone(), feed)]), &[]);
    assert!(
        result.is_err(),
        "resolved an ambiguous override as {result:?}"
    );
}

#[test]
fn conflicting_or_invalid_channel_overrides_are_rejected() {
    let id = InstrumentId::from("BINANCE.BTCUSDT");
    let policy = SubjectCheckPolicy::signal_runner();
    for bad in [
        FeedSubjectOverride {
            channel: Some("bbo".to_owned()),
            subject: Some("md.binance.btcusdt.bbo".to_owned()),
        },
        FeedSubjectOverride {
            channel: Some("BAD_CHAN".to_owned()),
            subject: None,
        },
        FeedSubjectOverride {
            channel: None,
            subject: Some("md.binance.btcusdt.>".to_owned()),
        },
    ] {
        let overrides = BTreeMap::from([(id.clone(), bad)]);
        assert!(
            resolve_subjects(
                std::slice::from_ref(&id),
                Default::default(),
                &overrides,
                &[],
                policy,
                "no feeds",
            )
            .is_err()
        );
    }
}
