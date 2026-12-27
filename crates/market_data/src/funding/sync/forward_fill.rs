//! Tell a QFEX rate carried through missing hours from one that repeats.
//!
//! QFEX fills an hour that has no rate with the preceding one in the requested
//! window. It also rounds rates, so real ones often repeat. A request for a
//! single hour has nothing to carry forward and returns no rows if that hour
//! has no rate of its own.
use super::*;

/// Days in `from..to` with a carried rate, which would charge a position
/// repeatedly. `has_rate` tells whether the venue has a rate for one hour.
///
/// Asks for one hour at a time, because QFEX blocks an address that sends
/// requests much faster.
pub(super) async fn carried_days<F: Future<Output = Result<bool>>>(
    rows: &[Settlement],
    from: u64,
    to: u64,
    has_rate: impl Fn(u64) -> F,
) -> Result<BTreeSet<u64>> {
    let mut carried = BTreeSet::new();
    for pair in rows.windows(2) {
        let hour = pair[1].timestamp_ns;
        let day = hour / DAY * DAY;
        if (from..to).contains(&hour)
            && pair[0].funding_rate != 0.
            && pair[0].funding_rate == pair[1].funding_rate
            && !carried.contains(&day)
            && !has_rate(hour).await?
        {
            carried.insert(day);
        }
    }
    Ok(carried)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[tokio::test]
    async fn only_days_with_a_carried_rate_are_withheld() {
        // Day 1 repeats a real rate, and zero rates. Day 2 repeats a real rate
        // in hour 1 and a carried one in hours 2 and 3. Day 3 is out of range.
        let rates = [
            (DAY, 1e-5),
            (DAY + HOUR, 1e-5),
            (DAY + 2 * HOUR, 0.),
            (DAY + 3 * HOUR, 0.),
            (2 * DAY, 2e-5),
            (2 * DAY + HOUR, 2e-5),
            (2 * DAY + 2 * HOUR, 2e-5),
            (2 * DAY + 3 * HOUR, 2e-5),
            (3 * DAY, 2e-5),
        ];
        let rows = rates.map(|(timestamp_ns, funding_rate)| Settlement {
            timestamp_ns,
            funding_rate,
            reference_price: None,
        });
        let asked = RefCell::new(BTreeSet::new());
        let days = carried_days(&rows, DAY, 3 * DAY, |hour| {
            asked.borrow_mut().insert(hour);
            async move { Ok(hour < 2 * DAY + 2 * HOUR) }
        })
        .await
        .unwrap();
        assert_eq!(days, BTreeSet::from([2 * DAY]));
        // One carried hour settles the day.
        assert_eq!(
            asked.into_inner(),
            BTreeSet::from([DAY + HOUR, 2 * DAY + HOUR, 2 * DAY + 2 * HOUR])
        );
        // A failed request must not pass for a real rate.
        let failed = carried_days(&rows, DAY, 3 * DAY, |_| async { bail!("unavailable") }).await;
        assert!(failed.is_err());
    }
}
