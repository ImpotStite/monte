//! Directional projection of same-packet matches. Both arrival orders
//! publish immediately and revise only the affected transitions on a match.
use super::super::passive_flow::PendingLevels;
use super::{Level, OfiComponent, OfiDelta, apply_power};

#[derive(Clone, Copy, Debug)]
pub(super) struct Removal {
    pub level: Level,
    pub before: f64,
    pub qty: f64,
    pub signed: f64,
    pub wipe: bool,
}

impl Removal {
    pub(super) fn selected(self, component: OfiComponent) -> f64 {
        match component {
            OfiComponent::Net | OfiComponent::Cancel => self.signed,
            OfiComponent::QueueCancel if !self.wipe => self.signed,
            OfiComponent::RepriceCancel if self.wipe => self.signed,
            _ => 0.,
        }
    }
}

#[derive(Clone, Debug)]
struct Transition {
    // Includes additions for net. Keep the original denominator even if
    // subsequent callbacks change the depth or the rank of this price.
    raw: f64,
    denom: f64,
    fixed: f64,
    outstanding: usize,
}

impl Transition {
    fn value(&self, power: f64) -> f64 {
        if self.denom <= 0. {
            return 0.;
        }
        apply_power(self.raw / self.denom, power)
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct Packet {
    transitions: Vec<Transition>,
    books: PendingLevels<Contribution>,
    trades: PendingLevels<Contribution>,
}

#[derive(Clone, Debug, Default)]
struct Contribution {
    transition: usize,
    signed: f64,
}

fn match_levels(
    pending: &mut PendingLevels<Contribution>,
    level: Level,
    transitions: &mut [Transition],
    qty: &mut f64,
    before_qty: f64,
    power: f64,
) -> f64 {
    let mut correction = 0.;
    pending.consume(level, qty, before_qty, |part, original, remaining| {
        let event = &mut transitions[part.transition];
        let before = event.value(power);
        let amount = part.signed * ((original - remaining) / original);
        event.raw -= amount;
        part.signed -= amount;
        if remaining == 0. && amount != 0. {
            event.outstanding -= 1;
            if event.outstanding == 0 {
                // Even a rounding residue counts as an event at power=0.
                event.raw = event.fixed;
            }
        }
        correction += event.value(power) - before;
    });
    correction
}

impl Packet {
    pub(super) fn clear(&mut self) {
        self.transitions.clear();
        self.books.clear();
        self.trades.clear();
    }

    pub(super) fn book(
        &mut self,
        removals: &[Removal],
        component: OfiComponent,
        delta: OfiDelta,
        denom: f64,
        power: f64,
        paired: Option<Level>,
    ) -> f64 {
        let fixed = if component == OfiComponent::Net {
            delta.add()
        } else {
            0.
        };
        let mut event = Transition {
            raw: delta.raw(component),
            fixed,
            denom,
            outstanding: 0,
        };
        let mut correction = 0.;
        for &removal in removals {
            let mut qty = removal.qty;
            let linked = Some(removal.level) == paired;
            let mut signed = removal.selected(component);
            if !linked && !self.trades.is_empty() {
                correction += match_levels(
                    &mut self.trades,
                    removal.level,
                    &mut self.transitions,
                    &mut qty,
                    removal.before,
                    power,
                );
                let residual = signed * (qty / removal.qty);
                event.raw -= signed - residual;
                signed = residual;
            }
            if qty == 0. {
                continue;
            }
            event.outstanding += usize::from(signed != 0.);
            self.books.push(
                removal.level,
                linked,
                removal.before,
                qty,
                Contribution {
                    transition: self.transitions.len(),
                    signed,
                },
            );
        }
        if event.outstanding == 0 {
            event.raw = fixed;
        }
        let value = event.value(power);
        self.transitions.push(event);
        correction + value
    }

    pub(super) fn match_book(&mut self, level: Level, qty: &mut f64, power: f64) -> f64 {
        match_levels(
            &mut self.books,
            level,
            &mut self.transitions,
            qty,
            0.,
            power,
        )
    }

    pub(super) fn provisional(
        &mut self,
        level: Level,
        qty: f64,
        signed: f64,
        denom: f64,
        power: f64,
    ) -> f64 {
        let event = Transition {
            raw: signed,
            fixed: 0.,
            denom,
            outstanding: usize::from(signed != 0.),
        };
        let value = event.value(power);
        self.trades.push(
            level,
            false,
            qty,
            qty,
            Contribution {
                transition: self.transitions.len(),
                signed,
            },
        );
        self.transitions.push(event);
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::Side;
    use proptest::prelude::*;
    use rustc_hash::FxHashMap;
    use std::collections::VecDeque;

    proptest! {
        // Compare lazy indexing and direct paired fills against eager per-price
        // queues, including partial matches, new entries after a drain and resets.
        #[test]
        fn matching_preserves_queue_order(
            operations in prop::collection::vec((0u8..12, 0u8..4, 1u8..8), 1..128)
        ) {
            let mut pending = PendingLevels::default();
            let mut events = Vec::new();
            let mut expected = FxHashMap::<Level, VecDeque<(usize, f64)>>::default();
            for (op, price, size) in operations {
                let level = Level::new(Side::Sell, f64::from(price) + 1.);
                let mut qty = f64::from(size);
                if op == 0 {
                    pending.clear();
                    events.clear();
                    expected.clear();
                } else if op <= 6 {
                    let linked = op >= 5;
                    let index = events.len();
                    let queue = expected.entry(level).or_default();
                    if linked {
                        queue.push_front((index, qty));
                    } else {
                        queue.push_back((index, qty));
                    }
                    // A distinct weight makes the order of consumption observable.
                    let signed = qty * (index + 1) as f64;
                    events.push(Transition { raw: signed, fixed: 0., denom: 1., outstanding: 1 });
                    pending.push(level, linked, qty, qty, Contribution { transition: index, signed });
                } else {
                    let mut remaining = qty;
                    let mut correction = 0.;
                    let queue = expected.entry(level).or_default();
                    while remaining > 0. {
                        let Some((index, available)) = queue.front_mut() else { break; };
                        let matched = remaining.min(*available);
                        correction -= matched * (*index + 1) as f64;
                        remaining -= matched;
                        *available -= matched;
                        if *available == 0. { queue.pop_front(); }
                    }
                    let actual = match_levels(&mut pending, level, &mut events, &mut qty, 0., 1.);
                    prop_assert_eq!(qty, remaining);
                    prop_assert!((actual - correction).abs() < 1e-9);
                }
            }
        }
    }
}
