//! The venue's refusals as monte reject reasons.
//!
//! A refused order is a Move abort: a code that is only meaningful with the
//! module that raised it. The contract publishes no names for its codes, and
//! the table commented out in the venue's TypeScript SDK numbers an earlier
//! package differently, so each code below was established against the
//! package at version 2: by reading the condition that guards the abort in
//! the module's bytecode, and, where marked "simulated", by a mainnet
//! transaction simulation that raised it (see the venue's order entry page).
//! A code not listed is reported as [`RejectReason::Reverted`] with its
//! location, never guessed at.

use super::contracts::Deployment;
use monte_execution::RejectReason;
use crate::sui::exec::{ExecutionFailure, MoveAbort};
use std::str::FromStr;

fn from_the_venue(deployment: &Deployment, abort: &MoveAbort) -> bool {
    abort
        .package
        .as_deref()
        .and_then(|package| crate::sui::exec::Address::from_str(package).ok())
        .is_some_and(|package| {
            package == deployment.call_package || package == deployment.type_package
        })
}

/// What a failed transaction says about the order it carried.
pub fn reject_reason(deployment: &Deployment, failure: &ExecutionFailure) -> RejectReason {
    let text = failure.to_string();
    let Some(abort) = &failure.abort else {
        return match failure.kind.as_str() {
            // Shared-object congestion: the network took nothing. Back off
            // as for a rate limit.
            "EXECUTION_CANCELED_DUE_TO_CONSENSUS_OBJECT_CONGESTION" => {
                RejectReason::RateLimited(text)
            }
            // Past its last epoch before it ran: it never will.
            "TRANSACTION_EXPIRED" => RejectReason::NotSent(text),
            _ => RejectReason::VenueError(text),
        };
    };
    if !from_the_venue(deployment, abort) {
        return RejectReason::Reverted(text);
    }
    let with = |meaning: &str| format!("{meaning} ({text})");
    match (abort.module.as_deref().unwrap_or_default(), abort.code) {
        // place_limit_order and execute_limit_order.
        // Simulated: a post-only order that would fill.
        ("clearing_house", 47) => {
            RejectReason::PostOnlyWouldCross(with("post-only order would cross"))
        }
        // Simulated: `price % tick_size != 0`.
        ("clearing_house", 20) => RejectReason::InvalidPrice(with("price is off the tick")),
        // `price == 0 || price >= 2^63`.
        ("clearing_house", 3900) => RejectReason::InvalidPrice(with("price is out of range")),
        // Simulated: `size % lot_size != 0`.
        ("clearing_house", 19) => RejectReason::InvalidSize(with("size is off the lot")),
        // `size == 0`, after a reduce-only order is clipped to the position.
        ("clearing_house", 1) => RejectReason::InvalidSize(with("size is zero")),
        // Simulated: size at the mark price is under `min_order_usd_value`.
        ("clearing_house", 3) => {
            RejectReason::BelowMinimumValue(with("order is under the minimum value"))
        }
        // Simulated: the expiration is not after the clock.
        ("clearing_house", 14) => RejectReason::InvalidOrder(with("order has already expired")),
        // `order_type >= 4`.
        ("clearing_house", 44) => RejectReason::InvalidOrder(with("unknown order type")),
        // An empty cancel list; a session that placed and filled nothing.
        ("clearing_house", 6) => RejectReason::InvalidOrder(with("nothing to cancel")),
        ("clearing_house", 11) => RejectReason::InvalidOrder(with("session did nothing")),
        // `pending_order_count > max_pending_orders` once the session's
        // orders are counted.
        ("clearing_house", 37) => RejectReason::NoFreeSlot(with("too many resting orders")),
        // A fill-or-kill order with a remainder.
        ("clearing_house", 46) => {
            RejectReason::VenueError(with("fill-or-kill order did not fill completely"))
        }
        // The clearing house expects another package version: the venue was
        // upgraded and calls must target the new package.
        ("clearing_house", 10) => RejectReason::VenueError(with("package version mismatch")),
        ("clearing_house", 32) => RejectReason::VenueError(with("market is paused")),
        ("clearing_house", 35) => RejectReason::VenueError(with("market is closed")),
        // Simulated: raised in `end_session_` when the collateral the
        // session's orders need as margin exceeds the account's collateral
        // balance (with `allocate_missing_margin` set, the session tries to
        // move it from the account to the position).
        ("clearing_house", 30) => RejectReason::VenueError(with(
            "insufficient account collateral for the margin these orders need",
        )),
        // The capability is not valid for the account: wrong account, or an
        // agent capability the owner revoked.
        ("account", 4000) => {
            RejectReason::VenueError(with("capability does not authorize this account"))
        }
        // A cancel naming an order another account rests.
        ("orderbook", 3000) => RejectReason::InvalidOrder(with("order belongs to another account")),
        // A gas price above the reference on a market that sets no priority
        // taker fee.
        ("market", 1004) => RejectReason::VenueError(with("market takes no priority gas price")),
        _ => RejectReason::Reverted(text),
    }
}

/// Whether `failure` is an IOC that missed: a session that placed and filled
/// nothing aborts as it ends, and a fill-or-kill order aborts when it cannot
/// fill in full.
pub fn is_missed_ioc(deployment: &Deployment, failure: &ExecutionFailure) -> bool {
    failure.abort.as_ref().is_some_and(|abort| {
        from_the_venue(deployment, abort)
            && abort.module.as_deref() == Some("clearing_house")
            && matches!(abort.code, 11 | 46)
    })
}

/// Whether `failure` is `cancel_orders` finding an order gone.
///
/// The order book is an ordered map in a package of its own, and removing a
/// key it does not hold aborts there, not in the venue's modules.
///
/// The package, module, and function are matched; the code is not. It is a
/// "clever error" that encodes a source line of the map's package, so it
/// changes whenever that package does. The caller must also check that the
/// failed command is the `cancel_orders` call, where removing the order is
/// the map's only use.
pub fn is_missing_order(failure: &ExecutionFailure) -> bool {
    failure.abort.as_ref().is_some_and(|abort| {
        abort.module.as_deref() == Some(MISSING_ORDER_MODULE)
            && abort.function.as_deref() == Some(MISSING_ORDER_FUNCTION)
            && abort
                .package
                .as_deref()
                .and_then(|package| crate::sui::exec::Address::from_str(package).ok())
                == Some(MISSING_ORDER_PACKAGE)
    })
}

/// Whether `failure` is Sui's dynamic field lookup finding no field
/// (`0x2::dynamic_field`, code 1).
///
/// Simulated on mainnet (2026-12-09): `start_session` with an agent
/// capability, in a market where the account had no position, aborted in
/// `0x2::dynamic_field::borrow_child_object_mut` with code 1 at the
/// `start_session` command; the same capability in the market where the
/// account trades went on to `end_session_`. The caller must check that the
/// failed command is `start_session`: raised anywhere else, the abort means
/// something else.
pub fn is_missing_position(failure: &ExecutionFailure) -> bool {
    failure.abort.as_ref().is_some_and(|abort| {
        abort.code == 1
            && abort.module.as_deref() == Some("dynamic_field")
            && abort
                .package
                .as_deref()
                .and_then(|package| crate::sui::exec::Address::from_str(package).ok())
                == Some(crate::sui::exec::Address::from_static("0x2"))
    })
}

/// Simulated on mainnet (2026-12-09): `cancel_orders` of an order ID that
/// does not rest aborted in `ordered_map::remove_from_leaf` of this package
/// with [`MISSING_ORDER_CODE`].
pub const MISSING_ORDER_PACKAGE: crate::sui::exec::Address = crate::sui::exec::Address::from_static(
    "0xf453864f39b7c6122551f665d4fe961b8625853cf89bcae55be4b3b99e848126",
);
pub const MISSING_ORDER_MODULE: &str = "ordered_map";
pub const MISSING_ORDER_FUNCTION: &str = "remove_from_leaf";
pub const MISSING_ORDER_CODE: u64 = 13_871_372_386_022_129_668;

#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    pub(crate) fn abort(
        deployment: &Deployment,
        module: &str,
        function: &str,
        code: u64,
    ) -> ExecutionFailure {
        ExecutionFailure {
            kind: "MOVE_ABORT".to_owned(),
            description: None,
            command: Some(4),
            abort: Some(MoveAbort {
                code,
                package: Some(deployment.call_package.to_string()),
                module: Some(module.to_owned()),
                function: Some(function.to_owned()),
                instruction: Some(1),
            }),
        }
    }

    /// A dynamic field lookup finding nothing, as simulated at
    /// `start_session` for an account with no position in the market.
    pub(crate) fn missing_position() -> ExecutionFailure {
        ExecutionFailure {
            kind: "MOVE_ABORT".to_owned(),
            description: None,
            command: Some(1),
            abort: Some(MoveAbort {
                code: 1,
                package: Some(format!("0x{}02", "0".repeat(62))),
                module: Some("dynamic_field".to_owned()),
                function: Some("borrow_child_object_mut".to_owned()),
                instruction: Some(0),
            }),
        }
    }

    /// `cancel_orders` finding its order gone, as simulated.
    pub(crate) fn missing_order() -> ExecutionFailure {
        ExecutionFailure {
            kind: "MOVE_ABORT".to_owned(),
            description: None,
            command: Some(1),
            abort: Some(MoveAbort {
                code: MISSING_ORDER_CODE,
                package: Some(MISSING_ORDER_PACKAGE.to_string()),
                module: Some(MISSING_ORDER_MODULE.to_owned()),
                function: Some(MISSING_ORDER_FUNCTION.to_owned()),
                instruction: Some(42),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{abort, missing_order, missing_position};
    use super::*;
    use monte_execution::RejectKind;

    #[test]
    fn each_established_abort_has_its_own_reason() {
        let deployment = Deployment::mainnet();
        let reason = |module: &str, code: u64| {
            reject_reason(&deployment, &abort(&deployment, module, "f", code))
        };
        assert!(matches!(
            reason("clearing_house", 47),
            RejectReason::PostOnlyWouldCross(_)
        ));
        assert!(matches!(
            reason("clearing_house", 20),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            reason("clearing_house", 3900),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            reason("clearing_house", 19),
            RejectReason::InvalidSize(_)
        ));
        assert!(matches!(
            reason("clearing_house", 1),
            RejectReason::InvalidSize(_)
        ));
        assert!(matches!(
            reason("clearing_house", 3),
            RejectReason::BelowMinimumValue(_)
        ));
        assert!(matches!(
            reason("clearing_house", 14),
            RejectReason::InvalidOrder(_)
        ));
        assert!(matches!(
            reason("clearing_house", 37),
            RejectReason::NoFreeSlot(_)
        ));
        assert!(matches!(
            reason("account", 4000),
            RejectReason::VenueError(_)
        ));
        assert!(matches!(
            reason("orderbook", 3000),
            RejectReason::InvalidOrder(_)
        ));
        let margin = reason("clearing_house", 30);
        assert!(
            matches!(&margin, RejectReason::VenueError(text) if text.contains("insufficient account collateral")),
            "{margin:?}"
        );
        assert_eq!(margin.kind(), RejectKind::Unexpected);
    }

    #[test]
    fn a_missing_position_is_matched_by_package_module_and_code() {
        assert!(is_missing_position(&missing_position()));
        // Alone, without the command check, it is not a venue code.
        assert!(matches!(
            reject_reason(&Deployment::mainnet(), &missing_position()),
            RejectReason::Reverted(_)
        ));
        let mut other_code = missing_position();
        other_code.abort.as_mut().unwrap().code = 2;
        assert!(!is_missing_position(&other_code));
        let mut other_package = missing_position();
        other_package.abort.as_mut().unwrap().package = Some(format!("0x{}", "77".repeat(32)));
        assert!(!is_missing_position(&other_package));
        assert!(!is_missing_position(&missing_order()));
    }

    #[test]
    fn a_missing_order_is_matched_by_package_module_and_function() {
        assert!(is_missing_order(&missing_order()));
        // The code changes with the map's package, so it is not matched.
        let mut other_code = missing_order();
        other_code.abort.as_mut().unwrap().code = 1;
        assert!(is_missing_order(&other_code));
        let mut other_function = missing_order();
        other_function.abort.as_mut().unwrap().function = Some("borrow".to_owned());
        assert!(!is_missing_order(&other_function));
        let mut other_package = missing_order();
        other_package.abort.as_mut().unwrap().package = Some(format!("0x{}", "77".repeat(32)));
        assert!(!is_missing_order(&other_package));
        let mut other_module = missing_order();
        other_module.abort.as_mut().unwrap().module = Some("orderbook".to_owned());
        assert!(!is_missing_order(&other_module));
    }

    #[test]
    fn a_crossing_post_only_order_is_an_expected_reject() {
        let deployment = Deployment::mainnet();
        let reason = reject_reason(
            &deployment,
            &abort(&deployment, "clearing_house", "execute_limit_order", 47),
        );
        assert_eq!(reason.kind(), RejectKind::Expected);
        assert_eq!(reason.code(), "post_only_would_cross");
        // The venue's own location stays in the text for the logs.
        assert!(reason.message().contains("MOVE_ABORT 47"), "{reason}");
        assert!(
            reason
                .message()
                .contains("clearing_house::execute_limit_order"),
            "{reason}"
        );
    }

    #[test]
    fn a_code_means_nothing_without_its_module() {
        let deployment = Deployment::mainnet();
        // 47 is post-only only in clearing_house.
        assert!(matches!(
            reject_reason(&deployment, &abort(&deployment, "orderbook", "f", 47)),
            RejectReason::Reverted(_)
        ));
        // And only in the venue's package.
        let mut elsewhere = abort(&deployment, "clearing_house", "f", 47);
        elsewhere.abort.as_mut().unwrap().package = Some(format!("0x{}", "77".repeat(32)));
        assert!(matches!(
            reject_reason(&deployment, &elsewhere),
            RejectReason::Reverted(_)
        ));
    }

    #[test]
    fn an_unknown_code_is_reported_not_guessed() {
        let deployment = Deployment::mainnet();
        let reason = reject_reason(
            &deployment,
            &abort(&deployment, "clearing_house", "end_session_", 39),
        );
        assert!(matches!(reason, RejectReason::Reverted(_)));
        assert_eq!(reason.kind(), RejectKind::Unexpected);
        assert!(reason.message().contains("39"), "{reason}");
    }

    #[test]
    fn failures_that_are_not_aborts_keep_their_kind() {
        let deployment = Deployment::mainnet();
        let failure = |kind: &str| ExecutionFailure {
            kind: kind.to_owned(),
            ..ExecutionFailure::default()
        };
        assert!(matches!(
            reject_reason(
                &deployment,
                &failure("EXECUTION_CANCELED_DUE_TO_CONSENSUS_OBJECT_CONGESTION")
            ),
            RejectReason::RateLimited(_)
        ));
        assert_eq!(
            reject_reason(&deployment, &failure("TRANSACTION_EXPIRED")).kind(),
            RejectKind::UnknownOutcome
        );
        assert_eq!(
            reject_reason(&deployment, &failure("INSUFFICIENT_GAS")),
            RejectReason::VenueError("INSUFFICIENT_GAS".to_owned())
        );
    }
}
