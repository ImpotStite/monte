//! The venue's Move calls, built natively.
//!
//! The function signatures are the ones the chain reports for the package at
//! version 2 (GraphQL `package.module.functions`, read 2026-12-09), and the
//! command sequence is the one a market maker's own mainnet transactions
//! use. In Move terms, with `C` the collateral coin and `R` the capability's
//! role:
//!
//! ```text
//! clearing_house::try_cancel_orders<C, R>(&mut ClearingHouse<C>, &AuthorityCap<ACCOUNT, R>, &Account<C>, &vector<u128>): vector<bool>
//! clearing_house::cancel_orders<C, R>(&mut ClearingHouse<C>, &AuthorityCap<ACCOUNT, R>, &Account<C>, vector<u128>)
//! clearing_house::start_session<C, R>(ClearingHouse<C>, &AuthorityCap<ACCOUNT, R>, &mut Account<C>, &PriceFeedStorage, &PriceFeedStorage, Option<IntegratorInfo>, &Clock, &TxContext): SessionHotPotato<C>
//! clearing_house::place_limit_order<C>(&mut SessionHotPotato<C>, side: bool, size: u64, price: u64, order_type: u64, client_order_id: Option<u64>, reduce_only: bool, expiration_timestamp_ms: Option<u64>): Option<u128>
//! clearing_house::end_session<C, R>(SessionHotPotato<C>, &AuthorityCap<ACCOUNT, R>, &mut Account<C>, bool, bool): (ClearingHouse<C>, SessionSummary)
//! clearing_house::share<C>(ClearingHouse<C>)
//! ```
//!
//! `start_session` takes the shared clearing house by value and
//! `end_session` hands it back, so a transaction that places orders must end
//! by sharing it again. Parameter names are ours: the chain publishes types
//! only. `side`, `size`, and `price` were told apart from the bytecode
//! (`price % tick_size`, `size % lot_size`) and from the events of the
//! transactions read.
//!
//! No oracle update travels with an order. The price feeds are shared
//! objects a keeper writes; the session reads them and refuses a price older
//! than the market's tolerance.

use super::contracts::{BuilderCode, Deployment, Market, TradingAccount};
use crate::sui::exec::ptb::nested;
use crate::sui::exec::{Address, Argument, MoveTarget, Ptb, PtbError, SharedObject, TypeTag};
use monte_core::Side;

/// The Sui clock, a shared object at a fixed address.
const CLOCK: SharedObject = SharedObject {
    id: Address::from_static("0x6"),
    initial_shared_version: 1,
};

/// The venue's order types, by the number `place_limit_order` takes. Read
/// from `execute_limit_order`'s bytecode: a type of 4 or more aborts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VenueOrderType {
    /// Fill what crosses and rest the remainder.
    Standard,
    /// Abort unless the whole order fills at once.
    FillOrKill,
    /// Abort if any of the order would fill: it only ever rests.
    PostOnly,
    /// Fill what crosses and drop the remainder.
    ImmediateOrCancel,
}

impl VenueOrderType {
    pub fn code(self) -> u64 {
        match self {
            Self::Standard => 0,
            Self::FillOrKill => 1,
            Self::PostOnly => 2,
            Self::ImmediateOrCancel => 3,
        }
    }
}

/// One limit order in raw units, already on the market's grid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LimitOrder {
    pub side: Side,
    pub size: u64,
    pub price: u64,
    pub order_type: VenueOrderType,
    /// The venue's client order ID: echoed in the order's events.
    pub client_order_id: Option<u64>,
    pub reduce_only: bool,
    /// When the order stops being matchable, in milliseconds since the Unix
    /// epoch. The contract refuses one that is not after the clock.
    pub expiration_timestamp_ms: Option<u64>,
}

/// One market order in raw units, already on the market's lot grid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarketOrder {
    pub side: Side,
    pub size: u64,
    pub reduce_only: bool,
}

/// An order placed inside a clearing-house session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionOrder {
    Limit(LimitOrder),
    Market(MarketOrder),
}

/// How a session settles the position's collateral when it ends
/// (`end_session`'s two flags, read from `end_session_`'s bytecode).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionEnd {
    /// Move collateral from the account to the position when the session
    /// leaves it under its initial margin requirement. Without it such a
    /// session aborts.
    pub allocate_missing_margin: bool,
    /// Move the position's free collateral back to the account.
    pub deallocate_free_collateral: bool,
}

impl Default for SessionEnd {
    /// What the market makers read on mainnet send: top the position up as
    /// needed, and leave its free collateral where it is.
    fn default() -> Self {
        Self {
            allocate_missing_margin: true,
            deallocate_free_collateral: false,
        }
    }
}

/// The venue's side flag: `true` is an ask.
fn is_ask(side: Side) -> bool {
    side == Side::Sell
}

/// The objects every call names, as transaction inputs.
struct Inputs {
    clearing_house: Argument,
    capability: Argument,
    account: Argument,
}

fn inputs(
    ptb: &mut Ptb,
    market: &Market,
    account: &TradingAccount,
    account_mutable: bool,
) -> Result<Inputs, PtbError> {
    Ok(Inputs {
        clearing_house: ptb.shared(market.clearing_house, true)?,
        // A party object is named like a shared one, and only ever read.
        capability: ptb.shared(account.capability, false)?,
        account: ptb.shared(account.account, account_mutable)?,
    })
}

fn account_type_arguments(
    market: &Market,
    deployment: &Deployment,
    account: &TradingAccount,
) -> Vec<TypeTag> {
    vec![
        market.collateral.clone(),
        deployment.role_type(account.role),
    ]
}

fn target(deployment: &Deployment, function: &str) -> MoveTarget {
    MoveTarget::new(deployment.call_package, "clearing_house", function)
}

/// Whether a cancel may find its order already gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelMode {
    /// `try_cancel_orders`: an order no longer resting is skipped, and the
    /// rest of the transaction runs.
    SkipMissing,
    /// `cancel_orders`: an order no longer resting aborts the transaction,
    /// so what follows the cancel happens only if the cancel did.
    AbortOnMissing,
}

/// Cancel the account's resting orders in `market`. Returns the cancel
/// call's command index, or `None` for no orders, where nothing is added:
/// the contract aborts on an empty list.
pub fn cancel_orders(
    ptb: &mut Ptb,
    deployment: &Deployment,
    market: &Market,
    account: &TradingAccount,
    order_ids: &[u128],
    mode: CancelMode,
) -> Result<Option<u16>, PtbError> {
    if order_ids.is_empty() {
        return Ok(None);
    }
    let objects = inputs(ptb, market, account, false)?;
    let ids = order_ids
        .iter()
        .map(|order_id| ptb.pure(order_id))
        .collect::<Result<Vec<_>, _>>()?;
    let ids = ptb.make_move_vec(Some(TypeTag::U128), ids)?;
    let function = match mode {
        CancelMode::SkipMissing => "try_cancel_orders",
        CancelMode::AbortOnMissing => "cancel_orders",
    };
    let call = ptb.move_call(
        &target(deployment, function),
        account_type_arguments(market, deployment, account),
        vec![
            objects.clearing_house,
            objects.capability,
            objects.account,
            ids,
        ],
    )?;
    Ok(Some(command_index(call)))
}

/// Initialize an empty position for `account` in `market`
/// (`clearing_house::create_market_position<C, R>`). Required before the first
/// `start_session` if the account has never held a position in `market`.
pub fn create_market_position(
    ptb: &mut Ptb,
    deployment: &Deployment,
    market: &Market,
    account: &TradingAccount,
) -> Result<u16, PtbError> {
    let objects = inputs(ptb, market, account, false)?;
    let call = ptb.move_call(
        &target(deployment, "create_market_position"),
        account_type_arguments(market, deployment, account),
        vec![objects.clearing_house, objects.capability, objects.account],
    )?;
    Ok(command_index(call))
}

/// Update the account's target initial margin ratio for `market`
/// (`clearing_house::set_position_initial_margin_ratio<C, R>`), where
/// `margin_ratio_18d` is a little-endian unsigned 18-decimal `u256`
/// (`1 / leverage * 1e18`).
pub fn set_position_initial_margin_ratio(
    ptb: &mut Ptb,
    deployment: &Deployment,
    market: &Market,
    account: &TradingAccount,
    margin_ratio_18d: [u8; 32],
) -> Result<u16, PtbError> {
    let objects = inputs(ptb, market, account, false)?;
    let ratio = ptb.pure(&margin_ratio_18d)?;
    let call = ptb.move_call(
        &target(deployment, "set_position_initial_margin_ratio"),
        account_type_arguments(market, deployment, account),
        vec![
            objects.clearing_house,
            objects.capability,
            objects.account,
            ratio,
        ],
    )?;
    Ok(command_index(call))
}

/// Converts a positive leverage multiple (e.g. `5.0` for 5x) to the 18-decimal
/// unsigned little-endian `u256` initial margin ratio expected by
/// `set_position_initial_margin_ratio`.
pub fn leverage_to_margin_ratio_u256(leverage: f64) -> Result<[u8; 32], String> {
    if !leverage.is_finite() || leverage <= 0.0 {
        return Err(format!(
            "leverage must be finite and positive, got {leverage}"
        ));
    }
    let ratio = (1e18_f64 / leverage).round();
    if !ratio.is_finite() || ratio < 1.0 || ratio > u128::MAX as f64 {
        return Err(format!(
            "leverage {leverage} produces out-of-range margin ratio"
        ));
    }
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(&(ratio as u128).to_le_bytes());
    Ok(bytes)
}

/// Place limit orders in `market` in one session (no builder code). Returns
/// each order's `place_limit_order` command index, in order; nothing is added
/// for no orders, as a session with no activity aborts.
pub fn place_orders(
    ptb: &mut Ptb,
    deployment: &Deployment,
    market: &Market,
    account: &TradingAccount,
    orders: &[LimitOrder],
    end: SessionEnd,
) -> Result<Vec<u16>, PtbError> {
    let session_orders: Vec<SessionOrder> =
        orders.iter().copied().map(SessionOrder::Limit).collect();
    place_session_orders(ptb, deployment, market, account, &session_orders, end, None)
}

/// Place limit and/or market orders in `market` in one session, optionally
/// attaching a v3 global `BuilderCode` (`account::create_integrator_info`).
/// Returns each order's placement command index in order.
pub fn place_session_orders(
    ptb: &mut Ptb,
    deployment: &Deployment,
    market: &Market,
    account: &TradingAccount,
    orders: &[SessionOrder],
    end: SessionEnd,
    builder_code: Option<BuilderCode>,
) -> Result<Vec<u16>, PtbError> {
    if orders.is_empty() {
        return Ok(Vec::new());
    }
    let objects = inputs(ptb, market, account, true)?;
    let type_arguments = account_type_arguments(market, deployment, account);

    let integrator = match builder_code {
        None => ptb.move_call(
            &MoveTarget::new(Address::from_static("0x1"), "option", "none"),
            vec![deployment.integrator_info_type()],
            vec![],
        )?,
        Some(code) => {
            let id_arg = ptb.pure(&code.integrator_id)?;
            let fee_arg = ptb.pure(&code.integrator_fee_b9)?;
            let info = ptb.move_call(
                &MoveTarget::new(deployment.call_package, "account", "create_integrator_info"),
                vec![],
                vec![id_arg, fee_arg],
            )?;
            ptb.move_call(
                &MoveTarget::new(Address::from_static("0x1"), "option", "some"),
                vec![deployment.integrator_info_type()],
                vec![info],
            )?
        }
    };
    let base_price_feed = ptb.shared(market.base_price_feed, false)?;
    let collateral_price_feed = ptb.shared(market.collateral_price_feed, false)?;
    let clock = ptb.shared(CLOCK, false)?;
    let session = ptb.move_call(
        &target(deployment, "start_session"),
        type_arguments.clone(),
        vec![
            objects.clearing_house,
            objects.capability,
            objects.account,
            base_price_feed,
            collateral_price_feed,
            integrator,
            clock,
        ],
    )?;

    let mut commands = Vec::with_capacity(orders.len());
    for order in orders {
        let placed = match order {
            SessionOrder::Limit(order) => {
                let arguments = vec![
                    session,
                    ptb.pure(&is_ask(order.side))?,
                    ptb.pure(&order.size)?,
                    ptb.pure(&order.price)?,
                    ptb.pure(&order.order_type.code())?,
                    ptb.pure(&order.client_order_id)?,
                    ptb.pure(&order.reduce_only)?,
                    ptb.pure(&order.expiration_timestamp_ms)?,
                ];
                ptb.move_call(
                    &target(deployment, "place_limit_order"),
                    vec![market.collateral.clone()],
                    arguments,
                )?
            }
            SessionOrder::Market(order) => {
                let arguments = vec![
                    session,
                    ptb.pure(&is_ask(order.side))?,
                    ptb.pure(&order.size)?,
                    ptb.pure(&order.reduce_only)?,
                ];
                ptb.move_call(
                    &target(deployment, "place_market_order"),
                    vec![market.collateral.clone()],
                    arguments,
                )?
            }
        };
        commands.push(command_index(placed));
    }

    let allocate = ptb.pure(&end.allocate_missing_margin)?;
    let deallocate = ptb.pure(&end.deallocate_free_collateral)?;
    let ended = ptb.move_call(
        &target(deployment, "end_session"),
        type_arguments,
        vec![
            session,
            objects.capability,
            objects.account,
            allocate,
            deallocate,
        ],
    )?;
    // The clearing house came out of the session by value: share it again.
    // The session summary beside it is dropped.
    ptb.move_call(
        &target(deployment, "share"),
        vec![market.collateral.clone()],
        vec![nested(ended, 0)],
    )?;
    Ok(commands)
}

fn command_index(result: Argument) -> u16 {
    match result {
        Argument::Result(index) => index,
        other => unreachable!("a command's result is a Result, not {other:?}"),
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use crate::aftermath_perps::order_entry::contracts::CapabilityRole;
    use crate::aftermath_perps::order_entry::units::Grid;
    use std::str::FromStr;

    /// Objects with made-up IDs: no test names a real account or market.
    pub(crate) fn object(byte: u8, version: u64) -> SharedObject {
        SharedObject {
            id: Address::new([byte; 32]),
            initial_shared_version: version,
        }
    }

    pub(crate) fn market() -> Market {
        Market {
            clearing_house: object(0xc1, 101),
            base_price_feed: object(0xb1, 102),
            collateral_price_feed: object(0xb2, 103),
            collateral: TypeTag::from_str(&format!("0x{}::usdc::USDC", "dd".repeat(32))).unwrap(),
            grid: Grid {
                tick_size: 10_000,
                lot_size: 10_000,
            },
            min_order_usd_value: 1_000_000_000_000_000_000,
        }
    }

    pub(crate) fn account(role: CapabilityRole) -> TradingAccount {
        TradingAccount {
            account: object(0xa1, 201),
            capability: object(0xa2, 202),
            role,
            account_id: 7,
        }
    }

    pub(crate) fn post_only(side: Side, price: u64, size: u64, client_order_id: u64) -> LimitOrder {
        LimitOrder {
            side,
            size,
            price,
            order_type: VenueOrderType::PostOnly,
            client_order_id: Some(client_order_id),
            reduce_only: false,
            expiration_timestamp_ms: Some(1_796_792_597_381),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use crate::aftermath_perps::order_entry::contracts::CapabilityRole;
    use crate::sui::exec::ProgrammableTransaction;
    use crate::sui::exec::sui_sdk_types::{Command, Input, SharedInput};

    fn calls(programmable: &ProgrammableTransaction) -> Vec<String> {
        programmable
            .commands
            .iter()
            .map(|command| match command {
                Command::MoveCall(call) => format!("{}::{}", call.module, call.function),
                Command::MakeMoveVector(_) => "MakeMoveVec".to_owned(),
                other => format!("{other:?}"),
            })
            .collect()
    }

    fn move_call(
        programmable: &ProgrammableTransaction,
        index: usize,
    ) -> &crate::sui::exec::sui_sdk_types::MoveCall {
        match &programmable.commands[index] {
            Command::MoveCall(call) => call,
            other => panic!("command {index} is {other:?}"),
        }
    }

    fn pure<T: serde::Serialize>(value: &T) -> Input {
        Input::Pure(crate::sui::exec::bcs::to_bytes(value).unwrap())
    }

    fn shared(object: SharedObject, mutable: bool) -> Input {
        Input::Shared(SharedInput::new(
            object.id,
            object.initial_shared_version,
            mutable,
        ))
    }

    /// The sequence and arguments of a market maker's mainnet cancel-and-
    /// place, here with one cancel list and one order.
    #[test]
    fn a_cancel_and_place_is_one_transaction_in_the_venues_order() {
        let (deployment, market) = (Deployment::mainnet(), market());
        let account = account(CapabilityRole::Admin);
        let mut ptb = Ptb::new();
        let cancel = cancel_orders(
            &mut ptb,
            &deployment,
            &market,
            &account,
            &[11, 12],
            CancelMode::SkipMissing,
        )
        .unwrap();
        let order = post_only(Side::Sell, 1_355_620_000, 36_883_500_000, 77);
        let placed = place_orders(
            &mut ptb,
            &deployment,
            &market,
            &account,
            &[order],
            SessionEnd::default(),
        )
        .unwrap();
        let programmable = ptb.finish();

        assert_eq!(
            calls(&programmable),
            [
                "MakeMoveVec",
                "clearing_house::try_cancel_orders",
                "option::none",
                "clearing_house::start_session",
                "clearing_house::place_limit_order",
                "clearing_house::end_session",
                "clearing_house::share",
            ]
        );
        assert_eq!(cancel, Some(1));
        assert_eq!(placed, vec![4]);

        assert_eq!(
            programmable.inputs,
            vec![
                shared(market.clearing_house, true),
                shared(account.capability, false),
                // Read by the cancel, written by the session: one mutable input.
                shared(account.account, true),
                pure(&11u128),
                pure(&12u128),
                shared(market.base_price_feed, false),
                shared(market.collateral_price_feed, false),
                shared(CLOCK, false),
                pure(&true),
                pure(&36_883_500_000u64),
                pure(&1_355_620_000u64),
                pure(&2u64),
                pure(&Some(77u64)),
                pure(&false),
                pure(&Some(1_796_792_597_381u64)),
                pure(&true),
                pure(&false),
            ]
        );

        use Argument::{Input as In, NestedResult, Result as Res};
        let cancel_call = move_call(&programmable, 1);
        assert_eq!(cancel_call.package, deployment.call_package);
        assert_eq!(cancel_call.arguments, vec![In(0), In(1), In(2), Res(0)]);
        assert_eq!(
            cancel_call.type_arguments,
            vec![
                market.collateral.clone(),
                deployment.role_type(CapabilityRole::Admin)
            ]
        );
        let none = move_call(&programmable, 2);
        assert_eq!(none.package, Address::from_static("0x1"));
        assert_eq!(none.type_arguments, vec![deployment.integrator_info_type()]);
        assert_eq!(
            move_call(&programmable, 3).arguments,
            vec![In(0), In(1), In(2), In(5), In(6), Res(2), In(7)]
        );
        let place = move_call(&programmable, 4);
        assert_eq!(
            place.arguments,
            vec![Res(3), In(8), In(9), In(10), In(11), In(12), In(13), In(14)]
        );
        // The session's type is fixed by its collateral alone.
        assert_eq!(place.type_arguments, vec![market.collateral.clone()]);
        assert_eq!(
            move_call(&programmable, 5).arguments,
            vec![Res(3), In(1), In(2), In(15), In(16)]
        );
        assert_eq!(
            move_call(&programmable, 6).arguments,
            vec![NestedResult(5, 0)]
        );
    }

    #[test]
    fn several_orders_share_one_session() {
        let (deployment, market) = (Deployment::mainnet(), market());
        let account = account(CapabilityRole::Assistant);
        let mut ptb = Ptb::new();
        cancel_orders(
            &mut ptb,
            &deployment,
            &market,
            &account,
            &[11, 12, 13],
            CancelMode::AbortOnMissing,
        )
        .unwrap();
        let orders = [
            post_only(Side::Buy, 1_350_000_000, 10_000_000_000, 1),
            post_only(Side::Buy, 1_349_000_000, 20_000_000_000, 2),
            post_only(Side::Sell, 1_360_000_000, 10_000_000_000, 3),
        ];
        let placed = place_orders(
            &mut ptb,
            &deployment,
            &market,
            &account,
            &orders,
            SessionEnd::default(),
        )
        .unwrap();
        let programmable = ptb.finish();
        assert_eq!(
            calls(&programmable),
            [
                "MakeMoveVec",
                "clearing_house::cancel_orders",
                "option::none",
                "clearing_house::start_session",
                "clearing_house::place_limit_order",
                "clearing_house::place_limit_order",
                "clearing_house::place_limit_order",
                "clearing_house::end_session",
                "clearing_house::share",
            ]
        );
        assert_eq!(placed, vec![4, 5, 6]);
        // An agent's capability changes the role type argument, nothing else.
        assert_eq!(
            move_call(&programmable, 3).type_arguments[1],
            deployment.role_type(CapabilityRole::Assistant)
        );
        // A bid's side flag is false.
        let Argument::Input(side) = move_call(&programmable, 4).arguments[1] else {
            panic!("the side is an input");
        };
        assert_eq!(programmable.inputs[usize::from(side)], pure(&false));
    }

    #[test]
    fn a_cancel_alone_only_reads_the_account() {
        let (deployment, market) = (Deployment::mainnet(), market());
        let account = account(CapabilityRole::Admin);
        let mut ptb = Ptb::new();
        cancel_orders(
            &mut ptb,
            &deployment,
            &market,
            &account,
            &[11],
            CancelMode::SkipMissing,
        )
        .unwrap();
        let programmable = ptb.finish();
        assert_eq!(
            calls(&programmable),
            ["MakeMoveVec", "clearing_house::try_cancel_orders"]
        );
        assert_eq!(programmable.inputs[2], shared(account.account, false));
    }

    #[test]
    fn nothing_to_do_adds_nothing() {
        let (deployment, market) = (Deployment::mainnet(), market());
        let account = account(CapabilityRole::Admin);
        let mut ptb = Ptb::new();
        assert_eq!(
            cancel_orders(
                &mut ptb,
                &deployment,
                &market,
                &account,
                &[],
                CancelMode::SkipMissing
            ),
            Ok(None)
        );
        assert_eq!(
            place_orders(
                &mut ptb,
                &deployment,
                &market,
                &account,
                &[],
                SessionEnd::default()
            ),
            Ok(vec![])
        );
        let programmable = ptb.finish();
        assert!(programmable.inputs.is_empty());
        assert!(programmable.commands.is_empty());
    }

    #[test]
    fn the_order_types_keep_the_contracts_numbers() {
        assert_eq!(VenueOrderType::Standard.code(), 0);
        assert_eq!(VenueOrderType::FillOrKill.code(), 1);
        assert_eq!(VenueOrderType::PostOnly.code(), 2);
        assert_eq!(VenueOrderType::ImmediateOrCancel.code(), 3);
    }

    #[test]
    fn builder_code_emits_integrator_info_and_option_some() {
        let (deployment, market) = (Deployment::mainnet(), market());
        let account = account(CapabilityRole::Assistant);
        let builder = BuilderCode::from_bps(42, 1.5).unwrap();
        let mut ptb = Ptb::new();
        let orders = [SessionOrder::Limit(post_only(
            Side::Buy,
            1_350_000_000,
            10_000_000_000,
            7,
        ))];
        let placed = place_session_orders(
            &mut ptb,
            &deployment,
            &market,
            &account,
            &orders,
            SessionEnd::default(),
            Some(builder),
        )
        .unwrap();
        let programmable = ptb.finish();
        assert_eq!(
            calls(&programmable),
            [
                "account::create_integrator_info",
                "option::some",
                "clearing_house::start_session",
                "clearing_house::place_limit_order",
                "clearing_house::end_session",
                "clearing_house::share",
            ]
        );
        assert_eq!(placed, vec![3]);
        assert_eq!(builder.integrator_id, 42);
        assert_eq!(builder.integrator_fee_b9, 150_000);
    }

    #[test]
    fn market_position_and_initial_margin_ratio_commands() {
        let (deployment, market) = (Deployment::mainnet(), market());
        let account = account(CapabilityRole::Assistant);
        let mut ptb = Ptb::new();
        create_market_position(&mut ptb, &deployment, &market, &account).unwrap();
        let ratio = leverage_to_margin_ratio_u256(5.0).unwrap();
        let mut expected_ratio = [0u8; 32];
        expected_ratio[..16].copy_from_slice(&200_000_000_000_000_000u128.to_le_bytes());
        assert_eq!(ratio, expected_ratio);
        set_position_initial_margin_ratio(&mut ptb, &deployment, &market, &account, ratio).unwrap();
        let programmable = ptb.finish();
        assert_eq!(
            calls(&programmable),
            [
                "clearing_house::create_market_position",
                "clearing_house::set_position_initial_margin_ratio",
            ]
        );
    }

    #[test]
    fn market_order_runs_inside_session() {
        let (deployment, market) = (Deployment::mainnet(), market());
        let account = account(CapabilityRole::Assistant);
        let mut ptb = Ptb::new();
        let orders = [SessionOrder::Market(MarketOrder {
            side: Side::Buy,
            size: 10_000_000_000,
            reduce_only: false,
        })];
        let placed = place_session_orders(
            &mut ptb,
            &deployment,
            &market,
            &account,
            &orders,
            SessionEnd::default(),
            None,
        )
        .unwrap();
        let programmable = ptb.finish();
        assert_eq!(
            calls(&programmable),
            [
                "option::none",
                "clearing_house::start_session",
                "clearing_house::place_market_order",
                "clearing_house::end_session",
                "clearing_house::share",
            ]
        );
        assert_eq!(placed, vec![2]);
    }
}
