//! The on-chain objects an order names, and checks that they are the right
//! ones.
//!
//! Everything a transaction needs is fixed for a market and an account, so
//! it is read once at startup and each order is then built without a network
//! call:
//!
//! - the market's `ClearingHouse<C>`, a shared object;
//! - its two `PriceFeedStorage` objects, shared, written by an oracle keeper;
//! - the trader's `Account<C>`, a shared object;
//! - the capability that authorizes the sender on that account, an
//!   `AuthorityCap<ACCOUNT, role>`. It is a party object: owned by one
//!   address but versioned by consensus, so its owner's concurrent
//!   transactions do not lock each other on it.
//!
//! A Move call targets the latest published package; types and events keep
//! the ID of the package that first defined them. A clearing house records
//! the package version it expects and aborts a call from any other, so
//! [`market_from`] refuses a market whose version is not the deployment's.

use super::units::Grid;
use crate::sui::exec::{Address, Json, ObjectInfo, ObjectOwner, SharedObject, StructTag, TypeTag};
use std::fmt;
use std::str::FromStr;

/// What a capability lets its holder do on the account.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapabilityRole {
    /// The account owner's capability. It can withdraw collateral and grant
    /// or revoke agents; a trading process should not hold it.
    Admin,
    /// An agent wallet's capability (`ASSISTANT`). It trades: places and
    /// cancels orders and moves collateral between the account and its
    /// positions. `account::withdraw_collateral`, and granting or revoking
    /// agents, take the `ADMIN` capability and so are closed to it.
    Assistant,
}

/// Optional Aftermath v3 builder code (`account::IntegratorInfo`).
///
/// The integrator must be globally registered via
/// `registry::register_integrator` and approved on the trading account via
/// `account::add_integrator_config`. Charged on taker volume only;
/// `integrator_fee_b9` is a 9-decimal fixed-point rate (`500_000` = 5 bps).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BuilderCode {
    pub integrator_id: u32,
    pub integrator_fee_b9: u32,
}

impl BuilderCode {
    /// Convert a fee in basis points (`5.0` = 5 bps = 0.05%) to 9-decimal
    /// `integrator_fee_b9`. Refuses negative, non-finite, or overflowing rates.
    pub fn from_bps(integrator_id: u32, fee_bps: f64) -> Result<Self, String> {
        if !fee_bps.is_finite() || fee_bps < 0.0 {
            return Err(format!("invalid builder fee_bps: {fee_bps}"));
        }
        let raw = (fee_bps * 100_000.0).round();
        if !raw.is_finite() || raw > u32::MAX as f64 {
            return Err(format!("builder fee_bps overflows u32: {fee_bps}"));
        }
        Ok(Self {
            integrator_id,
            integrator_fee_b9: raw as u32,
        })
    }
}

/// The packages of one deployment of the venue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Deployment {
    /// The latest published perpetuals package: what Move calls target.
    pub call_package: Address,
    /// The package version clearing houses expect, which `call_package` is.
    pub package_version: u64,
    /// The original perpetuals package: what types and events name.
    pub type_package: Address,
    /// The package that defines `AuthorityCap` and its roles.
    pub authority_package: Address,
    /// The package that defines `PriceFeedStorage`.
    pub oracle_package: Address,
}

impl Deployment {
    /// Sui mainnet, as read from chain on 2026-12-09: the perpetuals package
    /// is at version 2. An upgrade changes `call_package` and
    /// `package_version`; until both are updated every call aborts with
    /// `clearing_house` code 10.
    pub fn mainnet() -> Self {
        Self {
            call_package: Address::from_static(
                "0xe54757433d663835bda85cfc89c6c44bc8d952e941affa5ae57bba0baa226c1b",
            ),
            package_version: 2,
            type_package: Address::from_static(
                "0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7",
            ),
            authority_package: Address::from_static(
                "0x4e2df80a5e2fd0392878298c51ce15164222111ccea05504b9291b158f552677",
            ),
            oracle_package: Address::from_static(
                "0x9237337d846fc90b0a7acbdee4ab91809298691873d28e1d64d91e6303ff6ba4",
            ),
        }
    }

    /// Override `call_package` and `package_version` when the venue upgrades
    /// its published package before a Monte release updates the default.
    pub fn with_package_override(mut self, call_package: Address, package_version: u64) -> Self {
        self.call_package = call_package;
        self.package_version = package_version;
        self
    }

    fn struct_tag(
        package: Address,
        module: &str,
        name: &str,
        parameters: Vec<TypeTag>,
    ) -> StructTag {
        StructTag::new(
            package,
            crate::sui::exec::Identifier::new(module).expect("a Move identifier"),
            crate::sui::exec::Identifier::new(name).expect("a Move identifier"),
            parameters,
        )
    }

    /// The role type argument of an account call.
    pub fn role_type(&self, role: CapabilityRole) -> TypeTag {
        let name = match role {
            CapabilityRole::Admin => "ADMIN",
            CapabilityRole::Assistant => "ASSISTANT",
        };
        Self::struct_tag(self.authority_package, "authority", name, vec![]).into()
    }

    /// `account::IntegratorInfo`, the type of a session's builder code.
    pub fn integrator_info_type(&self) -> TypeTag {
        Self::struct_tag(self.type_package, "account", "IntegratorInfo", vec![]).into()
    }

    /// The full type of one of the venue's events, such as `PostedOrder`.
    pub fn event_type(&self, name: &str) -> String {
        Self::struct_tag(self.type_package, "events", name, vec![]).to_string()
    }
}

/// A market's objects and grid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Market {
    pub clearing_house: SharedObject,
    pub base_price_feed: SharedObject,
    pub collateral_price_feed: SharedObject,
    /// The collateral coin type, the market's type argument.
    pub collateral: TypeTag,
    pub grid: Grid,
    /// The least an order may be worth, in 18-decimal USD.
    pub min_order_usd_value: u128,
}

/// The account orders are placed for, and the capability that signs for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradingAccount {
    pub account: SharedObject,
    pub capability: SharedObject,
    pub role: CapabilityRole,
    /// The venue's numeric account ID, as its events carry it.
    pub account_id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolveError {
    /// The object is not of the type its role needs.
    WrongType {
        object: Address,
        expected: String,
        found: String,
    },
    /// The object is not shared (or, for a capability, not a party object).
    WrongOwner { object: Address, found: String },
    MissingField {
        object: Address,
        field: &'static str,
    },
    /// The market was upgraded past, or not yet to, the package calls target.
    PackageVersion { expected: u64, found: u64 },
    /// A price feed is not the one the market reads.
    PriceFeed {
        feed: Address,
        expected_storage_id: u64,
        found_storage_id: u64,
    },
    /// The capability belongs to someone other than the sender.
    NotTheSenders { capability: Address, owner: Address },
    /// The capability authorizes a different account.
    OtherAccount {
        capability: Address,
        account: Address,
    },
    /// The account's collateral is not the market's.
    Collateral { expected: String, found: String },
    /// The clearing house is frozen or paused on chain.
    MarketUnavailable {
        market: Address,
        reason: &'static str,
    },
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongType {
                object,
                expected,
                found,
            } => write!(f, "object {object} is a {found}, not a {expected}"),
            Self::WrongOwner { object, found } => {
                write!(f, "object {object} has the wrong kind of owner: {found}")
            }
            Self::MissingField { object, field } => {
                write!(f, "object {object} has no readable {field}")
            }
            Self::PackageVersion { expected, found } => write!(
                f,
                "the market expects package version {found}, and calls target version {expected}"
            ),
            Self::PriceFeed {
                feed,
                expected_storage_id,
                found_storage_id,
            } => write!(
                f,
                "price feed {feed} is storage {found_storage_id}, and the market reads storage {expected_storage_id}"
            ),
            Self::NotTheSenders { capability, owner } => write!(
                f,
                "capability {capability} belongs to {owner}, not to the sender"
            ),
            Self::OtherAccount {
                capability,
                account,
            } => write!(
                f,
                "capability {capability} does not authorize account {account}"
            ),
            Self::Collateral { expected, found } => write!(
                f,
                "the account holds {found}, and the market's collateral is {expected}"
            ),
            Self::MarketUnavailable { market, reason } => {
                write!(f, "market {market} is unavailable for trading: {reason}")
            }
        }
    }
}

impl std::error::Error for ResolveError {}

fn struct_tag(object: &ObjectInfo, expected: &str) -> Result<StructTag, ResolveError> {
    let found = object.object_type.clone().unwrap_or_default();
    StructTag::from_str(&found).map_err(|_| ResolveError::WrongType {
        object: object.id,
        expected: expected.to_owned(),
        found,
    })
}

fn expect_struct(
    object: &ObjectInfo,
    package: Address,
    module: &str,
    name: &str,
) -> Result<StructTag, ResolveError> {
    let expected = format!("{package}::{module}::{name}");
    let tag = struct_tag(object, &expected)?;
    if *tag.address() != package || tag.module().as_str() != module || tag.name().as_str() != name {
        return Err(ResolveError::WrongType {
            object: object.id,
            expected,
            found: tag.to_string(),
        });
    }
    Ok(tag)
}

fn shared(object: &ObjectInfo) -> Result<SharedObject, ResolveError> {
    match object.owner {
        ObjectOwner::Shared {
            initial_shared_version,
        } => Ok(SharedObject {
            id: object.id,
            initial_shared_version,
        }),
        ref other => Err(ResolveError::WrongOwner {
            object: object.id,
            found: format!("{other:?}"),
        }),
    }
}

fn field<'a>(
    object: &'a ObjectInfo,
    path: &[&str],
    name: &'static str,
) -> Result<&'a Json, ResolveError> {
    object
        .json
        .as_ref()
        .and_then(|json| json.at(path))
        .ok_or(ResolveError::MissingField {
            object: object.id,
            field: name,
        })
}

fn number(object: &ObjectInfo, path: &[&str], name: &'static str) -> Result<u64, ResolveError> {
    field(object, path, name)?
        .as_u64()
        .ok_or(ResolveError::MissingField {
            object: object.id,
            field: name,
        })
}

fn price_feed(
    deployment: &Deployment,
    feed: &ObjectInfo,
    expected_storage_id: u64,
) -> Result<SharedObject, ResolveError> {
    expect_struct(
        feed,
        deployment.oracle_package,
        "price_feed_storage",
        "PriceFeedStorage",
    )?;
    let found_storage_id = number(feed, &["storage_id"], "storage_id")?;
    if found_storage_id != expected_storage_id {
        return Err(ResolveError::PriceFeed {
            feed: feed.id,
            expected_storage_id,
            found_storage_id,
        });
    }
    shared(feed)
}

/// A market from its clearing house and the two price feeds to pass with
/// it, checked against what the clearing house says it reads.
pub fn market_from(
    deployment: &Deployment,
    clearing_house: &ObjectInfo,
    base_price_feed: &ObjectInfo,
    collateral_price_feed: &ObjectInfo,
) -> Result<Market, ResolveError> {
    let tag = expect_struct(
        clearing_house,
        deployment.type_package,
        "clearing_house",
        "ClearingHouse",
    )?;
    let [collateral] = tag.type_params() else {
        return Err(ResolveError::MissingField {
            object: clearing_house.id,
            field: "collateral type",
        });
    };
    let found = number(clearing_house, &["version"], "version")?;
    if found != deployment.package_version {
        return Err(ResolveError::PackageVersion {
            expected: deployment.package_version,
            found,
        });
    }
    if clearing_house
        .json
        .as_ref()
        .and_then(|json| json.at(&["is_frozen"]))
        .and_then(|value| match value {
            Json::Bool(flag) => Some(*flag),
            _ => None,
        })
        .unwrap_or(false)
    {
        return Err(ResolveError::MarketUnavailable {
            market: clearing_house.id,
            reason: "clearing house is frozen",
        });
    }
    if clearing_house
        .json
        .as_ref()
        .and_then(|json| json.at(&["market_pause_mode"]))
        .and_then(Json::as_u64)
        .is_some_and(|mode| mode != 0)
    {
        return Err(ResolveError::MarketUnavailable {
            market: clearing_house.id,
            reason: "market is paused or cancel-only",
        });
    }
    let core = |name: &'static str| {
        number(
            clearing_house,
            &["market_params", "core_params", name],
            name,
        )
    };
    Ok(Market {
        clearing_house: shared(clearing_house)?,
        base_price_feed: price_feed(deployment, base_price_feed, core("base_storage_id")?)?,
        collateral_price_feed: price_feed(
            deployment,
            collateral_price_feed,
            core("collateral_storage_id")?,
        )?,
        collateral: collateral.clone(),
        grid: Grid {
            tick_size: core("tick_size")?,
            lot_size: core("lot_size")?,
        },
        min_order_usd_value: field(
            clearing_house,
            &["market_params", "limits_params", "min_order_usd_value"],
            "min_order_usd_value",
        )?
        .as_text()
        .and_then(|text| text.parse().ok())
        .ok_or(ResolveError::MissingField {
            object: clearing_house.id,
            field: "min_order_usd_value",
        })?,
    })
}

/// The account `capability` authorizes, checked: the capability is the
/// sender's, is for this account, and the account holds the market's
/// collateral.
pub fn account_from(
    deployment: &Deployment,
    market: &Market,
    sender: Address,
    capability: &ObjectInfo,
    account: &ObjectInfo,
) -> Result<TradingAccount, ResolveError> {
    let tag = expect_struct(
        capability,
        deployment.authority_package,
        "authority",
        "AuthorityCap",
    )?;
    let account_authority: TypeTag =
        Deployment::struct_tag(deployment.type_package, "authority", "ACCOUNT", vec![]).into();
    let role = match tag.type_params() {
        [acct, role]
            if *acct == account_authority
                && *role == deployment.role_type(CapabilityRole::Admin) =>
        {
            CapabilityRole::Admin
        }
        [acct, role]
            if *acct == account_authority
                && *role == deployment.role_type(CapabilityRole::Assistant) =>
        {
            CapabilityRole::Assistant
        }
        _ => {
            return Err(ResolveError::WrongType {
                object: capability.id,
                expected: "an ACCOUNT capability with the ADMIN or ASSISTANT role".to_owned(),
                found: tag.to_string(),
            });
        }
    };
    let capability_object = match capability.owner {
        ObjectOwner::ConsensusAddress {
            start_version,
            owner,
        } if owner == sender => SharedObject {
            id: capability.id,
            initial_shared_version: start_version,
        },
        ObjectOwner::ConsensusAddress { owner, .. } | ObjectOwner::Address(owner)
            if owner != sender =>
        {
            return Err(ResolveError::NotTheSenders {
                capability: capability.id,
                owner,
            });
        }
        // An address-owned capability would be an owned input, which locks
        // under concurrent transactions; none has been seen.
        ref other => {
            return Err(ResolveError::WrongOwner {
                object: capability.id,
                found: format!("{other:?}"),
            });
        }
    };
    let authorized = field(capability, &["for"], "for")?
        .as_text()
        .and_then(|id| Address::from_str(id).ok());
    if authorized != Some(account.id) {
        return Err(ResolveError::OtherAccount {
            capability: capability.id,
            account: account.id,
        });
    }
    let account_tag = expect_struct(account, deployment.type_package, "account", "Account")?;
    if account_tag.type_params() != [market.collateral.clone()] {
        return Err(ResolveError::Collateral {
            expected: market.collateral.to_string(),
            found: account_tag.to_string(),
        });
    }
    Ok(TradingAccount {
        account: shared(account)?,
        capability: capability_object,
        role,
        account_id: number(account, &["account_id"], "account_id")?,
    })
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use std::collections::BTreeMap;

    pub(crate) fn json(fields: &[(&str, Json)]) -> Json {
        Json::Object(
            fields
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect::<BTreeMap<_, _>>(),
        )
    }

    pub(crate) fn text(value: &str) -> Json {
        Json::Text(value.to_owned())
    }

    pub(crate) const COLLATERAL: &str =
        "0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd::usdc::USDC";

    pub(crate) fn clearing_house(deployment: &Deployment) -> ObjectInfo {
        ObjectInfo {
            id: Address::new([0xc1; 32]),
            version: 900,
            digest: None,
            owner: ObjectOwner::Shared {
                initial_shared_version: 101,
            },
            object_type: Some(format!(
                "{}::clearing_house::ClearingHouse<{COLLATERAL}>",
                deployment.type_package
            )),
            json: Some(json(&[
                ("version", text("2")),
                (
                    "market_params",
                    json(&[
                        (
                            "core_params",
                            json(&[
                                ("base_storage_id", Json::Number(59.0)),
                                ("collateral_storage_id", Json::Number(1.0)),
                                ("lot_size", text("10000")),
                                ("tick_size", text("10000")),
                            ]),
                        ),
                        (
                            "limits_params",
                            json(&[("min_order_usd_value", text("1000000000000000000"))]),
                        ),
                    ]),
                ),
            ])),
        }
    }

    pub(crate) fn feed(
        deployment: &Deployment,
        byte: u8,
        version: u64,
        storage_id: f64,
    ) -> ObjectInfo {
        ObjectInfo {
            id: Address::new([byte; 32]),
            version: 900,
            digest: None,
            owner: ObjectOwner::Shared {
                initial_shared_version: version,
            },
            object_type: Some(format!(
                "{}::price_feed_storage::PriceFeedStorage",
                deployment.oracle_package
            )),
            json: Some(json(&[("storage_id", Json::Number(storage_id))])),
        }
    }

    pub(crate) fn capability(deployment: &Deployment, role: &str, owner: Address) -> ObjectInfo {
        ObjectInfo {
            id: Address::new([0xa2; 32]),
            version: 202,
            digest: None,
            owner: ObjectOwner::ConsensusAddress {
                start_version: 202,
                owner,
            },
            // As the node prints it: no space after the comma.
            object_type: Some(format!(
                "{authority}::authority::AuthorityCap<{types}::authority::ACCOUNT,{authority}::authority::{role}>",
                authority = deployment.authority_package,
                types = deployment.type_package,
            )),
            json: Some(json(&[(
                "for",
                text(&Address::new([0xa1; 32]).to_string()),
            )])),
        }
    }

    pub(crate) fn account(deployment: &Deployment) -> ObjectInfo {
        ObjectInfo {
            id: Address::new([0xa1; 32]),
            version: 900,
            digest: None,
            owner: ObjectOwner::Shared {
                initial_shared_version: 201,
            },
            object_type: Some(format!(
                "{}::account::Account<{COLLATERAL}>",
                deployment.type_package
            )),
            json: Some(json(&[("account_id", text("7"))])),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use crate::aftermath_perps::order_entry::calls::testing as fixtures;

    const SENDER: Address = Address::new([0x5e; 32]);

    fn resolved_market(deployment: &Deployment) -> Market {
        market_from(
            deployment,
            &clearing_house(deployment),
            &feed(deployment, 0xb1, 102, 59.0),
            &feed(deployment, 0xb2, 103, 1.0),
        )
        .unwrap()
    }

    #[test]
    fn a_market_is_read_from_its_clearing_house_and_feeds() {
        let deployment = Deployment::mainnet();
        assert_eq!(resolved_market(&deployment), fixtures::market());
    }

    #[test]
    fn a_feed_the_market_does_not_read_is_refused() {
        let deployment = Deployment::mainnet();
        // The two feeds swapped.
        let swapped = market_from(
            &deployment,
            &clearing_house(&deployment),
            &feed(&deployment, 0xb2, 103, 1.0),
            &feed(&deployment, 0xb1, 102, 59.0),
        );
        assert_eq!(
            swapped,
            Err(ResolveError::PriceFeed {
                feed: Address::new([0xb2; 32]),
                expected_storage_id: 59,
                found_storage_id: 1,
            })
        );
    }

    #[test]
    fn an_upgraded_market_is_refused_until_calls_target_its_package() {
        let deployment = Deployment::mainnet();
        let mut upgraded = clearing_house(&deployment);
        let Some(Json::Object(fields)) = &mut upgraded.json else {
            panic!("the fixture has fields");
        };
        fields.insert("version".to_owned(), text("3"));
        assert_eq!(
            market_from(
                &deployment,
                &upgraded,
                &feed(&deployment, 0xb1, 102, 59.0),
                &feed(&deployment, 0xb2, 103, 1.0),
            ),
            Err(ResolveError::PackageVersion {
                expected: 2,
                found: 3
            })
        );
    }

    #[test]
    fn an_object_of_another_type_is_not_a_market() {
        let deployment = Deployment::mainnet();
        let not_a_market = account(&deployment);
        assert!(matches!(
            market_from(
                &deployment,
                &not_a_market,
                &feed(&deployment, 0xb1, 102, 59.0),
                &feed(&deployment, 0xb2, 103, 1.0),
            ),
            Err(ResolveError::WrongType { .. })
        ));
    }

    #[test]
    fn an_owner_and_an_agent_capability_resolve_to_their_roles() {
        let deployment = Deployment::mainnet();
        let market = resolved_market(&deployment);
        for (name, role) in [
            ("ADMIN", CapabilityRole::Admin),
            ("ASSISTANT", CapabilityRole::Assistant),
        ] {
            let resolved = account_from(
                &deployment,
                &market,
                SENDER,
                &capability(&deployment, name, SENDER),
                &account(&deployment),
            )
            .unwrap();
            assert_eq!(resolved, fixtures::account(role));
        }
    }

    #[test]
    fn someone_elses_capability_is_refused() {
        let deployment = Deployment::mainnet();
        let other = Address::new([0x0e; 32]);
        assert_eq!(
            account_from(
                &deployment,
                &resolved_market(&deployment),
                SENDER,
                &capability(&deployment, "ASSISTANT", other),
                &account(&deployment),
            ),
            Err(ResolveError::NotTheSenders {
                capability: Address::new([0xa2; 32]),
                owner: other,
            })
        );
    }

    #[test]
    fn a_capability_for_another_account_is_refused() {
        let deployment = Deployment::mainnet();
        let mut other_account = account(&deployment);
        other_account.id = Address::new([0xa9; 32]);
        assert_eq!(
            account_from(
                &deployment,
                &resolved_market(&deployment),
                SENDER,
                &capability(&deployment, "ADMIN", SENDER),
                &other_account,
            ),
            Err(ResolveError::OtherAccount {
                capability: Address::new([0xa2; 32]),
                account: Address::new([0xa9; 32]),
            })
        );
    }

    #[test]
    fn a_capability_with_another_role_cannot_trade() {
        let deployment = Deployment::mainnet();
        assert!(matches!(
            account_from(
                &deployment,
                &resolved_market(&deployment),
                SENDER,
                &capability(&deployment, "TREASURY", SENDER),
                &account(&deployment),
            ),
            Err(ResolveError::WrongType { .. })
        ));
    }

    #[test]
    fn event_types_name_the_original_package() {
        let deployment = Deployment::mainnet();
        assert_eq!(
            deployment.event_type("PostedOrder"),
            "0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7::events::PostedOrder"
        );
        assert_ne!(deployment.call_package, deployment.type_package);
    }

    #[test]
    fn package_override_changes_call_package_only() {
        let base = Deployment::mainnet();
        let override_pkg = Address::new([0x99; 32]);
        let overridden = base.clone().with_package_override(override_pkg, 3);
        assert_eq!(overridden.call_package, override_pkg);
        assert_eq!(overridden.package_version, 3);
        assert_eq!(overridden.type_package, base.type_package);
        assert_eq!(
            overridden.event_type("PostedOrder"),
            base.event_type("PostedOrder")
        );
    }

    #[test]
    fn frozen_or_paused_clearing_house_is_refused() {
        let deployment = Deployment::mainnet();
        let base_feed = feed(&deployment, 0xf1, 102, 59.0);
        let collateral_feed = feed(&deployment, 0xf2, 103, 1.0);

        let mut frozen = clearing_house(&deployment);
        if let Some(Json::Object(ref mut map)) = frozen.json {
            map.insert("is_frozen".to_owned(), Json::Bool(true));
        }
        assert!(matches!(
            market_from(&deployment, &frozen, &base_feed, &collateral_feed),
            Err(ResolveError::MarketUnavailable { .. })
        ));

        let mut paused = clearing_house(&deployment);
        if let Some(Json::Object(ref mut map)) = paused.json {
            map.insert("market_pause_mode".to_owned(), Json::Number(1.0));
        }
        assert!(matches!(
            market_from(&deployment, &paused, &base_feed, &collateral_feed),
            Err(ResolveError::MarketUnavailable { .. })
        ));
    }
}
