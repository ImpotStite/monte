//! The node RPCs transactions need, behind a trait so that everything above
//! them is tested without a network.
//!
//! [`GrpcTransport`] is the only implementation that talks to a node, over
//! `sui.rpc.v2` gRPC. `crate::sui::chain` exposes its `sui_rpc::Client`, and
//! this wraps the same client; the object and epoch reads here belong in
//! that crate once it grows them.

use crate::sui::exec::executor::SubmitPermit;
use crate::sui::exec::outcome::execution_mask;
use std::collections::BTreeMap;
use std::future::Future;
use std::str::FromStr;
use sui_rpc::Client;
use sui_rpc::proto::sui::rpc::v2 as proto;
use sui_sdk_types::{Address, Digest, Transaction, UserSignature};
use tonic::{Code, Status};

/// The epoch a transaction is built in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochInfo {
    pub epoch: u64,
    /// The epoch's reference gas price, in MIST per gas unit. A gas price
    /// below it is refused; one above it is a priority fee.
    pub reference_gas_price: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectOwner {
    /// Owned by an address and versioned by its own transactions: naming it
    /// in two transactions at once locks it.
    Address(Address),
    /// Shared: anyone may name it, and consensus orders its transactions.
    Shared {
        initial_shared_version: u64,
    },
    /// A party object: one address's, but ordered by consensus like a shared
    /// object, so its owner's concurrent transactions do not lock it.
    ConsensusAddress {
        start_version: u64,
        owner: Address,
    },
    Immutable,
    Object(Address),
    Unknown,
}

/// The node's JSON rendering of a Move value. A `u64` or wider integer is
/// text, as JSON numbers cannot hold one; smaller integers are numbers.
#[derive(Clone, Debug, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    Number(f64),
    Text(String),
    List(Vec<Json>),
    Object(BTreeMap<String, Json>),
}

impl Json {
    /// The value at `path`, descending through objects by field name.
    pub fn at(&self, path: &[&str]) -> Option<&Json> {
        path.iter().try_fold(self, |value, field| match value {
            Json::Object(fields) => fields.get(*field),
            _ => None,
        })
    }

    pub fn as_text(&self) -> Option<&str> {
        match self {
            Json::Text(text) => Some(text),
            _ => None,
        }
    }

    /// An unsigned integer, whether the node wrote it as text or a number.
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Json::Text(text) => text.parse().ok(),
            Json::Number(number)
                if number.fract() == 0.0 && (0.0..=9_007_199_254_740_992.0).contains(number) =>
            {
                Some(*number as u64)
            }
            _ => None,
        }
    }
}

impl From<prost_types::Value> for Json {
    fn from(value: prost_types::Value) -> Self {
        use prost_types::value::Kind;
        match value.kind {
            None | Some(Kind::NullValue(_)) => Json::Null,
            Some(Kind::BoolValue(value)) => Json::Bool(value),
            Some(Kind::NumberValue(value)) => Json::Number(value),
            Some(Kind::StringValue(value)) => Json::Text(value),
            Some(Kind::ListValue(list)) => {
                Json::List(list.values.into_iter().map(Json::from).collect())
            }
            Some(Kind::StructValue(fields)) => Json::Object(
                fields
                    .fields
                    .into_iter()
                    .map(|(name, value)| (name, Json::from(value)))
                    .collect(),
            ),
        }
    }
}

/// An object as read from chain.
#[derive(Clone, Debug, PartialEq)]
pub struct ObjectInfo {
    pub id: Address,
    pub version: u64,
    pub digest: Option<Digest>,
    pub owner: ObjectOwner,
    /// The full Move type.
    pub object_type: Option<String>,
    /// The object's fields.
    pub json: Option<Json>,
}

pub trait Transport: Send {
    /// Run a transaction without executing it. Needs no signature.
    fn simulate(
        &mut self,
        transaction: &Transaction,
    ) -> impl Future<Output = Result<proto::SimulateTransactionResponse, Status>> + Send;

    /// Broadcast a signed transaction. The only call here that changes
    /// chain state. It needs a [`SubmitPermit`], which only
    /// [`crate::sui::exec::Executor::submit`] makes.
    fn execute(
        &mut self,
        permit: SubmitPermit,
        transaction: &Transaction,
        signatures: &[UserSignature],
    ) -> impl Future<Output = Result<proto::ExecuteTransactionResponse, Status>> + Send;

    /// A transaction already in a checkpoint, or `None`.
    fn transaction(
        &mut self,
        digest: &str,
    ) -> impl Future<Output = Result<Option<proto::ExecutedTransaction>, Status>> + Send;

    fn epoch(&mut self) -> impl Future<Output = Result<EpochInfo, Status>> + Send;

    /// The chain's identifier: the digest of its genesis checkpoint.
    fn chain_id(&mut self) -> impl Future<Output = Result<Digest, Status>> + Send;

    fn object(&mut self, id: Address) -> impl Future<Output = Result<ObjectInfo, Status>> + Send;

    /// The SUI an address holds as an address balance, in MIST: what pays
    /// gas when a transaction names no gas coin.
    fn sui_address_balance(
        &mut self,
        owner: Address,
    ) -> impl Future<Output = Result<u64, Status>> + Send;
}

/// A Sui full node over gRPC.
///
/// The client is private, so that nothing holding a transport can reach the
/// node's `ExecuteTransaction` except through [`crate::sui::exec::Executor::submit`].
#[derive(Clone)]
pub struct GrpcTransport(Client);

impl GrpcTransport {
    /// A transport over a full node's gRPC endpoint, such as
    /// `https://fullnode.mainnet.sui.io:443`. Connects on first use.
    pub fn connect(endpoint: &str) -> Result<Self, Status> {
        Client::new(endpoint).map(Self)
    }

    /// A transport over an existing client, such as `monte-sui-chain`'s.
    pub fn from_client(client: Client) -> Self {
        Self(client)
    }
}

/// The transaction as the node receives it: its BCS bytes and nothing else,
/// so the node reads exactly the bytes that were signed, and its digest is
/// the one [`Transaction::digest`] gives.
pub(crate) fn transaction_proto(transaction: &Transaction) -> proto::Transaction {
    let mut bcs = proto::Bcs::default();
    bcs.name = Some("TransactionData".to_owned());
    bcs.value = Some(crate::sui::exec::tx::transaction_bytes(transaction).into());
    let mut message = proto::Transaction::default();
    message.bcs = Some(bcs);
    message
}

fn owner_from(owner: Option<&proto::Owner>) -> ObjectOwner {
    use proto::owner::OwnerKind;
    let Some(owner) = owner else {
        return ObjectOwner::Unknown;
    };
    let address = owner
        .address
        .as_deref()
        .and_then(|address| Address::from_str(address).ok());
    match (owner.kind(), address, owner.version) {
        (OwnerKind::Address, Some(address), _) => ObjectOwner::Address(address),
        (OwnerKind::Object, Some(address), _) => ObjectOwner::Object(address),
        (OwnerKind::Shared, _, Some(version)) => ObjectOwner::Shared {
            initial_shared_version: version,
        },
        (OwnerKind::ConsensusAddress, Some(owner), Some(start_version)) => {
            ObjectOwner::ConsensusAddress {
                start_version,
                owner,
            }
        }
        (OwnerKind::Immutable, _, _) => ObjectOwner::Immutable,
        _ => ObjectOwner::Unknown,
    }
}

pub(crate) fn object_from(object: proto::Object) -> Result<ObjectInfo, Status> {
    let id = object
        .object_id
        .as_deref()
        .and_then(|id| Address::from_str(id).ok())
        .ok_or_else(|| Status::data_loss("object without an ID"))?;
    Ok(ObjectInfo {
        id,
        version: object
            .version
            .ok_or_else(|| Status::data_loss("object without a version"))?,
        digest: object
            .digest
            .as_deref()
            .and_then(|digest| Digest::from_base58(digest).ok()),
        owner: owner_from(object.owner.as_ref()),
        object_type: object.object_type,
        json: object.json.map(|json| Json::from(*json)),
    })
}

impl Transport for GrpcTransport {
    async fn simulate(
        &mut self,
        transaction: &Transaction,
    ) -> Result<proto::SimulateTransactionResponse, Status> {
        let mut request = proto::SimulateTransactionRequest::default();
        request.transaction = Some(transaction_proto(transaction));
        request.read_mask = Some(execution_mask("transaction."));
        // Checks stay enabled, so the node validates the transaction as it
        // would before executing it; gas selection stays off, so the gas the
        // transaction names is the gas that is checked.
        request.do_gas_selection = Some(false);
        self.0
            .execution_client()
            .simulate_transaction(request)
            .await
            .map(tonic::Response::into_inner)
    }

    #[allow(clippy::disallowed_methods)]
    async fn execute(
        &mut self,
        _permit: SubmitPermit,
        transaction: &Transaction,
        signatures: &[UserSignature],
    ) -> Result<proto::ExecuteTransactionResponse, Status> {
        let mut request = proto::ExecuteTransactionRequest::default();
        request.transaction = Some(transaction_proto(transaction));
        request.signatures = signatures.iter().cloned().map(Into::into).collect();
        request.read_mask = Some(execution_mask(""));
        self.0
            .execution_client()
            .execute_transaction(request)
            .await
            .map(tonic::Response::into_inner)
    }

    async fn transaction(
        &mut self,
        digest: &str,
    ) -> Result<Option<proto::ExecutedTransaction>, Status> {
        let mut request = proto::GetTransactionRequest::default();
        request.digest = Some(digest.to_owned());
        request.read_mask = Some(execution_mask(""));
        match self.0.ledger_client().get_transaction(request).await {
            Ok(response) => Ok(response.into_inner().transaction),
            Err(status) if status.code() == Code::NotFound => Ok(None),
            Err(status) => Err(status),
        }
    }

    async fn epoch(&mut self) -> Result<EpochInfo, Status> {
        let mut request = proto::GetEpochRequest::default();
        request.read_mask = Some(prost_types::FieldMask {
            paths: vec!["epoch".to_owned(), "reference_gas_price".to_owned()],
        });
        let epoch = self
            .0
            .ledger_client()
            .get_epoch(request)
            .await?
            .into_inner()
            .epoch
            .ok_or_else(|| Status::data_loss("missing epoch"))?;
        Ok(EpochInfo {
            epoch: epoch
                .epoch
                .ok_or_else(|| Status::data_loss("missing epoch number"))?,
            reference_gas_price: epoch
                .reference_gas_price
                .ok_or_else(|| Status::data_loss("missing reference gas price"))?,
        })
    }

    async fn chain_id(&mut self) -> Result<Digest, Status> {
        let info = self
            .0
            .ledger_client()
            .get_service_info(proto::GetServiceInfoRequest::default())
            .await?
            .into_inner();
        info.chain_id
            .as_deref()
            .and_then(|chain_id| Digest::from_base58(chain_id).ok())
            .ok_or_else(|| Status::data_loss("missing chain identifier"))
    }

    async fn object(&mut self, id: Address) -> Result<ObjectInfo, Status> {
        let mut request = proto::GetObjectRequest::new(&id);
        request.read_mask = Some(prost_types::FieldMask {
            paths: [
                "object_id",
                "version",
                "digest",
                "owner",
                "object_type",
                "json",
            ]
            .map(str::to_owned)
            .to_vec(),
        });
        let object = self
            .0
            .ledger_client()
            .get_object(request)
            .await?
            .into_inner()
            .object
            .ok_or_else(|| Status::data_loss("missing object"))?;
        object_from(object)
    }

    async fn sui_address_balance(&mut self, owner: Address) -> Result<u64, Status> {
        let mut request = proto::GetBalanceRequest::default();
        request.owner = Some(owner.to_string());
        request.coin_type = Some("0x2::sui::SUI".to_owned());
        let balance = self
            .0
            .state_client()
            .get_balance(request)
            .await?
            .into_inner()
            .balance
            .ok_or_else(|| Status::data_loss("missing balance"))?;
        Ok(balance.address_balance.unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner(
        kind: proto::owner::OwnerKind,
        address: Option<Address>,
        version: Option<u64>,
    ) -> proto::Owner {
        let mut owner = proto::Owner::default();
        owner.kind = Some(kind as i32);
        owner.address = address.map(|address| address.to_string());
        owner.version = version;
        owner
    }

    #[test]
    fn a_party_object_is_told_apart_from_an_owned_and_a_shared_one() {
        use proto::owner::OwnerKind;
        let holder = Address::new([5; 32]);
        assert_eq!(
            owner_from(Some(&owner(OwnerKind::Address, Some(holder), None))),
            ObjectOwner::Address(holder)
        );
        assert_eq!(
            owner_from(Some(&owner(OwnerKind::Shared, None, Some(11)))),
            ObjectOwner::Shared {
                initial_shared_version: 11
            }
        );
        assert_eq!(
            owner_from(Some(&owner(
                OwnerKind::ConsensusAddress,
                Some(holder),
                Some(12)
            ))),
            ObjectOwner::ConsensusAddress {
                start_version: 12,
                owner: holder
            }
        );
        assert_eq!(owner_from(None), ObjectOwner::Unknown);
    }

    #[test]
    fn object_fields_are_read_by_path_as_text_or_number() {
        use prost_types::value::Kind;
        let value = |kind| prost_types::Value { kind: Some(kind) };
        let core = prost_types::Struct {
            fields: [
                (
                    "lot_size".to_owned(),
                    value(Kind::StringValue("10000".to_owned())),
                ),
                ("base_storage_id".to_owned(), value(Kind::NumberValue(59.0))),
            ]
            .into(),
        };
        let root = prost_types::Struct {
            fields: [("core_params".to_owned(), value(Kind::StructValue(core)))].into(),
        };
        let json = Json::from(value(Kind::StructValue(root)));
        assert_eq!(
            json.at(&["core_params", "lot_size"]).and_then(Json::as_u64),
            Some(10_000)
        );
        assert_eq!(
            json.at(&["core_params", "base_storage_id"])
                .and_then(Json::as_u64),
            Some(59)
        );
        assert_eq!(
            json.at(&["core_params", "lot_size"])
                .and_then(Json::as_text),
            Some("10000")
        );
        assert_eq!(json.at(&["core_params", "missing"]), None);
        assert_eq!(json.at(&["core_params", "lot_size", "deeper"]), None);
        assert_eq!(Json::Number(1.5).as_u64(), None);
        assert_eq!(Json::Number(-1.0).as_u64(), None);
    }

    #[test]
    fn the_node_receives_exactly_the_signed_bytes() {
        use crate::sui::exec::ptb::Ptb;
        use crate::sui::exec::tx::{
            GasPaymentSource, GasSettings, ValidDuring, assemble, transaction_bytes,
        };
        let mut ptb = Ptb::new();
        ptb.pure(&7u64).unwrap();
        let gas = GasSettings {
            price: 100,
            budget: 25_000_000,
            payment: GasPaymentSource::AddressBalance(ValidDuring {
                epoch: 1337,
                through_next_epoch: false,
                chain: Digest::new([9; 32]),
                nonce: 3,
            }),
            sponsor: None,
        };
        let transaction = assemble(Address::new([3; 32]), ptb.finish(), &gas);
        let message = transaction_proto(&transaction);
        let bcs = message.bcs.as_ref().unwrap();
        assert_eq!(
            bcs.value.as_deref(),
            Some(&transaction_bytes(&transaction)[..])
        );
        // No second, structured copy for the node to read instead.
        assert_eq!(message.kind, None);
        assert_eq!(message.sender, None);
        assert_eq!(message.gas_payment, None);
        assert_eq!(message.expiration, None);
        // The bytes decode back to the transaction, whose digest is the one
        // an ambiguous submit reports.
        let decoded: Transaction = bcs::from_bytes(bcs.value.as_deref().unwrap()).unwrap();
        assert_eq!(decoded, transaction);
        assert_eq!(decoded.digest(), transaction.digest());
    }

    #[test]
    fn an_object_without_a_version_is_refused() {
        let mut object = proto::Object::default();
        object.object_id = Some(Address::new([1; 32]).to_string());
        assert_eq!(object_from(object).unwrap_err().code(), Code::DataLoss);
    }
}
