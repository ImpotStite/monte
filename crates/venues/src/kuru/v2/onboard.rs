//! Onboard a strategy's trading key for KURU2 through Kuru Relay
//! (docs.kuru.io/sdk/relay-onboarding).
//!
//! Each strategy has two keys:
//!
//! - the **owner**, whose AccountCore root account holds the funds, and who
//!   alone deposits, withdraws, and grants; it stays off the trading host;
//! - the **trading key** (`STRATEGY_PRIVATE_KEY`), which only signs order
//!   intents. It holds no funds and no gas.
//!
//! Onboarding is one Relay request, `account_core.authorize_account_signer_by_sig`,
//! carrying the owner's signed `TRADE` grant to the trading key with a finite expiry
//! and, when the key is not delegated yet, its own EIP-7702 authorization
//! installing `KuruTradingWallet`. Relay pays the gas.
//!
//! A grant advances the root's authorization epoch, which every intent signs,
//! so any strategy already trading this root must restart afterwards. With one
//! root per strategy that is only the strategy being onboarded.

use super::relay::{Login, RelayClient, base_url, now_ms};
use super::wallet::{AccountCoreReader, Delegation, Deployment, TRADE_PERMISSION};
use super::*;
use crate::evm::abi::{Word, address_word, uint_word};
use crate::evm::eip712::{Eip712Domain, struct_hash, typed_data_digest};
use crate::evm::hex::address_hex;
use crate::evm::signer::{EvmLocalSigner, rlp_bytes, rlp_list, rlp_u128};
use serde_json::Value;

/// How long the owner's signed grant stays valid, in seconds.
const GRANT_DEADLINE_SECS: u64 = 300;
/// How long to wait for the onboarding transaction's receipt.
const RECEIPT_WAIT: Duration = Duration::from_secs(60);

/// What onboarding found, before it changes anything.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnboardPlan {
    pub chain_id: u64,
    pub owner: String,
    pub trading_wallet: String,
    /// The owner's root account: the strategy's `venue.account_id`.
    pub account_id: u64,
    /// The trading key still needs its EIP-7702 delegation.
    pub needs_delegation: bool,
    /// The trading key still needs `TRADE` on the account.
    pub needs_grant: bool,
}

impl OnboardPlan {
    pub fn is_done(&self) -> bool {
        !self.needs_delegation && !self.needs_grant
    }
}

/// What onboarding did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnboardOutcome {
    pub tx_hash: String,
    /// The root's authorization epoch after the grant.
    pub authorization_epoch: u128,
    /// UTC seconds at which the submitted trading grant expires.
    pub grant_expiry: u64,
}

pub struct Onboarding {
    rpc: JsonRpc,
    relay_url: String,
    chain_id: u64,
    deployment: Deployment,
    owner: [u8; 20],
    trader: EvmLocalSigner,
}

impl Onboarding {
    /// `relay_url` and `chain_id` default to `KURU_RELAY_URL` (else the
    /// chain's Relay) and the RPC's `eth_chainId`.
    pub fn new(
        rpc_url: &str,
        relay_url: Option<String>,
        chain_id: Option<u64>,
        owner_address: &str,
        trading_private_key: &str,
    ) -> Result<Self, KuruClientError> {
        // The old argument held a private key. Address parser errors can echo it.
        let owner = crate::evm::hex::parse_contract_address(owner_address).map_err(|_| {
            KuruClientError::new("owner address must be a nonzero 0x-prefixed 20-byte address")
        })?;
        let rpc = JsonRpc::new(rpc_url, None)?;
        let chain_id = match chain_id {
            Some(chain_id) => chain_id,
            None => rpc.hex_u64("eth_chainId", json!([]))?,
        };
        let relay_url = base_url(
            relay_url.or_else(|| env::var("KURU_RELAY_URL").ok()),
            chain_id,
        )
        .map_err(KuruClientError::new)?;
        let trader = EvmLocalSigner::from_private_key_hex(trading_private_key)?;
        if owner == trader.address() {
            return Err(KuruClientError::new(
                "the trading key must differ from the owner key: AccountCore will not grant an \
                 owner a signer permission on its own account (CannotAuthorizeOwner)",
            ));
        }
        Ok(Self {
            rpc,
            relay_url,
            chain_id,
            deployment: Deployment::for_chain(chain_id)?,
            owner,
            trader,
        })
    }

    fn account_core(&self) -> AccountCoreReader<'_> {
        AccountCoreReader {
            rpc: &self.rpc,
            account_core: address_hex(&self.deployment.account_core),
        }
    }

    /// Read what onboarding needs to do. Read-only.
    pub fn plan(&self) -> Result<OnboardPlan, KuruClientError> {
        let core = self.account_core();
        let account_id = core.root_account_of(&self.owner)?;
        if account_id == 0 {
            return Err(KuruClientError::new(format!(
                "owner {} has no AccountCore account yet; deposit into AccountCore {} first",
                address_hex(&self.owner),
                core.account_core
            )));
        }
        let wallet = self.trader.address_hex();
        let delegation = Delegation::read(&self.rpc, &wallet)?;
        let needs_delegation = delegation == Delegation::None;
        if !needs_delegation
            && let Some(problem) = delegation.problem(&wallet, self.deployment.trading_wallet)
        {
            return Err(KuruClientError::new(problem));
        }
        Ok(OnboardPlan {
            chain_id: self.chain_id,
            owner: address_hex(&self.owner),
            trading_wallet: wallet,
            account_id,
            needs_delegation,
            needs_grant: !core.can_trade(account_id, &self.trader.address())?,
        })
    }

    /// Carry out `plan`: submit the grant (and delegation) through Relay,
    /// wait for the receipt, and check the result on chain. A plan with
    /// delegation still to do grants as well, since Relay installs the
    /// delegation only alongside a grant.
    /// The callback presents EIP-712 data to the owner and returns a hex
    /// signature. The owner key never enters this process.
    pub fn execute(
        &self,
        plan: &OnboardPlan,
        expiry_days: u32,
        sign: impl FnOnce(&Value) -> Result<String, String>,
    ) -> Result<OnboardOutcome, KuruClientError> {
        if expiry_days == 0 {
            return Err(KuruClientError::new("expiry days must be positive"));
        }
        if plan.owner != address_hex(&self.owner)
            || plan.trading_wallet != self.trader.address_hex()
            || plan.chain_id != self.chain_id
        {
            return Err(KuruClientError::new(
                "onboarding plan does not match this wallet",
            ));
        }
        if plan.is_done() {
            return Err(KuruClientError::new(
                "already onboarded; existing grant expiry unchanged and grant not renewed",
            ));
        }
        let core = self.account_core();
        let owner = self.owner;
        let now = now_ms() / 1000;
        let grant = Grant {
            account_core: self.deployment.account_core,
            chain_id: self.chain_id,
            owner,
            signer: self.trader.address(),
            nonce: core.signer_authorization_nonce(&owner)?,
            expiry: now + u64::from(expiry_days) * 86_400,
            deadline: now + GRANT_DEADLINE_SECS,
        };
        let response = sign(&grant.typed_data()).map_err(KuruClientError::new)?;
        let signature = grant.verify_signature(&response)?;
        if now_ms() / 1000 >= grant.deadline {
            return Err(KuruClientError::new("grant signature deadline passed"));
        }
        let authorization7702 = if plan.needs_delegation {
            let nonce = self.rpc.hex_u64(
                "eth_getTransactionCount",
                json!([self.trader.address_hex(), "pending"]),
            )?;
            delegation_json(
                &self.trader,
                self.chain_id,
                self.deployment.trading_wallet,
                nonce,
            )?
        } else {
            Value::Null
        };
        // Wallet-only login: a scoped one needs the TRADE this grants.
        let mut relay = RelayClient::new(
            self.relay_url.clone(),
            self.trader.clone(),
            plan.account_id,
            Login::Wallet,
        )
        .map_err(|error| KuruClientError::new(error.to_string()))?;
        let submitted = relay
            .submit_with_authorization(
                "account_core.authorize_account_signer_by_sig",
                &grant.payload(&signature),
                authorization7702,
            )
            .map_err(|error| KuruClientError::new(error.to_string()))?;
        let tx_hash = submitted.tx_hash().to_owned();
        self.await_success(&tx_hash)?;

        let wallet = self.trader.address_hex();
        if let Some(problem) =
            Delegation::read(&self.rpc, &wallet)?.problem(&wallet, self.deployment.trading_wallet)
        {
            return Err(KuruClientError::new(format!(
                "onboarding {tx_hash} landed but {problem}"
            )));
        }
        if !core.can_trade(plan.account_id, &self.trader.address())? {
            return Err(KuruClientError::new(format!(
                "onboarding {tx_hash} landed but {wallet} still may not trade account {}",
                plan.account_id
            )));
        }
        Ok(OnboardOutcome {
            tx_hash,
            authorization_epoch: core.authorization_epoch(plan.account_id)?,
            grant_expiry: grant.expiry,
        })
    }

    fn await_success(&self, tx_hash: &str) -> Result<(), KuruClientError> {
        let deadline = Instant::now() + RECEIPT_WAIT;
        loop {
            let receipt: Option<Value> = self
                .rpc
                .nullable("eth_getTransactionReceipt", json!([tx_hash]))?;
            if let Some(receipt) = receipt {
                return if receipt["status"] == "0x1" {
                    Ok(())
                } else {
                    Err(KuruClientError::new(format!(
                        "onboarding transaction {tx_hash} reverted"
                    )))
                };
            }
            if Instant::now() >= deadline {
                return Err(KuruClientError::new(format!(
                    "onboarding transaction {tx_hash} has no receipt after {RECEIPT_WAIT:?}; \
                     check it before trying again"
                )));
            }
            thread::sleep(Duration::from_millis(500));
        }
    }
}

/// The owner's `AuthorizeAccountSigner` time-limited grant of `TRADE`.
struct Grant {
    account_core: [u8; 20],
    chain_id: u64,
    owner: [u8; 20],
    signer: [u8; 20],
    nonce: u128,
    expiry: u64,
    deadline: u64,
}

impl Grant {
    fn digest(&self) -> Word {
        let domain = Eip712Domain {
            name: "KuruAccountCore".into(),
            version: "1".into(),
            chain_id: self.chain_id,
            verifying_contract: self.account_core,
        };
        let fields = [
            address_word(&self.owner),
            address_word(&self.owner),
            address_word(&self.signer),
            uint_word(u128::from(TRADE_PERMISSION)),
            uint_word(u128::from(self.expiry)),
            uint_word(self.nonce),
            uint_word(u128::from(self.deadline)),
        ];
        typed_data_digest(
            &domain.separator(),
            &struct_hash(
                "AuthorizeAccountSigner(address account,address authorizer,address signer,\
                 uint32 permissions,uint64 expiry,uint256 nonce,uint256 deadline)",
                &fields,
            ),
        )
    }

    fn message(&self) -> Value {
        json!({
            "account": address_hex(&self.owner),
            "authorizer": address_hex(&self.owner),
            "signer": address_hex(&self.signer),
            "permissions": TRADE_PERMISSION.to_string(),
            "expiry": self.expiry.to_string(),
            "nonce": self.nonce.to_string(),
            "deadline": self.deadline.to_string(),
        })
    }

    fn payload(&self, signature: &[u8; 65]) -> Value {
        let mut message = self.message();
        message["signature"] = json!(format!("0x{}", hex::encode(signature)));
        message
    }

    fn typed_data(&self) -> Value {
        json!({
            "domain": {
                "name": "KuruAccountCore", "version": "1", "chainId": self.chain_id,
                "verifyingContract": address_hex(&self.account_core),
            },
            "primaryType": "AuthorizeAccountSigner",
            "types": {
                "EIP712Domain": [
                    {"name":"name", "type":"string"},
                    {"name":"version", "type":"string"},
                    {"name":"chainId", "type":"uint256"},
                    {"name":"verifyingContract", "type":"address"}
                ],
                "AuthorizeAccountSigner": [
                    {"name":"account", "type":"address"},
                    {"name":"authorizer", "type":"address"},
                    {"name":"signer", "type":"address"},
                    {"name":"permissions", "type":"uint32"},
                    {"name":"expiry", "type":"uint64"},
                    {"name":"nonce", "type":"uint256"},
                    {"name":"deadline", "type":"uint256"}
                ]
            },
            "message": self.message(),
        })
    }

    fn verify_signature(&self, value: &str) -> Result<[u8; 65], KuruClientError> {
        use secp256k1::{
            Message, SECP256K1,
            ecdsa::{RecoverableSignature, RecoveryId},
        };
        let invalid = || KuruClientError::new("invalid owner signature for this grant");
        let mut bytes = [0; 65];
        let raw = value.strip_prefix("0x").unwrap_or(value);
        hex::decode_to_slice(raw, &mut bytes).map_err(|_| invalid())?;
        let recovery = match bytes[64] {
            0 | 27 => RecoveryId::Zero,
            1 | 28 => RecoveryId::One,
            _ => return Err(invalid()),
        };
        let signature =
            RecoverableSignature::from_compact(&bytes[..64], recovery).map_err(|_| invalid())?;
        let public = SECP256K1
            .recover_ecdsa(Message::from_digest(self.digest()), &signature)
            .map_err(|_| invalid())?;
        let point = public.serialize_uncompressed();
        if Keccak256::digest(&point[1..])[12..] != self.owner {
            return Err(invalid());
        }
        bytes[64] = 27 + (bytes[64] == 1 || bytes[64] == 28) as u8;
        Ok(bytes)
    }
}

/// The EIP-7702 authorization digest: `keccak256(0x05 ‖ rlp([chainId,
/// delegate, nonce]))`.
fn delegation_digest(chain_id: u64, delegate: [u8; 20], nonce: u64) -> Word {
    let mut hasher = Keccak256::new();
    hasher.update([0x05]);
    hasher.update(rlp_list(&[
        rlp_u128(u128::from(chain_id)),
        rlp_bytes(&delegate),
        rlp_u128(u128::from(nonce)),
    ]));
    hasher.finalize().into()
}

/// `trader`'s signed authorization delegating it to `delegate`, as Relay's
/// `authorization7702`.
fn delegation_json(
    trader: &EvmLocalSigner,
    chain_id: u64,
    delegate: [u8; 20],
    nonce: u64,
) -> Result<Value, KuruClientError> {
    let signature = trader.sign_digest(&delegation_digest(chain_id, delegate, nonce))?;
    Ok(json!({
        "authority": trader.address_hex(),
        "chainId": chain_id.to_string(),
        "delegate": address_hex(&delegate),
        "nonce": nonce.to_string(),
        "yParity": (signature[64] - 27).to_string(),
        "r": format!("0x{}", hex::encode(&signature[..32])),
        "s": format!("0x{}", hex::encode(&signature[32..64])),
    }))
}

#[cfg(test)]
#[path = "onboard_tests.rs"]
mod tests;
