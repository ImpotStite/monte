//! HelloTrade's signed payloads: an EIP-712 `Order`, `OrderCancel`, or
//! `LeverageUpdate` over the vault domain, or an EIP-191 message for
//! authentication and mass cancels.
//!
//! Every request carries `{sig, payload}`: the signature over the struct, and
//! the struct ABI-encoded behind a one-byte type discriminator.

use crate::evm::abi::{Word, address_word, int_word, keccak_signature, uint_word};
use crate::evm::eip712::{
    Eip712Domain, personal_message_digest, struct_hash_with_type_hash, typed_data_digest,
};
use crate::evm::hex::{checksum_address_hex, hex_data, push_hex_prefixed};
use crate::evm::signer::EvmLocalSigner;
use serde_json::{Value, json};

const ORDER_TYPE: &str = "Order(address account,uint32 market,int256 size,uint256 limitPrice,uint256 nonce,uint256 deadline,uint256 flags)";
const ORDER_CANCEL_TYPE: &str =
    "OrderCancel(address account,uint32 market,uint64 orderId,uint256 nonce,uint256 deadline)";
const LEVERAGE_UPDATE_TYPE: &str = "LeverageUpdate(address account,uint32 market,uint32 leverage,uint256 flags,uint256 nonce,uint256 deadline)";

const PLACE_ORDER_PAYLOAD: u8 = 0;
const ORDER_CANCEL_PAYLOAD: u8 = 1;
const SIMPLE_SIGNATURE_PAYLOAD: u8 = 2;
const LEVERAGE_UPDATE_PAYLOAD: u8 = 4;

/// An order's signed fields. `flags` is always 0 here: cross margin, not
/// reduce-only, unmanaged, `Limit` (post-only is not signed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OrderFields {
    pub market: u32,
    /// Positive to buy, negative to sell, in the instrument's quantity units.
    pub size: i128,
    /// 18 decimals.
    pub limit_price: u128,
    pub nonce: u64,
    pub deadline: u64,
}

/// A signature and the payload it signs, as every signed request carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SignedPayload {
    signature: [u8; 65],
    payload: Vec<u8>,
}

impl SignedPayload {
    pub(crate) fn to_json(&self) -> Value {
        json!({"sig": hex_data(self.signature), "payload": hex_data(&self.payload)})
    }

    /// Write `{"sig":"0x...","payload":"0x..."}` directly into `out`.
    pub(crate) fn write_json(&self, out: &mut String) {
        out.push_str(r#"{"sig":""#);
        push_hex_prefixed(out, &self.signature);
        out.push_str(r#"","payload":""#);
        push_hex_prefixed(out, &self.payload);
        out.push_str(r#""}"#);
    }
}

/// The strategy's key, signing for the account it trades.
#[derive(Clone)]
pub(crate) struct HelloTradeSigner {
    key: EvmLocalSigner,
    account: [u8; 20],
    account_word: Word,
    domain_separator: Word,
    order_type_hash: Word,
    cancel_type_hash: Word,
    leverage_type_hash: Word,
}

impl HelloTradeSigner {
    pub(crate) fn new(private_key_hex: &str, vault_domain: &Eip712Domain) -> Result<Self, String> {
        let key =
            EvmLocalSigner::from_private_key_hex(private_key_hex).map_err(|e| e.to_string())?;
        let account = key.address();
        Ok(Self {
            account,
            account_word: address_word(&account),
            key,
            domain_separator: vault_domain.separator(),
            order_type_hash: keccak_signature(ORDER_TYPE),
            cancel_type_hash: keccak_signature(ORDER_CANCEL_TYPE),
            leverage_type_hash: keccak_signature(LEVERAGE_UPDATE_TYPE),
        })
    }

    /// The account in EIP-55 form, as authentication messages spell it.
    pub(crate) fn account_hex(&self) -> String {
        checksum_address_hex(&self.account)
    }

    pub(crate) fn order(&self, order: &OrderFields) -> Result<SignedPayload, String> {
        let fields = [
            self.account_word,
            uint_word(u128::from(order.market)),
            int_word(order.size),
            uint_word(order.limit_price),
            uint_word(u128::from(order.nonce)),
            uint_word(u128::from(order.deadline)),
            uint_word(0),
        ];
        self.typed(PLACE_ORDER_PAYLOAD, &self.order_type_hash, &fields)
    }

    /// Cancel `order_id`: the exchange order ID or our trader order ID,
    /// whichever the request names.
    pub(crate) fn cancel(
        &self,
        market: u32,
        order_id: u64,
        nonce: u64,
        deadline: u64,
    ) -> Result<SignedPayload, String> {
        let fields = [
            self.account_word,
            uint_word(u128::from(market)),
            uint_word(u128::from(order_id)),
            uint_word(u128::from(nonce)),
            uint_word(u128::from(deadline)),
        ];
        self.typed(ORDER_CANCEL_PAYLOAD, &self.cancel_type_hash, &fields)
    }

    /// Set the market's cross-margin leverage, signed in hundredths (500 is
    /// 5x). `flags` 0 selects cross margin.
    pub(crate) fn leverage_update(
        &self,
        market: u32,
        leverage_hundredths: u32,
        nonce: u64,
        deadline: u64,
    ) -> Result<SignedPayload, String> {
        let fields = [
            self.account_word,
            uint_word(u128::from(market)),
            uint_word(u128::from(leverage_hundredths)),
            uint_word(0),
            uint_word(u128::from(nonce)),
            uint_word(u128::from(deadline)),
        ];
        self.typed(LEVERAGE_UPDATE_PAYLOAD, &self.leverage_type_hash, &fields)
    }

    /// The EIP-191 signature `authenticate` and `cancelAll` carry: it signs
    /// `{account}:{nonce}`, and the payload adds the deadline.
    pub(crate) fn simple(&self, nonce: u64, deadline: u64) -> Result<SignedPayload, String> {
        let message = format!("{}:{nonce}", self.account_hex());
        let signature = self
            .key
            .sign_digest(&personal_message_digest(message.as_bytes()))
            .map_err(|e| e.to_string())?;
        Ok(SignedPayload {
            signature,
            payload: payload(
                SIMPLE_SIGNATURE_PAYLOAD,
                &[
                    self.account_word,
                    uint_word(u128::from(nonce)),
                    uint_word(u128::from(deadline)),
                ],
            ),
        })
    }

    /// An EIP-191 `personal_sign` of `message`, as HelloTrade's signed REST
    /// requests carry it.
    #[cfg(test)]
    pub(crate) fn personal(&self, message: &[u8]) -> Result<[u8; 65], String> {
        self.key
            .sign_digest(&personal_message_digest(message))
            .map_err(|e| e.to_string())
    }

    fn typed(&self, kind: u8, type_hash: &Word, fields: &[Word]) -> Result<SignedPayload, String> {
        let digest = typed_data_digest(
            &self.domain_separator,
            &struct_hash_with_type_hash(type_hash, fields),
        );
        let signature = self.key.sign_digest(&digest).map_err(|e| e.to_string())?;
        Ok(SignedPayload {
            signature,
            payload: payload(kind, fields),
        })
    }
}

fn payload(kind: u8, fields: &[Word]) -> Vec<u8> {
    let mut output = Vec::with_capacity(1 + 32 * fields.len());
    output.push(kind);
    for field in fields {
        output.extend_from_slice(field);
    }
    output
}

/// Signed-request nonces: millisecond timestamps, unique per wallet. Two
/// requests in one millisecond take the next free one; the request rate keeps
/// that far inside the venue's one-minute tolerance for future nonces.
#[derive(Debug, Default)]
pub(crate) struct NonceClock {
    last: u64,
}

impl NonceClock {
    pub(crate) fn next(&mut self, now_ms: u64) -> u64 {
        self.last = now_ms.max(self.last + 1);
        self.last
    }
}
