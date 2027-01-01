//! The Lighter transactions order entry sends, hashed and written as the
//! venue verifies them: the field order of `lighter-go`'s `txtypes`
//! (`create_order.go`, `cancel_order.go`, `cancel_all_orders.go`), Poseidon2
//! over Goldilocks for the message hash, and the Go signer's JSON for
//! `tx_info`. Tests pin each against the official signer byte for byte.
//!
//! Every transaction carries the API key's next transaction nonce (the
//! venue's sequence number per key, not a signature nonce) and an
//! `ExpiredAt` deadline, after which the sequencer drops it unexecuted.

use super::signing::{ELEMENT_BYTES, LighterSigner};
use base64::Engine;
use poseidon_hash::{Goldilocks, hash_to_quintic_extension};

pub(crate) const TX_TYPE_CREATE_ORDER: u8 = 14;
pub(crate) const TX_TYPE_CANCEL_ORDER: u8 = 15;
pub(crate) const TX_TYPE_CANCEL_ALL_ORDERS: u8 = 16;

/// `ORDER_TYPE_LIMIT`; IOC orders are limit orders too.
const ORDER_TYPE_LIMIT: u64 = 0;
/// `L2TxAttributes` key scoping a cancel-all to one market.
const ATTRIBUTE_CANCEL_ALL_MARKET_INDEX: u64 = 5;
/// Attribute slots in every attribute hash, unused ones zero.
const ATTRIBUTES_PER_TX: usize = 4;

/// `ORDER_TIME_IN_FORCE_*`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TimeInForce {
    ImmediateOrCancel = 0,
    GoodTillTime = 1,
    PostOnly = 2,
}

/// Who signs, and for which chain: the account, and the API key's index on it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TxContext {
    /// 304 on mainnet, 300 on testnet.
    pub(crate) chain_id: u32,
    pub(crate) account_index: i64,
    pub(crate) api_key_index: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Tx {
    /// A limit order. `order_expiry` is in Unix ms, 0 for an IOC.
    CreateOrder {
        market_index: i64,
        client_order_index: i64,
        /// In size units: size × 10^size_decimals.
        base_amount: i64,
        /// In price units: price × 10^price_decimals.
        price: u32,
        is_ask: bool,
        time_in_force: TimeInForce,
        order_expiry: i64,
    },
    /// `index` is the client order index, or the venue's order index.
    CancelOrder { market_index: i64, index: i64 },
    /// Immediately, on one market or, with `None`, every market.
    CancelAllOrders { market_index: Option<i64> },
}

/// A transaction ready for `sendTx`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SignedTx {
    pub(crate) tx_type: u8,
    pub(crate) tx_info: String,
    /// The signed message hash, lowercase hex: the venue's transaction hash.
    pub(crate) hash: String,
    pub(crate) nonce: i64,
}

impl Tx {
    pub(crate) fn tx_type(&self) -> u8 {
        match self {
            Self::CreateOrder { .. } => TX_TYPE_CREATE_ORDER,
            Self::CancelOrder { .. } => TX_TYPE_CANCEL_ORDER,
            Self::CancelAllOrders { .. } => TX_TYPE_CANCEL_ALL_ORDERS,
        }
    }

    /// The message the key signs.
    pub(crate) fn message_hash(
        &self,
        context: &TxContext,
        nonce: i64,
        expired_at_ms: i64,
    ) -> [u8; ELEMENT_BYTES] {
        let mut elements = [Goldilocks::zero(); 16];
        elements[0] = Goldilocks::from_noncanonical_u64(u64::from(context.chain_id));
        elements[1] = Goldilocks::from_noncanonical_u64(u64::from(self.tx_type()));
        elements[2] = Goldilocks::from_noncanonical_u64(nonce as u64);
        elements[3] = Goldilocks::from_noncanonical_u64(expired_at_ms as u64);
        elements[4] = Goldilocks::from_noncanonical_u64(context.account_index as u64);
        elements[5] = Goldilocks::from_noncanonical_u64(u64::from(context.api_key_index));
        let len = match *self {
            Self::CreateOrder {
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                time_in_force,
                order_expiry,
            } => {
                elements[6] = Goldilocks::from_noncanonical_u64(market_index as u64);
                elements[7] = Goldilocks::from_noncanonical_u64(client_order_index as u64);
                elements[8] = Goldilocks::from_noncanonical_u64(base_amount as u64);
                elements[9] = Goldilocks::from_noncanonical_u64(u64::from(price));
                elements[10] = Goldilocks::from_noncanonical_u64(u64::from(is_ask));
                elements[11] = Goldilocks::from_noncanonical_u64(ORDER_TYPE_LIMIT);
                elements[12] = Goldilocks::from_noncanonical_u64(time_in_force as u64);
                // elements[13] = 0 (ReduceOnly), elements[14] = 0 (TriggerPrice)
                elements[15] = Goldilocks::from_noncanonical_u64(order_expiry as u64);
                16
            }
            Self::CancelOrder {
                market_index,
                index,
            } => {
                elements[6] = Goldilocks::from_noncanonical_u64(market_index as u64);
                elements[7] = Goldilocks::from_noncanonical_u64(index as u64);
                8
            }
            // TimeInForce: immediate (0); Time: none (0).
            Self::CancelAllOrders { .. } => 8,
        };
        let tx_hash = hash_to_quintic_extension(&elements[..len]);
        let Self::CancelAllOrders {
            market_index: Some(market_index),
        } = *self
        else {
            return tx_hash.to_bytes_le();
        };
        let mut pairs = [Goldilocks::zero(); ATTRIBUTES_PER_TX * 2];
        pairs[0] = Goldilocks::from_noncanonical_u64(ATTRIBUTE_CANCEL_ALL_MARKET_INDEX);
        pairs[1] = Goldilocks::from_noncanonical_u64(market_index as u64);
        let attributes_hash = hash_to_quintic_extension(&pairs);
        let mut combined = [Goldilocks::zero(); 10];
        combined[..5].copy_from_slice(&tx_hash.0);
        combined[5..].copy_from_slice(&attributes_hash.0);
        hash_to_quintic_extension(&combined).to_bytes_le()
    }

    /// `tx_info`: the Go signer's JSON of the signed transaction.
    fn tx_info(
        &self,
        context: &TxContext,
        nonce: i64,
        expired_at_ms: i64,
        signature: &[u8],
    ) -> String {
        use std::fmt::Write as _;

        let mut out = String::with_capacity(384);
        let _ = write!(
            out,
            "{{\"AccountIndex\":{},\"ApiKeyIndex\":{}",
            context.account_index, context.api_key_index
        );
        match *self {
            Self::CreateOrder {
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                time_in_force,
                order_expiry,
            } => {
                let _ = write!(
                    out,
                    ",\"MarketIndex\":{market_index},\"ClientOrderIndex\":{client_order_index},\
                     \"BaseAmount\":{base_amount},\"Price\":{price},\"IsAsk\":{},\"Type\":{ORDER_TYPE_LIMIT},\
                     \"TimeInForce\":{},\"ReduceOnly\":0,\"TriggerPrice\":0,\"OrderExpiry\":{order_expiry}",
                    u8::from(is_ask),
                    time_in_force as u8
                );
            }
            Self::CancelOrder {
                market_index,
                index,
            } => {
                let _ = write!(out, ",\"MarketIndex\":{market_index},\"Index\":{index}");
            }
            Self::CancelAllOrders { .. } => {
                out.push_str(",\"TimeInForce\":0,\"Time\":0");
            }
        }
        let _ = write!(
            out,
            ",\"ExpiredAt\":{expired_at_ms},\"Nonce\":{nonce},\"Sig\":\""
        );
        base64::engine::general_purpose::STANDARD.encode_string(signature, &mut out);
        match *self {
            Self::CancelAllOrders {
                market_index: Some(market_index),
            } => {
                let _ = write!(
                    out,
                    "\",\"L2TxAttributes\":{{\"{ATTRIBUTE_CANCEL_ALL_MARKET_INDEX}\":{market_index}}}}}"
                );
            }
            _ => {
                out.push_str("\",\"L2TxAttributes\":null}");
            }
        }
        out
    }

    /// Hash and sign the transaction under `nonce`, expiring at
    /// `expired_at_ms`.
    pub(crate) fn sign(
        &self,
        context: &TxContext,
        signer: &mut LighterSigner,
        nonce: i64,
        expired_at_ms: i64,
    ) -> Result<SignedTx, String> {
        let message = self.message_hash(context, nonce, expired_at_ms);
        let signature = signer.sign(&message)?;
        Ok(SignedTx {
            tx_type: self.tx_type(),
            tx_info: self.tx_info(context, nonce, expired_at_ms, &signature),
            hash: hex::encode(message),
            nonce,
        })
    }
}

/// An auth token for private REST endpoints and websocket channels:
/// `deadline:account:key:signature`, as `ConstructAuthToken` signs it: a
/// Schnorr key signs the Poseidon2 hash of `deadline:account:key` as bytes, an
/// ECDSA key the text itself. The venue accepts a deadline up to 8 hours ahead.
pub(crate) fn auth_token(
    context: &TxContext,
    signer: &mut LighterSigner,
    deadline_unix_s: i64,
) -> Result<String, String> {
    let message = format!(
        "{deadline_unix_s}:{}:{}",
        context.account_index, context.api_key_index
    );
    let signature = match signer {
        LighterSigner::Ecdsa(key) => key.sign_deterministic(message.as_bytes()).to_vec(),
        LighterSigner::Schnorr(key) => key.sign(&auth_message_hash(&message))?.to_vec(),
    };
    Ok(format!("{message}:{}", hex::encode(signature)))
}

fn auth_message_hash(message: &str) -> [u8; ELEMENT_BYTES] {
    // Eight bytes per element, little-endian, the last padded with zeros.
    let elements: Vec<Goldilocks> = message
        .as_bytes()
        .chunks(8)
        .map(|chunk| {
            let mut bytes = [0u8; 8];
            bytes[..chunk.len()].copy_from_slice(chunk);
            Goldilocks::from_canonical_u64(u64::from_le_bytes(bytes))
        })
        .collect();
    hash_to_quintic_extension(&elements).to_bytes_le()
}

#[cfg(test)]
mod tests {
    use super::super::signing::tests::{TEST_KEY, TEST_PUBLIC_KEY};
    use super::super::signing::{SIGNATURE_BYTES, verify};
    use super::*;
    use serde_json::Value;

    const CONTEXT: TxContext = TxContext {
        chain_id: 304,
        account_index: 12345,
        api_key_index: 4,
    };

    /// What the official signer (`lighter-sdk` 1.2.0's shared library, built
    /// from `lighter-go`) wrote for `TEST_KEY` on chain 304, account 12345,
    /// API key 4: each transaction's `tx_info` and hash. Its `ExpiredAt` is
    /// the signer's own (now + 10 minutes), read back here.
    const REFERENCE: [(&str, Tx, u8, &str, &str); 6] = [
        (
            "post_only_buy",
            Tx::CreateOrder {
                market_index: 91,
                client_order_index: 1_795_800_000_001,
                base_amount: 2500,
                price: 980,
                is_ask: false,
                time_in_force: TimeInForce::PostOnly,
                order_expiry: 1_798_392_000_000,
            },
            14,
            r#"{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":91,"ClientOrderIndex":1795800000001,"BaseAmount":2500,"Price":980,"IsAsk":0,"Type":0,"TimeInForce":2,"ReduceOnly":0,"TriggerPrice":0,"OrderExpiry":1798392000000,"ExpiredAt":1795850662492,"Nonce":7,"Sig":"7seiFv3c+gFeyV8FINVwUkswNumKuq6kBZM1YAhuyMJi4RKBywboSBCQP/ASW8TqrhSaHihcBMVv8Wy0ZYhpb9CoQ/jJdWfEhpKviauP2EU=","L2TxAttributes":null}"#,
            "09296e9b47f9c2a262a419a12e0a4410ddd257a3e91cc9fc9be70452599e93b74d70c41216ca62c2",
        ),
        (
            "gtt_sell",
            Tx::CreateOrder {
                market_index: 91,
                client_order_index: 1_795_800_000_002,
                base_amount: 12345,
                price: 1001,
                is_ask: true,
                time_in_force: TimeInForce::GoodTillTime,
                order_expiry: 1_798_392_000_123,
            },
            14,
            r#"{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":91,"ClientOrderIndex":1795800000002,"BaseAmount":12345,"Price":1001,"IsAsk":1,"Type":0,"TimeInForce":1,"ReduceOnly":0,"TriggerPrice":0,"OrderExpiry":1798392000123,"ExpiredAt":1795850662493,"Nonce":8,"Sig":"KnhjMZAxnO+ZrDBdq5fzcjvsfusscbPVsXofh5qxpMr/KDJRu4/xNaM/kpcg/7VYix9iFg7y+GpzhJOtIjT+i1h4lkKI4XllyBj2O8RpoQ0=","L2TxAttributes":null}"#,
            "efe996cd7b4c4a24683605dc416af78c798766c866596cf2fee63c93b200317630bb064f42c71cb3",
        ),
        (
            "ioc_buy",
            Tx::CreateOrder {
                market_index: 91,
                client_order_index: 1_795_800_000_003,
                base_amount: 2500,
                price: 990,
                is_ask: false,
                time_in_force: TimeInForce::ImmediateOrCancel,
                order_expiry: 0,
            },
            14,
            r#"{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":91,"ClientOrderIndex":1795800000003,"BaseAmount":2500,"Price":990,"IsAsk":0,"Type":0,"TimeInForce":0,"ReduceOnly":0,"TriggerPrice":0,"OrderExpiry":0,"ExpiredAt":1795850662493,"Nonce":9,"Sig":"V+Z86jE+MNLQJ1wHS6Q9c1w6d/E2uX0Be2Ba+2uGLBJdsMXez48zCmJLMzugDNQ6DP38PoVQWdLpi6KPQD25i79eFNo31HeT1dXQ612p1yA=","L2TxAttributes":null}"#,
            "03245505c0a826a639daad2f507cd96cc99dc2e3ae6526338e03fb920e19beb0b99302ce88a694ba",
        ),
        (
            "cancel",
            Tx::CancelOrder {
                market_index: 91,
                index: 1_795_800_000_001,
            },
            15,
            r#"{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":91,"Index":1795800000001,"ExpiredAt":1795850662494,"Nonce":10,"Sig":"tSlA3J4PUKnK/ZL6n4qD4Flfuja8+7ND6xGpmopyGG+uxIDPdF6cZYJrjRy1eKiUO2H2OMnVzSclkBOATHkFe16inDmPLSN4TaI4VTfTTBw=","L2TxAttributes":null}"#,
            "a75c664d2b17e78c5d211e2c49c76ad871af24d37e6e9e6b44cb4ca247c7b21e7cac7cafcf4ab4cd",
        ),
        (
            "cancel_all_market",
            Tx::CancelAllOrders {
                market_index: Some(91),
            },
            16,
            r#"{"AccountIndex":12345,"ApiKeyIndex":4,"TimeInForce":0,"Time":0,"ExpiredAt":1795850662494,"Nonce":11,"Sig":"/Qwn4+KmId7oveI7beof4/jeYXTksw/9G3XHjL+I79eanpYNP/nbP0qqII8nyYX4DOzS3T7QuKIXzl8xmz+mOziLPSjM/6cpQdxemgwfjEA=","L2TxAttributes":{"5":91}}"#,
            "ff417ef67df16313a6fe316bdb44c6c2adef67ea2a20e4a0c05461cb238cfefc2e8938318c3f519a",
        ),
        (
            "cancel_all_everywhere",
            Tx::CancelAllOrders { market_index: None },
            16,
            r#"{"AccountIndex":12345,"ApiKeyIndex":4,"TimeInForce":0,"Time":0,"ExpiredAt":1795850662495,"Nonce":12,"Sig":"/yE7gwbv9FkfRY4hkeSVThGABEpRaI/TQYu0vtJyYMX6FjAWB+P3HbsJPxFx4ll9WCJ9qNkD66wmFnI+g/BtXDo9KsoNO7glHn9A+vtFNEY=","L2TxAttributes":null}"#,
            "51f941c9e9fee5c14180097645514b779e4fb2fa9efac34eebac5c9bcc5ca1ca22472e39a9803caf",
        ),
    ];

    fn public_key() -> [u8; ELEMENT_BYTES] {
        hex::decode(TEST_PUBLIC_KEY).unwrap().try_into().unwrap()
    }

    /// The parts of a `tx_info` that are not the signature.
    fn without_signature(tx_info: &str) -> (Value, String) {
        let mut value: Value = serde_json::from_str(tx_info).unwrap();
        let signature = value["Sig"].as_str().unwrap().to_owned();
        value["Sig"] = Value::Null;
        (value, signature)
    }

    /// Each transaction hashes as the official signer hashes it, and the
    /// official signer's signature over that hash verifies here: the field
    /// order, Poseidon2, the curve, and the challenge all agree.
    #[test]
    fn transactions_hash_as_the_official_signer_hashes_them() {
        for (name, tx, tx_type, tx_info, hash) in REFERENCE {
            let (reference, signature) = without_signature(tx_info);
            let nonce = reference["Nonce"].as_i64().unwrap();
            let expired_at = reference["ExpiredAt"].as_i64().unwrap();
            assert_eq!(tx.tx_type(), tx_type, "{name}");
            let message = tx.message_hash(&CONTEXT, nonce, expired_at);
            assert_eq!(hex::encode(message), hash, "{name}");
            let signature: [u8; SIGNATURE_BYTES] = base64::engine::general_purpose::STANDARD
                .decode(signature)
                .unwrap()
                .try_into()
                .unwrap();
            assert!(verify(&public_key(), &message, &signature), "{name}");
        }
    }

    /// Our `tx_info` is the official signer's byte for byte but for the
    /// signature, which is fresh every time, and our signature verifies.
    #[test]
    fn signed_transactions_match_the_official_signer_byte_for_byte() {
        let mut signer = LighterSigner::new(TEST_KEY).unwrap();
        for (name, tx, _, tx_info, hash) in REFERENCE {
            let (reference, reference_signature) = without_signature(tx_info);
            let nonce = reference["Nonce"].as_i64().unwrap();
            let expired_at = reference["ExpiredAt"].as_i64().unwrap();
            let signed = tx.sign(&CONTEXT, &mut signer, nonce, expired_at).unwrap();
            assert_eq!(signed.hash, hash, "{name}");
            assert_eq!(signed.nonce, nonce, "{name}");
            let (ours, signature) = without_signature(&signed.tx_info);
            assert_ne!(signature, reference_signature, "{name}");
            assert_eq!(
                signed.tx_info.replace(&signature, &reference_signature),
                tx_info,
                "{name}"
            );
            assert_eq!(ours, reference, "{name}");
            let signature: [u8; SIGNATURE_BYTES] = base64::engine::general_purpose::STANDARD
                .decode(signature)
                .unwrap()
                .try_into()
                .unwrap();
            let message: [u8; ELEMENT_BYTES] = hex::decode(hash).unwrap().try_into().unwrap();
            assert!(verify(&public_key(), &message, &signature), "{name}");
        }
    }

    /// With no nonce precomputed, an ECDSA key's are deterministic, so every
    /// byte is the official signer's (`lighter-go` 1.0.17), signatures included.
    #[test]
    fn ecdsa_signatures_match_the_official_signer_byte_for_byte() {
        let key = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let mut signer = LighterSigner::new(key).unwrap();
        let signatures = [
            "WVLl0zfGJXEb4s0BtJmo50VpWQAr9syfpYGuQ6YWU4s/SxTkct3yxHP67QgiKM8PvGj2fk78foaJ4ZbaP915KA==",
            "ixvrEzoPZHcaG60d3qp91dVPD9UpYI0AQyJ7K0DkqU5JrJQRwcFEOqh/s5pp0UhGIptrA9l9p29DYKOkeBZD/g==",
            "AAMSVG5IoJy9QWCuqkYm3QwGJsZICjKuuoilSmy5kAE0hm0aCcV5GU78lqUqsZ6Oj9LgTmMTrhK/D2hu9VEBdA==",
            "OC0RSfYR9TQyj6v+tPHSLFywL1a8q6k8lm8R3OwOAJt1cHkIEekx6ykWlPK5R+8qiIpOW3n6uQXaNL8G+h5yGg==",
            "3z6JGl0wQyAicBmYhCEmIHSFG72JoviMqm7zRzni0nBQNlWp+5zVGbaMb5LZao3D/TtkDfA7hjoyIbc0FS0GqQ==",
            "fgzMJsxfzTIr1dhjYyGwb6/vInYHnHz24yfkHpT7jHAz46LqM/sKrR7+e6UrYqUvA/hsZC2WSNsR7kfLlhK7ZQ==",
        ];
        for ((name, tx, _, tx_info, _), expected) in REFERENCE.into_iter().zip(signatures) {
            let (reference, signature) = without_signature(tx_info);
            let nonce = reference["Nonce"].as_i64().unwrap();
            let expired_at = reference["ExpiredAt"].as_i64().unwrap();
            let signed = tx.sign(&CONTEXT, &mut signer, nonce, expired_at).unwrap();
            assert_eq!(
                signed.tx_info,
                tx_info.replace(&signature, expected),
                "{name}"
            );
        }
        assert_eq!(
            auth_token(&CONTEXT, &mut signer, 1_795_900_000).unwrap(),
            "1795900000:12345:4:658cde51f82e0005174c4280cd088a3a003ebb8d20e9227a23b23defa40a2bef665529d4df05947c40de0f0a0678c4a94a2a41ee2e6b1e120befddbde406df5b"
        );
    }

    /// The official signer's auth token for deadline 1795900000 verifies
    /// against the message we hash, and ours has the same form.
    #[test]
    fn auth_tokens_hash_and_read_as_the_official_signer_writes_them() {
        let reference = "1795900000:12345:4:e9dfc335d46b9f2864db7d1bbf4304ebd70e31ace7b3721aaedb02a72862a99881a10b724d32214dfd01ba46f88ca2da843a425d4aeaed3c519a9129f1b06a3aa7e6826db75f1910e78c5aa53ea05147";
        let (message, signature) = reference.rsplit_once(':').unwrap();
        let signature: [u8; SIGNATURE_BYTES] = hex::decode(signature).unwrap().try_into().unwrap();
        assert!(verify(
            &public_key(),
            &auth_message_hash(message),
            &signature
        ));
        let mut signer = LighterSigner::new(TEST_KEY).unwrap();
        let ours = auth_token(&CONTEXT, &mut signer, 1_795_900_000).unwrap();
        let (our_message, our_signature) = ours.rsplit_once(':').unwrap();
        assert_eq!(our_message, message);
        let our_signature: [u8; SIGNATURE_BYTES] =
            hex::decode(our_signature).unwrap().try_into().unwrap();
        assert!(verify(
            &public_key(),
            &auth_message_hash(message),
            &our_signature
        ));
    }
}
