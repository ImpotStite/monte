//! Signing Hyperliquid L1 actions (orders, cancels, leverage), and the two
//! nonces every signature depends on.
//!
//! An action is signed as Hyperliquid's SDK signs it: hash the action's
//! MessagePack bytes, the action nonce (big-endian u64), a vault flag (1 and
//! the address when the strategy trades a sub-account or vault, else 0), and
//! an optional `expiresAfter`; then sign an
//! EIP-712 "phantom agent" `Agent(string source,bytes32 connectionId)` over
//! that hash, `source` `a` on mainnet and `b` on testnet, in the `Exchange`
//! domain on chain 1337.
//!
//! Two different nonces serve different purposes:
//!
//! - **The action nonce** (milliseconds) is Hyperliquid's replay guard. The
//!   exchange keeps each signer's 100 highest and refuses one it has seen or
//!   one at or below the smallest of them. [`NonceClock`] issues them strictly
//!   increasing from one counter per signer. A recovery noop deliberately
//!   competes for a placement's action nonce without advancing that counter.
//!   The wallet lock keeps two processes off one counter.
//! - **The ECDSA nonce `k`** is per signature. Two signatures over different
//!   digests with one `k` give away the private key. `k256` derives `k` from
//!   the key and the digest (RFC 6979), never from a random source, so a
//!   repeat needs a repeated digest, and a repeated digest repeats the whole
//!   signature, which reveals nothing. The golden tests pin our signatures to
//!   eth_account's, an independent RFC 6979 implementation, byte for byte.
//!   [`SignatureGuard`] then checks every signature this process makes and
//!   refuses one whose `r` (which `k` alone fixes) it has already used for a
//!   different digest, so a regression in signing stops the venue before
//!   the key leaks.

use super::wire::Wire;
use crate::evm::abi::{Word, keccak_signature};
use crate::evm::eip712::{Eip712Domain, struct_hash_with_type_hash, typed_data_digest};
use crate::evm::hex::{address_hex, parse_address, push_hex_prefixed};
use crate::evm::signer::EvmLocalSigner;
use sha3::{Digest, Keccak256};
use std::collections::{HashMap, VecDeque};

const AGENT_TYPE: &str = "Agent(string source,bytes32 connectionId)";
/// How many recent signatures [`SignatureGuard`] remembers: more than a day
/// of the address request budget a market maker spends.
const GUARDED_SIGNATURES: usize = 200_000;

/// An ECDSA signature as Hyperliquid takes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Signature {
    pub r: Word,
    pub s: Word,
    pub v: u8,
}

impl Signature {
    #[cfg(test)]
    pub(crate) fn wire(&self) -> Wire {
        Wire::Map(vec![
            ("r", Wire::Str(format!("0x{}", hex::encode(self.r)))),
            ("s", Wire::Str(format!("0x{}", hex::encode(self.s)))),
            ("v", Wire::UInt(u64::from(self.v))),
        ])
    }

    pub(crate) fn write_json(&self, out: &mut String) {
        use std::fmt::Write as _;

        out.push_str(r#"{"r":""#);
        push_hex_prefixed(out, &self.r);
        out.push_str(r#"","s":""#);
        push_hex_prefixed(out, &self.s);
        let _ = write!(out, r#"","v":{}}}"#, self.v);
    }
}

/// An action, its nonce, and its signature: the body of a POST to
/// `/exchange`, or the payload of a websocket `post`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SignedAction {
    pub action: Wire,
    pub nonce: u64,
    pub expires_after: Option<u64>,
    pub signature: Signature,
    /// The sub-account or vault the action is for, lowercase, when the
    /// signer trades one: Hyperliquid's `vaultAddress`.
    pub vault_address: Option<String>,
}

impl SignedAction {
    /// The payload as the SDK sends it, keys in order.
    #[cfg(test)]
    pub(crate) fn payload(&self) -> Wire {
        Wire::Map(vec![
            ("action", self.action.clone()),
            ("nonce", Wire::UInt(self.nonce)),
            ("signature", self.signature.wire()),
            (
                "vaultAddress",
                self.vault_address.as_deref().map_or(Wire::Nil, Wire::str),
            ),
            (
                "expiresAfter",
                self.expires_after.map_or(Wire::Nil, Wire::UInt),
            ),
        ])
    }

    /// Write the payload JSON directly into `out`, keys in order, without
    /// cloning `action` or allocating intermediate `Wire`/`String` objects.
    pub(crate) fn write_payload_json(&self, out: &mut String) {
        use std::fmt::Write as _;

        out.push_str(r#"{"action":"#);
        self.action.write_json(out);
        let _ = write!(out, r#","nonce":{},"signature":"#, self.nonce);
        self.signature.write_json(out);
        match &self.vault_address {
            Some(vault) => {
                out.push_str(r#","vaultAddress":""#);
                out.push_str(vault);
                out.push('"');
            }
            None => out.push_str(r#","vaultAddress":null"#),
        }
        match self.expires_after {
            Some(ms) => {
                let _ = write!(out, ",\"expiresAfter\":{ms}}}");
            }
            None => out.push_str(r#","expiresAfter":null}"#),
        }
    }
}

/// The key that signs this strategy's actions: the account's own key, or an
/// API wallet the account approved. With [`Self::trade_vault`], every action
/// is for a sub-account or vault of that account instead.
pub(crate) struct HyperliquidSigner {
    key: EvmLocalSigner,
    /// The sub-account or vault traded, hashed into and sent with every
    /// action.
    vault: Option<[u8; 20]>,
    vault_hex: Option<String>,
    domain_separator: Word,
    agent_type_hash: Word,
    source_hash: Word,
    msgpack_buf: Vec<u8>,
    nonces: NonceClock,
    guard: SignatureGuard,
}

impl HyperliquidSigner {
    pub(crate) fn new(private_key_hex: &str, mainnet: bool) -> Result<Self, String> {
        let key =
            EvmLocalSigner::from_private_key_hex(private_key_hex).map_err(|e| e.to_string())?;
        let domain = Eip712Domain {
            name: "Exchange".to_owned(),
            version: "1".to_owned(),
            chain_id: 1337,
            verifying_contract: [0; 20],
        };
        let source = if mainnet { "a" } else { "b" };
        Ok(Self {
            key,
            vault: None,
            vault_hex: None,
            domain_separator: domain.separator(),
            agent_type_hash: keccak_signature(AGENT_TYPE),
            source_hash: keccak_signature(source),
            msgpack_buf: Vec::with_capacity(512),
            nonces: NonceClock::default(),
            guard: SignatureGuard::new(GUARDED_SIGNATURES),
        })
    }

    /// The signer's address, lowercase.
    pub(crate) fn address_hex(&self) -> String {
        address_hex(&self.key.address())
    }

    /// Trade a sub-account or vault of the key's account: from now on every
    /// action is hashed with its address and sent with it as `vaultAddress`.
    pub(crate) fn trade_vault(&mut self, address: &str) -> Result<(), String> {
        let vault = parse_address(address).map_err(|e| e.to_string())?;
        self.vault_hex = Some(address_hex(&vault));
        self.vault = Some(vault);
        Ok(())
    }

    /// Sign `action` with the next action nonce after `now_ms`.
    pub(crate) fn sign(&mut self, action: Wire, now_ms: u64) -> Result<SignedAction, String> {
        self.sign_fresh(action, now_ms, None)
    }

    pub(super) fn sign_fresh(
        &mut self,
        action: Wire,
        now_ms: u64,
        expires_after: Option<u64>,
    ) -> Result<SignedAction, String> {
        let nonce = self.nonces.next(now_ms);
        self.signed(action, nonce, expires_after)
    }

    /// Compete for an already issued action nonce without rewinding the clock.
    pub(super) fn invalidate(&mut self, nonce: u64) -> Result<SignedAction, String> {
        self.signed(Wire::Map(vec![("type", Wire::str("noop"))]), nonce, None)
    }

    fn signed(
        &mut self,
        action: Wire,
        nonce: u64,
        expires_after: Option<u64>,
    ) -> Result<SignedAction, String> {
        let signature = self.sign_with_nonce(&action, nonce, expires_after)?;
        Ok(SignedAction {
            action,
            nonce,
            expires_after,
            signature,
            vault_address: self.vault_hex.clone(),
        })
    }

    fn sign_with_nonce(
        &mut self,
        action: &Wire,
        nonce: u64,
        expires_after: Option<u64>,
    ) -> Result<Signature, String> {
        let connection_id = action_hash_into(
            action,
            nonce,
            self.vault.as_ref(),
            expires_after,
            &mut self.msgpack_buf,
        );
        let agent =
            struct_hash_with_type_hash(&self.agent_type_hash, &[self.source_hash, connection_id]);
        let digest = typed_data_digest(&self.domain_separator, &agent);
        let signed = self.key.sign_digest(&digest).map_err(|e| e.to_string())?;
        let mut signature = Signature {
            r: [0; 32],
            s: [0; 32],
            v: signed[64],
        };
        signature.r.copy_from_slice(&signed[..32]);
        signature.s.copy_from_slice(&signed[32..64]);
        self.guard.check(&signature.r, &digest)?;
        Ok(signature)
    }
}

/// `keccak256(msgpack(action) ‖ nonce ‖ vault ‖ [0 ‖ expiresAfter])`, the
/// `connectionId` the phantom agent signs. `vault` is one byte 0 for the
/// account itself, or 1 and the 20-byte address of the sub-account or vault
/// traded.
#[cfg(test)]
pub(crate) fn action_hash(action: &Wire, nonce: u64, expires_after: Option<u64>) -> Word {
    let mut data = Vec::with_capacity(256);
    action_hash_into(action, nonce, None, expires_after, &mut data)
}

fn action_hash_into(
    action: &Wire,
    nonce: u64,
    vault: Option<&[u8; 20]>,
    expires_after: Option<u64>,
    data: &mut Vec<u8>,
) -> Word {
    data.clear();
    action.write_msgpack(data);
    data.extend(nonce.to_be_bytes());
    match vault {
        Some(address) => {
            data.push(1);
            data.extend(address);
        }
        None => data.push(0),
    }
    if let Some(expires_after) = expires_after {
        data.push(0);
        data.extend(expires_after.to_be_bytes());
    }
    Keccak256::digest(&*data).into()
}

/// Action nonces: milliseconds, strictly increasing. Two actions in one
/// millisecond take the next free one, and a clock that steps back keeps
/// counting up from the last nonce, so none repeats.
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

/// A tripwire for ECDSA nonce reuse: remembers the `r` of each recent
/// signature and the digest it signed, and refuses a signature that repeats
/// an `r` over a different digest. That signature is never sent, and the
/// error stops the venue. See the module docs for why RFC 6979 means this
/// should never fire.
pub(crate) struct SignatureGuard {
    capacity: usize,
    digests: HashMap<Word, Word>,
    order: VecDeque<Word>,
}

impl SignatureGuard {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            digests: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    pub(crate) fn check(&mut self, r: &Word, digest: &Word) -> Result<(), String> {
        match self.digests.get(r) {
            Some(seen) if seen == digest => return Ok(()),
            Some(_) => {
                return Err(format!(
                    "refusing to send a Hyperliquid signature that reuses the ECDSA nonce of an \
                     earlier one (r 0x{}); signing is broken and the key must be rotated if \
                     both were sent",
                    hex::encode(r)
                ));
            }
            None => {}
        }
        if self.order.len() == self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.digests.remove(&oldest);
        }
        self.digests.insert(*r, *digest);
        self.order.push_back(*r);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use num_bigint::BigUint;

    /// Reference values come from Hyperliquid's Python SDK (0.24.0), which
    /// hashes with `msgpack` and signs with eth_account, for this key.
    const KEY: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
    const NONCE: u64 = 1_790_000_000_123;

    fn signer(mainnet: bool) -> HyperliquidSigner {
        HyperliquidSigner::new(KEY, mainnet).unwrap()
    }

    fn cloid(text: &str) -> Wire {
        Wire::str(text)
    }

    fn limit(asset: u64, buy: bool, price: &str, size: &str, tif: &str, cloid_text: &str) -> Wire {
        Wire::Map(vec![
            ("a", Wire::UInt(asset)),
            ("b", Wire::Bool(buy)),
            ("p", Wire::str(price)),
            ("s", Wire::str(size)),
            ("r", Wire::Bool(false)),
            (
                "t",
                Wire::Map(vec![("limit", Wire::Map(vec![("tif", Wire::str(tif))]))]),
            ),
            ("c", cloid(cloid_text)),
        ])
    }

    fn order_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("order")),
            (
                "orders",
                Wire::Array(vec![
                    limit(
                        0,
                        true,
                        "60123",
                        "0.001",
                        "Alo",
                        "0x00000000000000010000000000000002",
                    ),
                    limit(
                        0,
                        false,
                        "60124.5",
                        "0.25",
                        "Gtc",
                        "0x0000000000000001000000000000ffff",
                    ),
                ]),
            ),
            ("grouping", Wire::str("na")),
        ])
    }

    fn cancel_by_cloid_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("cancelByCloid")),
            (
                "cancels",
                Wire::Array(vec![Wire::Map(vec![
                    ("asset", Wire::UInt(0)),
                    ("cloid", cloid("0x00000000000000010000000000000002")),
                ])]),
            ),
        ])
    }

    fn cancel_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("cancel")),
            (
                "cancels",
                Wire::Array(vec![Wire::Map(vec![
                    ("a", Wire::UInt(0)),
                    ("o", Wire::UInt(612_653_028_548)),
                ])]),
            ),
        ])
    }

    fn leverage_action() -> Wire {
        Wire::Map(vec![
            ("type", Wire::str("updateLeverage")),
            ("asset", Wire::UInt(0)),
            ("isCross", Wire::Bool(true)),
            ("leverage", Wire::UInt(5)),
        ])
    }

    /// The SDK prints `r` and `s` as integers in hex, without leading zeros.
    fn word(text: &str) -> Word {
        let bytes = BigUint::parse_bytes(text.trim_start_matches("0x").as_bytes(), 16)
            .unwrap()
            .to_bytes_be();
        let mut word = [0; 32];
        word[32 - bytes.len()..].copy_from_slice(&bytes);
        word
    }

    fn assert_signs(action: &Wire, mainnet: bool, expires: Option<u64>, r: &str, s: &str, v: u8) {
        let signature = signer(mainnet)
            .sign_with_nonce(action, NONCE, expires)
            .unwrap();
        assert_eq!(
            signature,
            Signature {
                r: word(r),
                s: word(s),
                v
            },
            "{action:?} mainnet={mainnet}"
        );
    }

    #[test]
    fn signs_as_the_hyperliquid_sdk_does() {
        assert_eq!(
            signer(true).address_hex(),
            "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a"
        );
        let order = order_action();
        assert_eq!(
            hex::encode(order.msgpack()),
            "83a474797065a56f72646572a66f72646572739287a16100a162c3a170a53630313233a173a5302e303031a172c2a17481a56c696d697481a3746966a3416c6fa163d9223078303030303030303030303030303030313030303030303030303030303030303287a16100a162c2a170a736303132342e35a173a4302e3235a172c2a17481a56c696d697481a3746966a3477463a163d92230783030303030303030303030303030303130303030303030303030303066666666a867726f7570696e67a26e61"
        );
        assert_eq!(
            hex::encode(action_hash(&order, NONCE, None)),
            "fc406b3b6176f51ca3cad09def97621cba28c63261d8f1355c035c724e9ce48f"
        );
        assert_signs(
            &order,
            true,
            None,
            "0xaf855b27b7b054c303d47d0f2bec2fd8f060f8a684e44caa1c68f9a7759356a",
            "0x7a3323f423fb189136d4dfbb9739b4cb7be7c12aa4e2ea1457930f65fac92a07",
            27,
        );
        assert_signs(
            &order,
            false,
            None,
            "0x1e6e92f1773fc27cd766e727a41cdad66a8246df5b8ab861ec9fa0b7bf263ea4",
            "0x50cb466b06af828342a05a648d6d19fa563a1109809992285e885b38c21ae4a6",
            27,
        );
    }

    #[test]
    fn signs_cancels_and_leverage_as_the_hyperliquid_sdk_does() {
        let by_cloid = cancel_by_cloid_action();
        assert_eq!(
            hex::encode(by_cloid.msgpack()),
            "82a474797065ad63616e63656c4279436c6f6964a763616e63656c739182a5617373657400a5636c6f6964d92230783030303030303030303030303030303130303030303030303030303030303032"
        );
        assert_signs(
            &by_cloid,
            true,
            None,
            "0xa5b75222adff73ff2d8e71dc8bd18ada3cf8358dd1fef3dd8d7be3dff7196aee",
            "0x19c5ef1cb384d24715583bd1acbe5cd048144a7414c80ea52fc65b2092932c1d",
            28,
        );
        let cancel = cancel_action();
        assert_eq!(
            hex::encode(cancel.msgpack()),
            "82a474797065a663616e63656ca763616e63656c739182a16100a16fcf0000008ea4f754c4"
        );
        assert_signs(
            &cancel,
            false,
            None,
            "0x798e9268164be3cd5c84594b78c624a05d5d485863ce276cbb4d8e38293a1bc5",
            "0x21b60cc8b566e078ff65776a57799007ac1c68758b6f96e96244869448b507eb",
            28,
        );
        let leverage = leverage_action();
        assert_eq!(
            hex::encode(leverage.msgpack()),
            "84a474797065ae7570646174654c65766572616765a5617373657400a7697343726f7373c3a86c6576657261676505"
        );
        assert_signs(
            &leverage,
            true,
            None,
            "0xedd3ea998f583dcd20222b208f8d6635b7836fc9c960cff3ebfafe47ffc55371",
            "0xef066c44eb48746d48174b44e876e837e613b8fbd2daa3a68742baf461a55e5",
            28,
        );
        assert_eq!(
            hex::encode(action_hash(&leverage, NONCE, Some(NONCE + 5000))),
            "a1a753a14fabfe9868b5e7e802d4bc369a700872d70a0a74939d105902a1ca1b"
        );
        assert_signs(
            &leverage,
            true,
            Some(NONCE + 5000),
            "0xe714769129c7c854ca1303c08cd5f6b66c8e242653e5260a15dd136dc731385a",
            "0x252dab3049609cb27eb3b1606a0740841adbc189027cc295e1281d05b0f8b42a",
            27,
        );
        let fast_by_cloid = Wire::Map(vec![
            ("type", Wire::str("cancelByCloid")),
            (
                "cancels",
                Wire::Array(vec![Wire::Map(vec![
                    ("asset", Wire::UInt(0)),
                    ("cloid", cloid("0x00000000000000010000000000000002")),
                ])]),
            ),
            ("f", Wire::Bool(true)),
        ]);
        assert_eq!(
            hex::encode(fast_by_cloid.msgpack()),
            "83a474797065ad63616e63656c4279436c6f6964a763616e63656c739182a5617373657400a5636c6f6964d92230783030303030303030303030303030303130303030303030303030303030303032a166c3"
        );
        assert!(fast_by_cloid.to_json().ends_with(r#","f":true}"#));
    }

    #[test]
    fn the_payload_carries_the_action_nonce_and_signature_in_order() {
        let mut signer = signer(true);
        let signed = signer.sign(leverage_action(), NONCE).unwrap();
        assert_eq!(signed.nonce, NONCE);
        let json: serde_json::Value = serde_json::from_str(&signed.payload().to_json()).unwrap();
        assert_eq!(json["action"]["type"], "updateLeverage");
        assert_eq!(json["nonce"], NONCE);
        assert_eq!(json["signature"]["v"], 28);
        // Both words are written in full, leading zeros included.
        assert_eq!(
            json["signature"]["s"],
            "0x0ef066c44eb48746d48174b44e876e837e613b8fbd2daa3a68742baf461a55e5"
        );
        assert!(json["vaultAddress"].is_null());
        assert!(
            signed
                .payload()
                .to_json()
                .starts_with(r#"{"action":{"type":"updateLeverage","asset":0,"#)
        );
        let mut direct = String::new();
        signed.write_payload_json(&mut direct);
        assert_eq!(direct, serde_json::to_string(&signed.payload()).unwrap());
    }

    /// The SDK's `test_l1_action_signing_matches` and
    /// `test_l1_action_signing_matches_with_vault`: one dummy action and key,
    /// nonce 0, signed for the key's own account and for the sub-account
    /// `0x1719…75ea`, on mainnet and testnet.
    #[test]
    fn signs_for_a_vault_as_the_hyperliquid_sdk_does() {
        const SDK_KEY: &str = "0x0123456789012345678901234567890123456789012345678901234567890123";
        const VAULT: &str = "0x1719884eb866cb12b2287399b15f7db5e7d775ea";
        // `{"type": "dummy", "num": float_to_int_for_hashing(1000)}`.
        let dummy = Wire::Map(vec![
            ("type", Wire::str("dummy")),
            ("num", Wire::UInt(100_000_000_000)),
        ]);
        for (vault, mainnet, r, s, v) in [
            (
                None,
                true,
                "0x53749d5b30552aeb2fca34b530185976545bb22d0b3ce6f62e31be961a59298",
                "0x755c40ba9bf05223521753995abb2f73ab3229be8ec921f350cb447e384d8ed8",
                27,
            ),
            (
                None,
                false,
                "0x542af61ef1f429707e3c76c5293c80d01f74ef853e34b76efffcb57e574f9510",
                "0x17b8b32f086e8cdede991f1e2c529f5dd5297cbe8128500e00cbaf766204a613",
                28,
            ),
            (
                Some(VAULT),
                true,
                "0x3c548db75e479f8012acf3000ca3a6b05606bc2ec0c29c50c515066a326239",
                "0x4d402be7396ce74fbba3795769cda45aec00dc3125a984f2a9f23177b190da2c",
                28,
            ),
            (
                Some(VAULT),
                false,
                "0xe281d2fb5c6e25ca01601f878e4d69c965bb598b88fac58e475dd1f5e56c362b",
                "0x7ddad27e9a238d045c035bc606349d075d5c5cd00a6cd1da23ab5c39d4ef0f60",
                27,
            ),
        ] {
            let mut signer = HyperliquidSigner::new(SDK_KEY, mainnet).unwrap();
            if let Some(vault) = vault {
                signer.trade_vault(vault).unwrap();
            }
            let signature = signer.sign_with_nonce(&dummy, 0, None).unwrap();
            assert_eq!(
                signature,
                Signature {
                    r: word(r),
                    s: word(s),
                    v
                },
                "vault={vault:?} mainnet={mainnet}"
            );
        }
    }

    #[test]
    fn the_payload_names_the_vault_traded() {
        let mut signer = signer(true);
        signer
            .trade_vault("0x1719884EB866cb12B2287399B15F7DB5E7d775EA")
            .unwrap();
        let signed = signer.sign(leverage_action(), NONCE).unwrap();
        let json: serde_json::Value = serde_json::from_str(&signed.payload().to_json()).unwrap();
        assert_eq!(
            json["vaultAddress"],
            "0x1719884eb866cb12b2287399b15f7db5e7d775ea"
        );
        assert!(json["expiresAfter"].is_null());
        let mut direct = String::new();
        signed.write_payload_json(&mut direct);
        assert_eq!(direct, serde_json::to_string(&signed.payload()).unwrap());
        assert!(signer.trade_vault("0x1234").is_err());
    }

    #[test]
    fn placement_expiry_is_signed_and_noop_preserves_the_action_clock() {
        let mut wallet = signer(false);
        let expiry = Some(NONCE + 10_000);
        let order = wallet.sign_fresh(order_action(), NONCE, expiry).unwrap();
        let expected = signer(false)
            .sign_with_nonce(&order.action, NONCE, expiry)
            .unwrap();
        assert_eq!(order.signature, expected);
        let mut direct = String::new();
        order.write_payload_json(&mut direct);
        assert_eq!(direct, serde_json::to_string(&order.payload()).unwrap());
        let noop = wallet.invalidate(order.nonce).unwrap();
        assert_eq!(noop.nonce, NONCE);
        assert_eq!(noop.expires_after, None);
        assert_ne!(order.signature.r, noop.signature.r);
        assert_eq!(
            wallet.sign(cancel_action(), NONCE).unwrap().nonce,
            NONCE + 1
        );
    }

    #[test]
    fn action_nonces_never_repeat_even_when_the_clock_does() {
        let mut signer = signer(true);
        let mut nonces = Vec::new();
        for now_ms in [NONCE, NONCE, NONCE, NONCE - 10, NONCE + 1, NONCE + 100] {
            nonces.push(signer.sign(leverage_action(), now_ms).unwrap().nonce);
        }
        assert_eq!(
            nonces,
            [
                NONCE,
                NONCE + 1,
                NONCE + 2,
                NONCE + 3,
                NONCE + 4,
                NONCE + 100
            ]
        );
    }

    #[test]
    fn every_signature_takes_its_own_ecdsa_nonce() {
        // Same action, new action nonce: a new digest, so a new `k` and `r`.
        let mut signer = signer(true);
        let mut seen = std::collections::HashSet::new();
        for step in 0..500 {
            let signed = signer.sign(cancel_by_cloid_action(), NONCE + step).unwrap();
            assert!(seen.insert(signed.signature.r), "r repeated at {step}");
        }
        // Signing one digest twice is deterministic: the same signature.
        let first = signer
            .sign_with_nonce(&order_action(), NONCE, None)
            .unwrap();
        let again = signer
            .sign_with_nonce(&order_action(), NONCE, None)
            .unwrap();
        assert_eq!(first, again);
    }

    #[test]
    fn the_guard_refuses_an_r_reused_over_another_digest() {
        let mut guard = SignatureGuard::new(2);
        let (r1, r2, r3) = ([1; 32], [2; 32], [3; 32]);
        let (d1, d2) = ([10; 32], [20; 32]);
        guard.check(&r1, &d1).unwrap();
        guard.check(&r1, &d1).unwrap();
        let error = guard.check(&r1, &d2).unwrap_err();
        assert!(error.contains("reuses the ECDSA nonce"), "{error}");
        guard.check(&r2, &d2).unwrap();
        // Past its capacity the guard forgets the oldest.
        guard.check(&r3, &d2).unwrap();
        guard.check(&r1, &d2).unwrap();
    }
}
