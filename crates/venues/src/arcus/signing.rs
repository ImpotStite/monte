//! Arcus request signing: Ed25519 over compact JSON with sorted keys.
//!
//! Orders and cancels sign their own fields in the venue's integer units.
//! Every other request signs `timestamp + action + body`. A request sent on a
//! session-mode WebSocket also signs that connection's `session_id`, which is
//! never sent, so it cannot be replayed on another connection.
use ed25519_dalek::{Signer, SigningKey};
use monte_core::Side;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

/// An API key: an Ed25519 private key whose public key is the key's ID.
#[derive(Clone)]
pub struct ArcusKey {
    signing: SigningKey,
    api_key: String,
}

impl ArcusKey {
    pub fn from_hex(private_key: &str) -> Result<Self, String> {
        let text = private_key.trim();
        let mut seed = zeroize::Zeroizing::new([0u8; 32]);
        hex::decode_to_slice(text.strip_prefix("0x").unwrap_or(text), &mut *seed)
            .map_err(|_| "the Arcus private key is not 32 bytes of hex".to_owned())?;
        let signing = SigningKey::from_bytes(&seed);
        let api_key = hex::encode(signing.verifying_key().as_bytes());
        Ok(Self { signing, api_key })
    }

    /// A key for reads, which are not signed.
    pub(super) fn unused() -> Self {
        let signing = SigningKey::from_bytes(&[0; 32]);
        Self {
            signing,
            api_key: String::new(),
        }
    }

    /// The public key in hex, which names the key to the venue.
    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    pub(super) fn sign(&self, message: &str) -> String {
        hex::encode(self.signing.sign(message.as_bytes()).to_bytes())
    }
}

impl std::fmt::Debug for ArcusKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArcusKey")
            .field("api_key", &self.api_key)
            .finish_non_exhaustive()
    }
}

/// The trading account: a wallet address, in lower case, and one of its
/// subaccounts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArcusAccount {
    address: String,
    pub index: u8,
}

impl ArcusAccount {
    pub fn new(address: &str, index: u8) -> Result<Self, String> {
        let address = address.trim().to_ascii_lowercase();
        let digits = address.strip_prefix("0x").unwrap_or_default();
        if digits.len() != 40 || !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("invalid Arcus account address {address}"));
        }
        if index > 9 {
            return Err(format!("Arcus account index {index} is above 9"));
        }
        Ok(Self { address, index })
    }

    pub fn address(&self) -> &str {
        &self.address
    }
}

/// Request timestamps in nanoseconds. The venue takes each one once.
#[derive(Debug, Default)]
pub(super) struct RequestClock(AtomicU64);

impl RequestClock {
    pub(super) fn next(&self) -> u64 {
        let now = crate::worker::now_timestamp_ns();
        let last = self
            .0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                Some(now.max(last + 1))
            })
            .expect("always updates");
        now.max(last + 1)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TimeInForce {
    /// Rests until canceled or expired, and can take on arrival.
    Gtt,
    Ioc,
    /// Post-only: "add liquidity only".
    Alo,
}

impl TimeInForce {
    pub(super) fn wire(self) -> &'static str {
        match self {
            Self::Gtt => "GTT",
            Self::Ioc => "IOC",
            Self::Alo => "ALO",
        }
    }

    fn code(self) -> u8 {
        match self {
            Self::Gtt => 0,
            Self::Ioc => 2,
            Self::Alo => 3,
        }
    }
}

/// A placement in the venue's integer units.
#[derive(Clone, Copy, Debug)]
pub(super) struct Placement<'a> {
    pub(super) market_id: u32,
    pub(super) client_id: &'a str,
    pub(super) good_til_us: u64,
    /// Multiples of the market's `tickSize`, whatever tier the price is in.
    pub(super) price_ticks: u64,
    pub(super) size_steps: u64,
    pub(super) side: Side,
    pub(super) time_in_force: TimeInForce,
}

fn session(session_id: Option<&str>) -> String {
    session_id.map_or_else(String::new, |id| format!(r#""sid":"{id}","#))
}

/// `timestamp` is the request's own, in nanoseconds.
pub(super) fn placement_message(
    account: &ArcusAccount,
    order: &Placement<'_>,
    timestamp: u64,
    session_id: Option<&str>,
) -> String {
    let mut message = String::with_capacity(320);
    write!(
        message,
        r#"{{"ad":"{}","ai":{},"c":"{}","ct":{timestamp},"g":{},"m":{},"op":1,"p":{},"q":{},"r":0,"s":{},{}"t":{},"v":1}}"#,
        account.address,
        account.index,
        order.client_id,
        order.good_til_us * 1_000,
        order.market_id,
        order.price_ticks,
        order.size_steps,
        u8::from(order.side == Side::Sell),
        session(session_id),
        order.time_in_force.code(),
    )
    .expect("writes to a String");
    message
}

pub(super) fn cancel_message(
    account: &ArcusAccount,
    market_id: u32,
    order_id: &str,
    timestamp: u64,
    session_id: Option<&str>,
) -> String {
    format!(
        r#"{{"ad":"{}","ai":{},"ct":{timestamp},"id":"{order_id}","m":{market_id},"op":2,{}"v":1}}"#,
        account.address,
        account.index,
        session(session_id),
    )
}

/// A REST request that is not an order. `body` is compact with sorted keys.
pub(super) fn action_message(action: &str, body: &str, timestamp: u64) -> String {
    format!("{timestamp}{action}{body}")
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEED: &str = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";

    fn account() -> ArcusAccount {
        ArcusAccount::new("0xABCDEF0123456789abcdef0123456789ABCDEF01", 3).unwrap()
    }

    fn placement(side: Side, time_in_force: TimeInForce) -> Placement<'static> {
        Placement {
            market_id: 1,
            client_id: "monte-1",
            good_til_us: 1_801_875_970_000_000,
            price_ticks: 478_950,
            size_steps: 100_000,
            side,
            time_in_force,
        }
    }

    /// The first RFC 8032 test vector.
    #[test]
    fn the_public_key_is_the_key_id() {
        let key = ArcusKey::from_hex(SEED).unwrap();
        assert_eq!(
            key.api_key(),
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
        );
        assert!(key.sign("").starts_with("e5564300c360ac729086e2cc806e828a"));
        assert!(!format!("{key:?}").contains("9d61"));
        for bad in ["", "0x12", "zz"] {
            assert!(ArcusKey::from_hex(bad).is_err(), "{bad}");
        }
    }

    /// The layouts in Arcus's Authentication page, accepted by its testnet on
    /// 2026-12-28 both with and without a session.
    #[test]
    fn messages_sort_their_keys_and_bind_the_session() {
        assert_eq!(
            placement_message(
                &account(),
                &placement(Side::Buy, TimeInForce::Alo),
                7,
                Some("s1")
            ),
            r#"{"ad":"0xabcdef0123456789abcdef0123456789abcdef01","ai":3,"c":"monte-1","ct":7,"g":1801875970000000000,"m":1,"op":1,"p":478950,"q":100000,"r":0,"s":0,"sid":"s1","t":3,"v":1}"#
        );
        assert_eq!(
            placement_message(
                &account(),
                &placement(Side::Sell, TimeInForce::Ioc),
                7,
                None
            ),
            r#"{"ad":"0xabcdef0123456789abcdef0123456789abcdef01","ai":3,"c":"monte-1","ct":7,"g":1801875970000000000,"m":1,"op":1,"p":478950,"q":100000,"r":0,"s":1,"t":2,"v":1}"#
        );
        assert_eq!(
            cancel_message(&account(), 1, "38ad1d62154342e3", 8, Some("s1")),
            r#"{"ad":"0xabcdef0123456789abcdef0123456789abcdef01","ai":3,"ct":8,"id":"38ad1d62154342e3","m":1,"op":2,"sid":"s1","v":1}"#
        );
        assert_eq!(
            cancel_message(&account(), 1, "38ad1d62154342e3", 8, None),
            r#"{"ad":"0xabcdef0123456789abcdef0123456789abcdef01","ai":3,"ct":8,"id":"38ad1d62154342e3","m":1,"op":2,"v":1}"#
        );
        assert_eq!(
            action_message("scheduleCancel", r#"{"a":1}"#, 9),
            r#"9scheduleCancel{"a":1}"#
        );
    }

    #[test]
    fn request_timestamps_never_repeat() {
        let clock = RequestClock::default();
        let mut last = 0;
        for _ in 0..10_000 {
            let next = clock.next();
            assert!(next > last);
            last = next;
        }
    }

    #[test]
    fn accounts_are_validated_and_lower_cased() {
        assert_eq!(
            account().address(),
            "0xabcdef0123456789abcdef0123456789abcdef01"
        );
        assert!(ArcusAccount::new("0x12", 0).is_err());
        assert!(ArcusAccount::new("0xabcdef0123456789abcdef0123456789abcdef01", 10).is_err());
    }
}
