use super::super::relay::tests::{WALLET, broadcast, hash, login_script, mock_relay};
use super::*;
use crate::evm::hex::parse_address;
use crate::mock_rpc::mock_rpc;

const MAINNET_CORE: &str = "0x264123a9B96Cc1193944cC25C188f1bD3dFa670e";
const MAINNET_WALLET: &str = "0xa478b5a38aabDf8b31f0ec7443a274162214Cd18";
/// Address of private key 2, the owner in these tests; key 1 trades.
const OWNER: &str = "0x2b5ad5c4795c026514f8317c7a215e218dccd6cf";

fn key(n: u8) -> String {
    format!("{n:064x}")
}

fn word(value: u128) -> Value {
    json!({"result": format!("0x{value:064x}")})
}

// Expected values below come from viem's `hashTypedData` / `signTypedData`
// over the Kuru TS SDK's `AuthorizeAccountSigner` type, and its
// `hashAuthorization` / `signAuthorization`.
#[test]
fn the_grant_matches_the_sdk_typed_data() {
    let owner = EvmLocalSigner::from_private_key_hex(&key(2)).unwrap();
    let grant = Grant {
        account_core: parse_address(MAINNET_CORE).unwrap(),
        chain_id: 143,
        owner: owner.address(),
        signer: parse_address(WALLET).unwrap(),
        nonce: 4,
        expiry: 0, // Preserve the original SDK reference vector.
        deadline: 1_720_000_300,
    };
    assert_eq!(
        hex::encode(grant.digest()),
        "3fa3adf30b7a73d9820d210b62aebbb0c1ff34158a1410da3c0a3209f5a5243f"
    );
    let signature = owner.sign_digest(&grant.digest()).unwrap();
    assert_eq!(
        hex::encode(signature),
        "3113322716c41576ecf0430740ae202574c3cf8c3a8106ba27b96255e58793b1\
         736c26b18efaf25293e9503389a4a4b81ddaeab4857b47bc48b74d99135d4e8c1c"
    );
    let payload = grant.payload(&signature);
    assert_eq!(payload["account"], OWNER);
    assert_eq!(payload["authorizer"], OWNER);
    assert_eq!(payload["signer"], WALLET);
    assert_eq!(payload["permissions"], "1");
    assert_eq!(
        grant.verify_signature(&hex::encode(signature)).unwrap(),
        signature
    );
    let timed = Grant {
        expiry: 1_720_086_400,
        ..grant
    };
    assert!(timed.verify_signature(&hex::encode(signature)).is_err());
    let timed_signature = owner.sign_digest(&timed.digest()).unwrap();
    assert_eq!(timed.typed_data()["message"]["expiry"], "1720086400");
    assert_eq!(timed.payload(&timed_signature)["expiry"], "1720086400");
    assert!(timed.verify_signature("bad").is_err());
}

#[test]
fn the_delegation_matches_the_sdk_authorization() {
    let delegate = parse_address(MAINNET_WALLET).unwrap();
    assert_eq!(
        hex::encode(delegation_digest(143, delegate, 7)),
        "6e96b8503e3689ec7c2f5b54b0e0bbd78ffa0ae209332ae13bc8d94140f8ddd6"
    );
    // A zero nonce encodes as the empty string, not a zero byte.
    assert_eq!(
        hex::encode(delegation_digest(143, delegate, 0)),
        "1a5d777e53e065e8d429bf3edb55c14962211a796d7bd5b7b22e33385c61f2f5"
    );
    let trader = EvmLocalSigner::from_private_key_hex(&key(1)).unwrap();
    let signed = delegation_json(&trader, 143, delegate, 7).unwrap();
    assert_eq!(
        signed,
        json!({
            "authority": WALLET,
            "chainId": "143",
            "delegate": "0xa478b5a38aabdf8b31f0ec7443a274162214cd18",
            "nonce": "7",
            "yParity": "0",
            "r": "0x34eaacf807df9f30f596631284e69a37c3a8d78bf7408f3148111bd3e62b71fd",
            "s": "0x71ea026c9f8d127f2776e73c5756e11bb9405201ac23a3f09542967cbe2490e9",
        })
    );
}

#[test]
fn an_owner_private_key_passed_as_an_address_is_never_echoed() {
    let error = Onboarding::new(
        "http://127.0.0.1:1",
        Some("http://relay".into()),
        Some(143),
        &format!("0x{}", key(2)),
        &key(1),
    )
    .err()
    .unwrap();
    assert_eq!(
        error.to_string(),
        "owner address must be a nonzero 0x-prefixed 20-byte address"
    );
}

#[test]
fn the_owner_key_cannot_be_its_own_trading_key() {
    let error = Onboarding::new(
        "http://127.0.0.1:1",
        Some("http://relay".into()),
        Some(143),
        WALLET,
        &key(1),
    )
    .err()
    .unwrap();
    assert!(error.message().contains("CannotAuthorizeOwner"), "{error}");
}

/// A fresh trading key: delegated and granted in one Relay request, logged
/// in wallet-only, then checked on chain.
#[test]
fn a_fresh_key_is_delegated_and_granted_in_one_relay_request() {
    let mut delegated = "0xef0100".to_owned();
    delegated.push_str(&MAINNET_WALLET[2..]);
    let (rpc_url, rpc_server) = mock_rpc(vec![
        // Plan: the owner's root, the key's code, its TRADE.
        ("eth_call", word(12)),
        ("eth_getCode", json!({"result": "0x"})),
        ("eth_call", word(0)),
        // Execute: the grant nonce and the key's 7702 nonce.
        ("eth_call", word(4)),
        ("eth_getTransactionCount", json!({"result": "0x7"})),
        // Then the receipt and the read-back.
        (
            "eth_getTransactionReceipt",
            json!({"result": {"status": "0x1"}}),
        ),
        ("eth_getCode", json!({"result": delegated})),
        ("eth_call", word(1)),
        ("eth_call", word(5)),
    ]);
    let mut script = login_script("2099-01-01T00:00:00Z");
    script.push(broadcast(&hash("aa")));
    let (relay_url, relay_server) = mock_relay(script);
    let onboarding = Onboarding::new(&rpc_url, Some(relay_url), Some(143), OWNER, &key(1)).unwrap();

    let plan = onboarding.plan().unwrap();
    assert_eq!(
        plan,
        OnboardPlan {
            chain_id: 143,
            owner: OWNER.to_owned(),
            trading_wallet: WALLET.to_owned(),
            account_id: 12,
            needs_delegation: true,
            needs_grant: true,
        }
    );
    assert!(onboarding.execute(&plan, 0, |_| unreachable!()).is_err());
    let mut expiry = Value::Null;
    let outcome = onboarding
        .execute(&plan, 2, |data| {
            assert_eq!(data["primaryType"], "AuthorizeAccountSigner");
            assert_eq!(data["message"]["signer"], WALLET);
            assert_eq!(data["message"]["authorizer"], OWNER);
            assert_eq!(data["domain"]["chainId"], 143);
            let message = &data["message"];
            expiry = message["expiry"].clone();
            let grant = Grant {
                account_core: parse_address(MAINNET_CORE).unwrap(),
                chain_id: 143,
                owner: parse_address(OWNER).unwrap(),
                signer: parse_address(WALLET).unwrap(),
                nonce: 4,
                expiry: expiry.as_str().unwrap().parse().unwrap(),
                deadline: message["deadline"].as_str().unwrap().parse().unwrap(),
            };
            assert_eq!(
                grant.expiry,
                grant.deadline - GRANT_DEADLINE_SECS + 2 * 86_400
            );
            let owner = EvmLocalSigner::from_private_key_hex(&key(2)).unwrap();
            Ok(hex::encode(owner.sign_digest(&grant.digest()).unwrap()))
        })
        .unwrap();

    assert_eq!(
        outcome,
        OnboardOutcome {
            tx_hash: hash("aa"),
            authorization_epoch: 5,
            grant_expiry: expiry.as_str().unwrap().parse().unwrap(),
        }
    );
    rpc_server.join().unwrap();
    let received = relay_server.join().unwrap();
    assert_eq!(received[1].body.get("uid"), None, "wallet-only login");
    let send = &received[2].body;
    assert_eq!(
        send["method"],
        "account_core.authorize_account_signer_by_sig"
    );
    // The socket is opened for the account the grant is for.
    assert_eq!(
        received[2].upgrade.as_deref(),
        Some("/relay/ws?account_id=12")
    );
    assert_eq!(send["payload"]["nonce"], "4");
    assert_eq!(send["payload"]["expiry"], expiry);
    assert!(
        format!("{outcome:?}").contains(expiry.as_str().unwrap()),
        "{outcome:?} lacks signed expiry"
    );
    assert_eq!(send["authorization7702"]["nonce"], "7");
    assert_eq!(send["authorization7702"]["authority"], WALLET);
}

/// A key already delegated elsewhere is refused before anything is signed.
#[test]
fn a_key_delegated_elsewhere_is_refused() {
    let elsewhere = format!("0xef0100{}", "11".repeat(20));
    let (rpc_url, rpc_server) = mock_rpc(vec![
        ("eth_call", word(12)),
        ("eth_getCode", json!({"result": elsewhere})),
    ]);
    let onboarding = Onboarding::new(
        &rpc_url,
        Some("http://127.0.0.1:1".into()),
        Some(143),
        OWNER,
        &key(1),
    )
    .unwrap();

    let error = onboarding.plan().unwrap_err();

    assert!(error.message().contains("fresh trading key"), "{error}");
    rpc_server.join().unwrap();
}

#[test]
fn an_owner_without_an_account_must_deposit_first() {
    let (rpc_url, rpc_server) = mock_rpc(vec![("eth_call", word(0))]);
    let onboarding = Onboarding::new(
        &rpc_url,
        Some("http://127.0.0.1:1".into()),
        Some(143),
        OWNER,
        &key(1),
    )
    .unwrap();

    let error = onboarding.plan().unwrap_err();

    assert!(error.message().contains("deposit"), "{error}");
    rpc_server.join().unwrap();
}

#[test]
fn an_active_delegated_key_does_not_renew_its_grant() {
    let delegated = format!("0xef0100{}", &MAINNET_WALLET[2..]);
    let (rpc_url, rpc_server) = mock_rpc(vec![
        ("eth_call", word(12)),
        ("eth_getCode", json!({"result": delegated})),
        ("eth_call", word(1)),
    ]);
    let onboarding = Onboarding::new(
        &rpc_url,
        Some("http://127.0.0.1:1".into()),
        Some(143),
        OWNER,
        &key(1),
    )
    .unwrap();
    let plan = onboarding.plan().unwrap();
    assert!(plan.is_done());
    let error = onboarding
        .execute(&plan, 2, |_| panic!("unexpected signing request"))
        .unwrap_err();
    rpc_server.join().unwrap();
    assert!(error.message().contains("expiry unchanged"), "{error}");
    assert!(error.message().contains("not renewed"), "{error}");
}
