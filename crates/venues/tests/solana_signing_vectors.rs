//! The Solana signer, PDA derivation and transaction wire format against
//! independently computed vectors.
//!
//! Every expected value below was computed by the Solana SDK itself
//! (`solana-sdk` 3.0.0, `solana-message` 3.1.0, and the ATA interface), which
//! this crate does not depend on: `tests/vectors/gen_solana_vectors.rs` is
//! the program, and its output is pinned here. Pinned:
//!
//! - the public key and an Ed25519 signature for a known seed;
//! - program derived addresses: an associated token account and Phoenix
//!   Eternal PDAs, with their bump seeds;
//! - compact-u16 lengths at each byte boundary;
//! - a legacy and a v0 transaction (ComputeBudget, a System transfer, and a
//!   custom instruction with a second, readonly signer and a duplicate
//!   account), byte for byte, with signatures checked by `verify_strict`.

use ed25519_dalek::{Signature as DalekSignature, VerifyingKey};
use monte_venues::solana::{
    AccountMeta, AddressLookupTableAccount, Instruction, Message, MessageV0, Pubkey,
    SYSTEM_PROGRAM_ID, Signature, SolanaSigner, Transaction, VersionedMessage, compute_budget,
    encode_short_vec_len,
};

/// RFC 8032 section 7.1, TEST 1: a published test key. It holds nothing and
/// must never be funded.
const RFC8032_TEST1_SEED: &str = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";
const PAYER: &str = "FVen3X669xLzsi6N2V91DoiyzHzg1uAgqiT8jZ9nS96Z";
/// The key for the seed `[0x42; 32]`, also a throwaway test key.
const SECOND_SIGNER: &str = "3F5qRPtKg8GhGNnbd3qCj6nVJxWsGxq7pvH84okYLAqf";
const HELLO_SIGNATURE: &str =
    "8iLaS6NyJqXP8rVwdu6VjkeE8ZkdkijHnb6vQc21LCv28kaXRq4bhcHNCJELAS3RYgwoJYhtM2mJfipABeT1UZu";

const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const ASSOCIATED_TOKEN_PROGRAM: &str = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL";
const PHOENIX_ETERNAL_PROGRAM: &str = "EtrnLzgbS7nMMy5fbD42kXiUzGg8XQzJ972Xtk1cjWih";

const LEGACY_TX: &str = "02b38bbbca62dd71b01b3281a3042b8119ac7294be5941c22995024505968786901779c8000dd293f57c9b9f2fa279b0514ac6c5053d8c95b1cfffe9b21217fc0625b8336c095f1686942c2a942c15f87dff2575326c81ed9a3ada99cfa9c7c97de9821adf80c4a238238d63ed105a6e84f3c297b024b3178e5f688e5cab689e0402010408d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a2152f8d19b791d24453242e15f2eab6cb7cffa7b6a5ed30097960e069881db12070707070707070707070707070707070707070707070707070707070707070756efd0856599b84f9cd9929b4100f8e1420fa9d93161ab668835d25041881b4b00000000000000000000000000000000000000000000000000000000000000000306466fe5211732ffecadba72c39be7bc8ce5bbc5f7126b2c439b3a400000001daf2f5c33d26c9b55ff98f9377adc2fc612029fc9230d5925a8e1a45a4e47cace70d6fb568e43ebfc964a90156c3be9563b0817067cab694ebc83efddb37e8603030303030303030303030303030303030303030303030303030303030303030405000502400d0300050009031027000000000000040200020c02000000e8030000000000000705000106030203010203";
const LEGACY_SIGNATURE: &str =
    "4bCjprphMV1AD855Aq8RswkHCQKr13F5rQbf9QtP2xGFHiqWcd4ZReqZrewJXRouhZjpccXgkyCRAkNTL11nRmDF";

const V0_TX: &str = "02c0f846f9eaf662f27a7a997b1f010ee86b98ff48632b2a4d8da303a9846ddd19035c8bff3773d3cd83e7bca3b32bc4667b1609fbb4b0fc008b16cc6ce1ec610e8485cf54924b288591e7cff05998396587f42796058da7c617e695147ff4203afa4ee7674e978fa8c10a27ff967301a3a4e56d038799d947974d8063afb4ad028002010306d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a2152f8d19b791d24453242e15f2eab6cb7cffa7b6a5ed30097960e069881db12070707070707070707070707070707070707070707070707070707070707070700000000000000000000000000000000000000000000000000000000000000000306466fe5211732ffecadba72c39be7bc8ce5bbc5f7126b2c439b3a40000000ce70d6fb568e43ebfc964a90156c3be9563b0817067cab694ebc83efddb37e8603030303030303030303030303030303030303030303030303030303030303030404000502400d0300040009031027000000000000030200020c02000000e803000000000000050500010706020301020301050505050505050505050505050505050505050505050505050505050505050501010102";
const V0_SIGNATURE: &str =
    "4rmbgsvRGV4SpcsxdpcCj6sntUw9PVJHTyjYyAFuS1aJeoVzKxfmqkrhyRaetkPQ7JRRuQyAgjpVhWiUdaqkatDK";

const BLOCKHASH: [u8; 32] = [3; 32];

fn unhex(text: &str) -> Vec<u8> {
    assert!(text.len().is_multiple_of(2), "{text}");
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn key(text: &str) -> Pubkey {
    text.parse().unwrap()
}

fn payer() -> SolanaSigner {
    SolanaSigner::from_seed(unhex(RFC8032_TEST1_SEED).try_into().unwrap())
}

fn second_signer() -> SolanaSigner {
    SolanaSigner::from_seed([0x42; 32])
}

fn eternal_pda(seeds: &[&[u8]]) -> (Pubkey, u8) {
    Pubkey::find_program_address(seeds, &key(PHOENIX_ETERNAL_PROGRAM)).unwrap()
}

fn global_config() -> Pubkey {
    eternal_pda(&[b"global"]).0
}

fn trader() -> Pubkey {
    eternal_pda(&[b"trader", payer().pubkey().as_bytes(), &[0, 0]]).0
}

fn recipient() -> Pubkey {
    Pubkey([7; 32])
}

/// A System transfer, written out so the test does not trust a helper.
fn transfer(from: Pubkey, to: Pubkey, lamports: u64) -> Instruction {
    let mut data = 2u32.to_le_bytes().to_vec();
    data.extend(lamports.to_le_bytes());
    Instruction {
        program_id: SYSTEM_PROGRAM_ID,
        accounts: vec![AccountMeta::new(from, true), AccountMeta::new(to, false)],
        data,
    }
}

/// The oracle's instructions: the payer appears three times and the
/// recipient twice, once writable and once readonly.
fn instructions() -> Vec<Instruction> {
    let payer = payer().pubkey();
    vec![
        compute_budget::set_compute_unit_limit(200_000),
        compute_budget::set_compute_unit_price(10_000),
        transfer(payer, recipient(), 1_000),
        Instruction {
            program_id: key(PHOENIX_ETERNAL_PROGRAM),
            accounts: vec![
                AccountMeta::new(payer, true),
                AccountMeta::new_readonly(second_signer().pubkey(), true),
                AccountMeta::new_readonly(global_config(), false),
                AccountMeta::new(trader(), false),
                AccountMeta::new_readonly(recipient(), false),
            ],
            data: vec![1, 2, 3],
        },
    ]
}

/// Check every signature against its signer's key over the message bytes.
fn verify(tx: &Transaction) {
    let message = tx.message.serialize();
    let signers = &tx.message.static_account_keys()[..tx.signatures.len()];
    for (signature, signer) in tx.signatures.iter().zip(signers) {
        VerifyingKey::from_bytes(signer.as_bytes())
            .unwrap()
            .verify_strict(&message, &DalekSignature::from_bytes(signature.as_bytes()))
            .unwrap();
    }
}

#[test]
fn the_rfc8032_test_key_has_the_independently_computed_pubkey_and_signature() {
    let signer = payer();
    assert_eq!(signer.pubkey(), key(PAYER));
    assert_eq!(second_signer().pubkey(), key(SECOND_SIGNER));
    let signature = signer.sign(b"hello solana");
    assert_eq!(signature.to_string(), HELLO_SIGNATURE);
    assert_eq!(HELLO_SIGNATURE.parse::<Signature>().unwrap(), signature);
    // Debug shows the public key, never the seed.
    let debug = format!("{signer:?}");
    assert!(debug.contains(PAYER), "{debug}");
    assert!(!debug.contains(RFC8032_TEST1_SEED), "{debug}");
}

#[test]
fn an_associated_token_account_derives_to_the_sdk_address() {
    let (ata, bump) = Pubkey::find_program_address(
        &[
            payer().pubkey().as_bytes(),
            key(TOKEN_PROGRAM).as_bytes(),
            key(USDC_MINT).as_bytes(),
        ],
        &key(ASSOCIATED_TOKEN_PROGRAM),
    )
    .unwrap();
    assert_eq!(
        (ata, bump),
        (key("HU2S9ByyqbnCD2SVfvr9qoLtDTtyTnMZoMaw1xpr6cTb"), 255)
    );
}

#[test]
fn phoenix_eternal_pdas_derive_to_the_sdk_addresses() {
    assert_eq!(
        eternal_pda(&[b"global"]),
        (key("2zskx2iyCvb6Stg7RBZkt1f6MrF4dpYtMG3yMvKwqtUZ"), 255)
    );
    assert_eq!(
        eternal_pda(&[b"vault", key(USDC_MINT).as_bytes()]),
        (key("5G4eP6BpJ8rdk82N7KnywDzJ26v5etx3NG7ijETgQqax"), 255)
    );
    // Bump 253: the search skips two on-curve addresses first.
    let authority = payer().pubkey();
    let trader_seeds: [&[u8]; 3] = [b"trader", authority.as_bytes(), &[0, 0]];
    assert_eq!(
        eternal_pda(&trader_seeds),
        (key("6rNA164Xsz14mkip2w9qVnq9NdtvRBmrBQ93cBLqa4pr"), 253)
    );
    let program = key(PHOENIX_ETERNAL_PROGRAM);
    for bump in [255u8, 254] {
        let seeds: [&[u8]; 4] = [trader_seeds[0], trader_seeds[1], trader_seeds[2], &[bump]];
        assert!(Pubkey::create_program_address(&seeds, &program).is_err());
    }
}

#[test]
fn compact_u16_lengths_match_the_sdk_at_every_byte_boundary() {
    for (len, expected) in [
        (0, "00"),
        (1, "01"),
        (127, "7f"),
        (128, "8001"),
        (16_383, "ff7f"),
        (16_384, "808001"),
        (65_535, "ffff03"),
    ] {
        let mut out = Vec::new();
        encode_short_vec_len(len, &mut out).unwrap();
        assert_eq!(hex(&out), expected, "{len}");
    }
    assert!(encode_short_vec_len(65_536, &mut Vec::new()).is_err());
}

#[test]
fn a_legacy_transaction_serializes_and_signs_to_the_sdk_bytes() {
    let message = Message::compile(payer().pubkey(), &instructions(), BLOCKHASH).unwrap();
    let tx = Transaction::sign(
        VersionedMessage::Legacy(message),
        &[&second_signer(), &payer()],
    )
    .unwrap();
    assert_eq!(hex(&tx.serialize()), LEGACY_TX);
    assert_eq!(tx.signature().to_string(), LEGACY_SIGNATURE);
    verify(&tx);
}

#[test]
fn a_v0_transaction_with_a_lookup_table_serializes_and_signs_to_the_sdk_bytes() {
    let table = AddressLookupTableAccount {
        key: Pubkey([5; 32]),
        addresses: vec![Pubkey([8; 32]), trader(), global_config()],
    };
    let message =
        MessageV0::compile(payer().pubkey(), &instructions(), &[table], BLOCKHASH).unwrap();
    // The trader account loads as writable index 1, the global config as
    // readonly index 2; signers and programs stay static.
    assert_eq!(message.address_table_lookups.len(), 1);
    assert_eq!(message.address_table_lookups[0].writable_indexes, vec![1]);
    assert_eq!(message.address_table_lookups[0].readonly_indexes, vec![2]);
    let tx =
        Transaction::sign(VersionedMessage::V0(message), &[&payer(), &second_signer()]).unwrap();
    assert_eq!(hex(&tx.serialize()), V0_TX);
    assert_eq!(tx.signature().to_string(), V0_SIGNATURE);
    verify(&tx);
}

#[test]
fn a_signature_does_not_verify_for_a_message_one_byte_away() {
    let tx = Transaction::new_signed(
        &payer(),
        &[transfer(payer().pubkey(), recipient(), 1)],
        BLOCKHASH,
    )
    .unwrap();
    verify(&tx);
    let mut other = tx.message.serialize();
    *other.last_mut().unwrap() ^= 1;
    let key = VerifyingKey::from_bytes(payer().pubkey().as_bytes()).unwrap();
    assert!(
        key.verify_strict(
            &other,
            &DalekSignature::from_bytes(tx.signature().as_bytes())
        )
        .is_err()
    );
}
