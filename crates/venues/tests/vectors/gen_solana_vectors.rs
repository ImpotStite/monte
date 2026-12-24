//! Independent oracle for `tests/solana_signing_vectors.rs`.
//!
//! Not built by Cargo. It uses the Solana SDK, which `monte-venues` does
//! not depend on, so every value it prints is computed without this crate's
//! code. To rerun it, put it at `src/main.rs` of a scratch binary crate with
//! these dependencies, then `cargo run`:
//!
//! ```toml
//! solana-sdk = "=3.0.0"
//! solana-message = "=3.1.0"
//! solana-system-interface = { version = "=2.0.0", features = ["bincode"] }
//! solana-compute-budget-interface = { version = "=3.1.0", features = ["borsh"] }
//! spl-associated-token-account-interface = "=2.0.0"
//! solana-short-vec = "=3.3.0"
//! bincode = "1"
//! hex = "0.4"
//! ```

use solana_sdk::{
    hash::Hash,
    instruction::{AccountMeta, Instruction},
    message::{v0, AddressLookupTableAccount, Message, VersionedMessage},
    pubkey::Pubkey,
    signature::{Keypair, Signer},
    transaction::{Transaction, VersionedTransaction},
};
use solana_compute_budget_interface::ComputeBudgetInstruction;
use solana_short_vec::ShortU16;

fn main() {
    let seed: [u8; 32] = hex::decode("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60").unwrap().try_into().unwrap();
    let a = Keypair::new_from_array(seed);
    let b = Keypair::new_from_array([0x42; 32]);
    println!("A {}", a.pubkey());
    println!("B {}", b.pubkey());
    println!("sig(hello) {}", a.sign_message(b"hello solana"));

    let usdc: Pubkey = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".parse().unwrap();
    let token: Pubkey = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".parse().unwrap();
    let ata_prog: Pubkey = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL".parse().unwrap();
    let eternal: Pubkey = "EtrnLzgbS7nMMy5fbD42kXiUzGg8XQzJ972Xtk1cjWih".parse().unwrap();
    let (ata, ab) = Pubkey::find_program_address(&[a.pubkey().as_ref(), token.as_ref(), usdc.as_ref()], &ata_prog);
    let ata2 = spl_associated_token_account_interface::address::get_associated_token_address(&a.pubkey(), &usdc);
    assert_eq!(ata, ata2);
    println!("ata {} {}", ata, ab);
    let (global, gb) = Pubkey::find_program_address(&[b"global"], &eternal);
    println!("global {} {}", global, gb);
    let (trader, tb) = Pubkey::find_program_address(&[b"trader", a.pubkey().as_ref(), &[0, 0]], &eternal);
    println!("trader {} {}", trader, tb);
    let (vault, vb) = Pubkey::find_program_address(&[b"vault", usdc.as_ref()], &eternal);
    println!("vault {} {}", vault, vb);

    for n in [0u16, 1, 127, 128, 16383, 16384, 65535] {
        println!("short {} {}", n, hex::encode(bincode::serialize(&ShortU16(n)).unwrap()));
    }

    let recipient = Pubkey::new_from_array([7; 32]);
    let ixs = vec![
        ComputeBudgetInstruction::set_compute_unit_limit(200_000),
        ComputeBudgetInstruction::set_compute_unit_price(10_000),
        solana_system_interface::instruction::transfer(&a.pubkey(), &recipient, 1_000),
        Instruction {
            program_id: eternal,
            accounts: vec![
                AccountMeta::new(a.pubkey(), true),
                AccountMeta::new_readonly(b.pubkey(), true),
                AccountMeta::new_readonly(global, false),
                AccountMeta::new(trader, false),
                AccountMeta::new_readonly(recipient, false),
            ],
            data: vec![1, 2, 3],
        },
    ];
    let bh = Hash::new_from_array([3; 32]);
    let msg = Message::new_with_blockhash(&ixs, Some(&a.pubkey()), &bh);
    let tx = Transaction::new(&[&a, &b], msg.clone(), bh);
    println!("legacy_msg {}", hex::encode(msg.serialize()));
    println!("legacy_tx {}", hex::encode(bincode::serialize(&tx).unwrap()));
    println!("legacy_sig {}", tx.signatures[0]);

    let table = AddressLookupTableAccount {
        key: Pubkey::new_from_array([5; 32]),
        addresses: vec![Pubkey::new_from_array([8; 32]), trader, global],
    };
    let v0m = v0::Message::try_compile(&a.pubkey(), &ixs, &[table], bh).unwrap();
    let vm = VersionedMessage::V0(v0m);
    let vtx = VersionedTransaction::try_new(vm.clone(), &[&a, &b]).unwrap();
    println!("v0_msg {}", hex::encode(vm.serialize()));
    println!("v0_tx {}", hex::encode(bincode::serialize(&vtx).unwrap()));
    println!("v0_sig {}", vtx.signatures[0]);
}
