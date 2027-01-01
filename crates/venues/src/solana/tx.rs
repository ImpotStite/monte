//! Instructions, legacy and v0 messages, and signed transactions in Solana's
//! wire format.
//!
//! Compilation matches the Solana SDK's `CompiledKeys`: the payer is account
//! 0, then the other keys are grouped as writable signers, readonly signers,
//! writable non-signers and readonly non-signers, each group in ascending
//! byte order. A key used more than once takes the union of its flags, and a
//! program id is a readonly non-signer unless an instruction also passes it
//! as writable or as a signer.

use super::{COMPUTE_BUDGET_PROGRAM_ID, Pubkey, Result, Signature, SolanaError, SolanaSigner};
use base64::Engine as _;
use std::collections::BTreeMap;

/// The first byte of a v0 versioned message: the high bit, then version 0.
const V0_PREFIX: u8 = 0x80;
/// The first byte of a SIMD-0385 v1 transaction message: high bit + version 1.
pub const V1_PREFIX: u8 = 0x81;

/// The largest serialized legacy/v0 transaction a node accepts: the IPv6
/// minimum MTU less the IP and UDP headers.
pub const MAX_TX_BYTES: usize = 1232;
/// The largest serialized SIMD-0385 v1 transaction a node accepts (4 KiB).
pub const MAX_V1_TX_BYTES: usize = 4096;
/// SIMD-0385 v1 limits.
pub const V1_MAX_ADDRESSES: usize = 64;
pub const V1_MAX_INSTRUCTIONS: usize = 64;
pub const V1_MAX_SIGNATURES: usize = 12;
pub const V1_MIN_HEAP_SIZE: u32 = 32 * 1024;
pub const V1_MAX_HEAP_SIZE: u32 = 256 * 1024;
/// Default Solana loaded-accounts data size limit (64 MiB).
pub const DEFAULT_LOADED_ACCOUNTS_DATA_SIZE_LIMIT: u32 = 64 * 1024 * 1024;

const V1_CONFIG_PRIORITY_FEE: u32 = 0b0011;
const V1_CONFIG_COMPUTE_UNIT_LIMIT: u32 = 0b0100;
const V1_CONFIG_LOADED_ACCOUNTS: u32 = 0b1000;
const V1_CONFIG_HEAP_SIZE: u32 = 0b1_0000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountMeta {
    pub pubkey: Pubkey,
    pub is_signer: bool,
    pub is_writable: bool,
}

impl AccountMeta {
    /// A writable account.
    pub fn new(pubkey: Pubkey, is_signer: bool) -> Self {
        Self {
            pubkey,
            is_signer,
            is_writable: true,
        }
    }

    pub fn new_readonly(pubkey: Pubkey, is_signer: bool) -> Self {
        Self {
            pubkey,
            is_signer,
            is_writable: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Instruction {
    pub program_id: Pubkey,
    pub accounts: Vec<AccountMeta>,
    pub data: Vec<u8>,
}

/// Append Solana's compact-u16 length: seven bits per byte, low bits first,
/// the high bit set on every byte but the last.
pub fn encode_short_vec_len(len: usize, out: &mut Vec<u8>) -> Result<()> {
    let mut rest = u16::try_from(len).map_err(|_| {
        SolanaError::Compile(format!("a length of {len} does not fit in a compact-u16"))
    })?;
    loop {
        let byte = (rest & 0x7f) as u8;
        rest >>= 7;
        if rest == 0 {
            out.push(byte);
            return Ok(());
        }
        out.push(byte | 0x80);
    }
}

/// A length already checked to fit in a compact-u16 when the message was
/// compiled.
fn push_len(len: usize, out: &mut Vec<u8>) {
    encode_short_vec_len(len, out).expect("lengths are checked when the message is compiled");
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct MessageHeader {
    pub num_required_signatures: u8,
    pub num_readonly_signed_accounts: u8,
    pub num_readonly_unsigned_accounts: u8,
}

/// An instruction whose program and accounts are indexes into the message's
/// account keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledInstruction {
    pub program_id_index: u8,
    pub accounts: Vec<u8>,
    pub data: Vec<u8>,
}

/// A legacy message: every account it touches is listed in full.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub header: MessageHeader,
    pub account_keys: Vec<Pubkey>,
    pub recent_blockhash: [u8; 32],
    pub instructions: Vec<CompiledInstruction>,
}

/// An address lookup table as read from chain: its address and contents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AddressLookupTableAccount {
    pub key: Pubkey,
    pub addresses: Vec<Pubkey>,
}

/// The accounts a v0 message loads from one lookup table, by index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageAddressTableLookup {
    pub account_key: Pubkey,
    pub writable_indexes: Vec<u8>,
    pub readonly_indexes: Vec<u8>,
}

/// A v0 message: like a legacy one, but non-signer accounts that are not
/// programs may be loaded from address lookup tables.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageV0 {
    pub header: MessageHeader,
    pub account_keys: Vec<Pubkey>,
    pub recent_blockhash: [u8; 32],
    pub instructions: Vec<CompiledInstruction>,
    pub address_table_lookups: Vec<MessageAddressTableLookup>,
}

/// Native resource and fee configuration carried in a SIMD-0385 v1 message
/// header (replacing `ComputeBudget` instructions).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransactionConfigV1 {
    /// Total priority fee paid in lamports (not micro-lamports per CU).
    pub priority_fee_lamports: Option<u64>,
    pub compute_unit_limit: Option<u32>,
    pub loaded_accounts_data_size_limit: Option<u32>,
    pub heap_size: Option<u32>,
}

impl TransactionConfigV1 {
    pub fn config_mask(&self) -> u32 {
        let mut mask = 0;
        if self.priority_fee_lamports.is_some() {
            mask |= V1_CONFIG_PRIORITY_FEE;
        }
        if self.compute_unit_limit.is_some() {
            mask |= V1_CONFIG_COMPUTE_UNIT_LIMIT;
        }
        if self.loaded_accounts_data_size_limit.is_some() {
            mask |= V1_CONFIG_LOADED_ACCOUNTS;
        }
        if self.heap_size.is_some() {
            mask |= V1_CONFIG_HEAP_SIZE;
        }
        mask
    }

    fn validate(&self) -> Result<()> {
        if let Some(heap_size) = self.heap_size
            && (heap_size % 1024 != 0
                || !(V1_MIN_HEAP_SIZE..=V1_MAX_HEAP_SIZE).contains(&heap_size))
        {
            return Err(SolanaError::Compile(format!(
                "v1 heap_size {heap_size} must be a multiple of 1024 in \
                 {V1_MIN_HEAP_SIZE}..={V1_MAX_HEAP_SIZE}"
            )));
        }
        Ok(())
    }
}

/// A SIMD-0385 v1 message: inline account addresses (no lookup tables), native
/// priority-fee and compute-budget configuration in the header, and up to
/// [`MAX_V1_TX_BYTES`] wire bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageV1 {
    pub header: MessageHeader,
    pub config: TransactionConfigV1,
    pub account_keys: Vec<Pubkey>,
    pub recent_blockhash: [u8; 32],
    pub instructions: Vec<CompiledInstruction>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersionedMessage {
    Legacy(Message),
    V0(MessageV0),
    V1(MessageV1),
}

#[derive(Clone, Copy, Debug, Default)]
struct KeyMeta {
    is_signer: bool,
    is_writable: bool,
    is_invoked: bool,
}

/// Every key the instructions touch, with the union of its flags.
struct CompiledKeys {
    payer: Pubkey,
    keys: BTreeMap<Pubkey, KeyMeta>,
}

impl CompiledKeys {
    fn compile(payer: Pubkey, instructions: &[Instruction]) -> Self {
        let mut keys = BTreeMap::<Pubkey, KeyMeta>::new();
        for ix in instructions {
            keys.entry(ix.program_id).or_default().is_invoked = true;
            for account in &ix.accounts {
                let meta = keys.entry(account.pubkey).or_default();
                meta.is_signer |= account.is_signer;
                meta.is_writable |= account.is_writable;
            }
        }
        keys.remove(&payer);
        Self { payer, keys }
    }

    /// Move the non-signer, non-program keys found in `table` out of the
    /// static keys: writable ones first, then readonly ones.
    fn extract_lookup(
        &mut self,
        table: &AddressLookupTableAccount,
    ) -> Result<Option<(MessageAddressTableLookup, Vec<Pubkey>, Vec<Pubkey>)>> {
        let (writable_indexes, writable) = self.drain(table, true)?;
        let (readonly_indexes, readonly) = self.drain(table, false)?;
        if writable_indexes.is_empty() && readonly_indexes.is_empty() {
            return Ok(None);
        }
        let lookup = MessageAddressTableLookup {
            account_key: table.key,
            writable_indexes,
            readonly_indexes,
        };
        Ok(Some((lookup, writable, readonly)))
    }

    fn drain(
        &mut self,
        table: &AddressLookupTableAccount,
        writable: bool,
    ) -> Result<(Vec<u8>, Vec<Pubkey>)> {
        let mut indexes = Vec::new();
        let mut drained = Vec::new();
        for (key, meta) in &self.keys {
            if meta.is_signer || meta.is_invoked || meta.is_writable != writable {
                continue;
            }
            if let Some(index) = table.addresses.iter().position(|address| address == key) {
                let index = u8::try_from(index).map_err(|_| {
                    SolanaError::Compile(format!(
                        "{key} is at index {index} of lookup table {}, past 255",
                        table.key
                    ))
                })?;
                indexes.push(index);
                drained.push(*key);
            }
        }
        for key in &drained {
            self.keys.remove(key);
        }
        Ok((indexes, drained))
    }

    fn into_header_and_keys(self) -> Result<(MessageHeader, Vec<Pubkey>)> {
        let group = |signer: bool, writable: bool| {
            self.keys
                .iter()
                .filter(move |(_, meta)| meta.is_signer == signer && meta.is_writable == writable)
                .map(|(key, _)| *key)
        };
        let mut keys = vec![self.payer];
        keys.extend(group(true, true));
        let readonly_signers_start = keys.len();
        keys.extend(group(true, false));
        let signers = keys.len();
        keys.extend(group(false, true));
        let readonly_unsigned_start = keys.len();
        keys.extend(group(false, false));
        let to_u8 = |n: usize, what: &str| {
            u8::try_from(n).map_err(|_| SolanaError::Compile(format!("{n} {what}, at most 255")))
        };
        let header = MessageHeader {
            num_required_signatures: to_u8(signers, "signers")?,
            num_readonly_signed_accounts: to_u8(
                signers - readonly_signers_start,
                "readonly signers",
            )?,
            num_readonly_unsigned_accounts: to_u8(
                keys.len() - readonly_unsigned_start,
                "readonly accounts",
            )?,
        };
        Ok((header, keys))
    }
}

/// Replace each key with its index in `keys`, checking every length fits.
fn compile_instructions(
    instructions: &[Instruction],
    keys: &[Pubkey],
) -> Result<Vec<CompiledInstruction>> {
    if keys.len() > usize::from(u8::MAX) + 1 {
        return Err(SolanaError::Compile(format!(
            "{} accounts, at most 256",
            keys.len()
        )));
    }
    let index_of = |key: &Pubkey| {
        keys.iter()
            .position(|k| k == key)
            .and_then(|index| u8::try_from(index).ok())
            .ok_or_else(|| SolanaError::Compile(format!("{key} is not in the account keys")))
    };
    instructions
        .iter()
        .map(|ix| {
            check_len(ix.accounts.len(), "instruction accounts")?;
            check_len(ix.data.len(), "bytes of instruction data")?;
            Ok(CompiledInstruction {
                program_id_index: index_of(&ix.program_id)?,
                accounts: ix
                    .accounts
                    .iter()
                    .map(|account| index_of(&account.pubkey))
                    .collect::<Result<_>>()?,
                data: ix.data.clone(),
            })
        })
        .collect()
}

/// Whether `len` fits in a compact-u16.
fn check_len(len: usize, what: &str) -> Result<()> {
    u16::try_from(len)
        .map(|_| ())
        .map_err(|_| SolanaError::Compile(format!("{len} {what}, at most {}", u16::MAX)))
}

fn write_header_keys_blockhash(
    header: &MessageHeader,
    keys: &[Pubkey],
    blockhash: &[u8; 32],
    out: &mut Vec<u8>,
) {
    out.extend([
        header.num_required_signatures,
        header.num_readonly_signed_accounts,
        header.num_readonly_unsigned_accounts,
    ]);
    push_len(keys.len(), out);
    for key in keys {
        out.extend(key.as_bytes());
    }
    out.extend(blockhash);
}

fn write_instructions(instructions: &[CompiledInstruction], out: &mut Vec<u8>) {
    push_len(instructions.len(), out);
    for ix in instructions {
        out.push(ix.program_id_index);
        push_len(ix.accounts.len(), out);
        out.extend(&ix.accounts);
        push_len(ix.data.len(), out);
        out.extend(&ix.data);
    }
}

impl Message {
    pub fn compile(
        payer: Pubkey,
        instructions: &[Instruction],
        recent_blockhash: [u8; 32],
    ) -> Result<Self> {
        check_len(instructions.len(), "instructions")?;
        let (header, account_keys) =
            CompiledKeys::compile(payer, instructions).into_header_and_keys()?;
        // A legacy message starts with this count, so its high bit would
        // read as the versioned-message prefix.
        if header.num_required_signatures & V0_PREFIX != 0 {
            return Err(SolanaError::Compile(format!(
                "{} signers, at most 127 in a legacy message",
                header.num_required_signatures
            )));
        }
        let instructions = compile_instructions(instructions, &account_keys)?;
        Ok(Self {
            header,
            account_keys,
            recent_blockhash,
            instructions,
        })
    }

    /// The bytes every signer signs.
    pub fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::new();
        write_header_keys_blockhash(
            &self.header,
            &self.account_keys,
            &self.recent_blockhash,
            &mut out,
        );
        write_instructions(&self.instructions, &mut out);
        out
    }
}

impl MessageV0 {
    /// Compile like a legacy message, then load every non-signer,
    /// non-program account found in `lookup_tables` from the first table that
    /// holds it. A table may be listed twice only with the same contents.
    pub fn compile(
        payer: Pubkey,
        instructions: &[Instruction],
        lookup_tables: &[AddressLookupTableAccount],
        recent_blockhash: [u8; 32],
    ) -> Result<Self> {
        check_len(instructions.len(), "instructions")?;
        check_len(lookup_tables.len(), "lookup tables")?;
        for (i, table) in lookup_tables.iter().enumerate() {
            if lookup_tables[..i]
                .iter()
                .any(|earlier| earlier.key == table.key && earlier.addresses != table.addresses)
            {
                return Err(SolanaError::Compile(format!(
                    "lookup table {} is listed twice with different addresses",
                    table.key
                )));
            }
        }
        let mut compiled = CompiledKeys::compile(payer, instructions);
        let mut address_table_lookups = Vec::new();
        let mut loaded_writable = Vec::new();
        let mut loaded_readonly = Vec::new();
        for table in lookup_tables {
            if let Some((lookup, writable, readonly)) = compiled.extract_lookup(table)? {
                address_table_lookups.push(lookup);
                loaded_writable.extend(writable);
                loaded_readonly.extend(readonly);
            }
        }
        let (header, account_keys) = compiled.into_header_and_keys()?;
        // Instructions index the static keys, then every loaded writable
        // key, then every loaded readonly key.
        let all_keys: Vec<Pubkey> = account_keys
            .iter()
            .chain(&loaded_writable)
            .chain(&loaded_readonly)
            .copied()
            .collect();
        let instructions = compile_instructions(instructions, &all_keys)?;
        Ok(Self {
            header,
            account_keys,
            recent_blockhash,
            instructions,
            address_table_lookups,
        })
    }

    /// The bytes every signer signs, starting with the version prefix.
    pub fn serialize(&self) -> Vec<u8> {
        let mut out = vec![V0_PREFIX];
        write_header_keys_blockhash(
            &self.header,
            &self.account_keys,
            &self.recent_blockhash,
            &mut out,
        );
        write_instructions(&self.instructions, &mut out);
        push_len(self.address_table_lookups.len(), &mut out);
        for lookup in &self.address_table_lookups {
            out.extend(lookup.account_key.as_bytes());
            push_len(lookup.writable_indexes.len(), &mut out);
            out.extend(&lookup.writable_indexes);
            push_len(lookup.readonly_indexes.len(), &mut out);
            out.extend(&lookup.readonly_indexes);
        }
        out
    }
}

impl MessageV1 {
    /// Compile a SIMD-0385 v1 message with inline accounts and native config.
    pub fn compile(
        payer: Pubkey,
        instructions: &[Instruction],
        recent_blockhash: [u8; 32],
        config: TransactionConfigV1,
    ) -> Result<Self> {
        config.validate()?;
        if instructions.len() > V1_MAX_INSTRUCTIONS {
            return Err(SolanaError::Compile(format!(
                "{} instructions, at most {V1_MAX_INSTRUCTIONS} in a v1 message",
                instructions.len()
            )));
        }
        let (header, account_keys) =
            CompiledKeys::compile(payer, instructions).into_header_and_keys()?;
        if usize::from(header.num_required_signatures) > V1_MAX_SIGNATURES {
            return Err(SolanaError::Compile(format!(
                "{} signers, at most {V1_MAX_SIGNATURES} in a v1 message",
                header.num_required_signatures
            )));
        }
        if account_keys.len() > V1_MAX_ADDRESSES {
            return Err(SolanaError::Compile(format!(
                "{} accounts, at most {V1_MAX_ADDRESSES} in a v1 message",
                account_keys.len()
            )));
        }
        let compiled = compile_instructions(instructions, &account_keys)?;
        for ix in &compiled {
            if ix.accounts.len() > usize::from(u8::MAX) {
                return Err(SolanaError::Compile(format!(
                    "v1 instruction has {} accounts, at most {}",
                    ix.accounts.len(),
                    u8::MAX
                )));
            }
            if ix.data.len() > usize::from(u16::MAX) {
                return Err(SolanaError::Compile(format!(
                    "v1 instruction has {} data bytes, at most {}",
                    ix.data.len(),
                    u16::MAX
                )));
            }
        }
        Ok(Self {
            header,
            config,
            account_keys,
            recent_blockhash,
            instructions: compiled,
        })
    }

    /// The SIMD-0385 v1 message bytes signed by every required signer.
    pub fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.push(V1_PREFIX);
        out.extend([
            self.header.num_required_signatures,
            self.header.num_readonly_signed_accounts,
            self.header.num_readonly_unsigned_accounts,
        ]);
        out.extend_from_slice(&self.config.config_mask().to_le_bytes());
        out.extend_from_slice(&self.recent_blockhash);
        out.push(self.instructions.len() as u8);
        out.push(self.account_keys.len() as u8);
        for key in &self.account_keys {
            out.extend_from_slice(key.as_bytes());
        }
        if let Some(fee) = self.config.priority_fee_lamports {
            out.extend_from_slice(&fee.to_le_bytes());
        }
        if let Some(cu_limit) = self.config.compute_unit_limit {
            out.extend_from_slice(&cu_limit.to_le_bytes());
        }
        if let Some(loaded) = self.config.loaded_accounts_data_size_limit {
            out.extend_from_slice(&loaded.to_le_bytes());
        }
        if let Some(heap) = self.config.heap_size {
            out.extend_from_slice(&heap.to_le_bytes());
        }
        for ix in &self.instructions {
            out.push(ix.program_id_index);
            out.push(ix.accounts.len() as u8);
            out.extend_from_slice(&(ix.data.len() as u16).to_le_bytes());
        }
        for ix in &self.instructions {
            out.extend_from_slice(&ix.accounts);
            out.extend_from_slice(&ix.data);
        }
        out
    }
}

impl VersionedMessage {
    pub fn header(&self) -> &MessageHeader {
        match self {
            Self::Legacy(message) => &message.header,
            Self::V0(message) => &message.header,
            Self::V1(message) => &message.header,
        }
    }

    pub fn static_account_keys(&self) -> &[Pubkey] {
        match self {
            Self::Legacy(message) => &message.account_keys,
            Self::V0(message) => &message.account_keys,
            Self::V1(message) => &message.account_keys,
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        match self {
            Self::Legacy(message) => message.serialize(),
            Self::V0(message) => message.serialize(),
            Self::V1(message) => message.serialize(),
        }
    }
}

/// A message with one signature per required signer, in account order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transaction {
    pub signatures: Vec<Signature>,
    pub message: VersionedMessage,
}

impl Transaction {
    /// A legacy transaction paid for and signed by `payer` alone.
    pub fn new_signed(
        payer: &SolanaSigner,
        instructions: &[Instruction],
        recent_blockhash: [u8; 32],
    ) -> Result<Self> {
        let message = Message::compile(payer.pubkey(), instructions, recent_blockhash)?;
        Self::sign(VersionedMessage::Legacy(message), &[payer])
    }

    /// A SIMD-0385 v1 transaction paid for and signed by `payer` alone.
    pub fn new_v1_signed(
        payer: &SolanaSigner,
        instructions: &[Instruction],
        recent_blockhash: [u8; 32],
        config: TransactionConfigV1,
    ) -> Result<Self> {
        let message = MessageV1::compile(payer.pubkey(), instructions, recent_blockhash, config)?;
        Self::sign(VersionedMessage::V1(message), &[payer])
    }

    /// Sign `message` with exactly the signers it requires, each once, in
    /// any order. The signed transaction must fit in [`MAX_TX_BYTES`].
    pub fn sign(message: VersionedMessage, signers: &[&SolanaSigner]) -> Result<Self> {
        let required = usize::from(message.header().num_required_signatures);
        if required == 0 {
            return Err(SolanaError::Sign(
                "the message requires no signatures, so it has no payer".to_string(),
            ));
        }
        let keys = message.static_account_keys();
        let required_keys = keys.get(..required).ok_or_else(|| {
            SolanaError::Sign(format!(
                "the message requires {required} signatures but has {} account keys",
                keys.len()
            ))
        })?;
        if let Some(key) = first_duplicate(required_keys.iter().copied()) {
            return Err(SolanaError::Sign(format!(
                "{key} is listed twice as a required signer"
            )));
        }
        if let Some(extra) = signers
            .iter()
            .find(|signer| !required_keys.contains(&signer.pubkey()))
        {
            return Err(SolanaError::Sign(format!(
                "{} is not a required signer",
                extra.pubkey()
            )));
        }
        if let Some(key) = first_duplicate(signers.iter().map(|signer| signer.pubkey())) {
            return Err(SolanaError::Sign(format!("{key} is passed twice")));
        }
        if signers.len() != required {
            return Err(SolanaError::Sign(format!(
                "{} signers for {required} required signatures",
                signers.len()
            )));
        }
        let bytes = message.serialize();
        let (wire_bytes, limit) = match &message {
            VersionedMessage::V1(_) => (bytes.len() + required * 64, MAX_V1_TX_BYTES),
            VersionedMessage::Legacy(_) | VersionedMessage::V0(_) => {
                let mut count = Vec::with_capacity(2);
                push_len(required, &mut count);
                (count.len() + required * 64 + bytes.len(), MAX_TX_BYTES)
            }
        };
        if wire_bytes > limit {
            return Err(SolanaError::Sign(format!(
                "the transaction is {wire_bytes} bytes, at most {limit}"
            )));
        }
        let signatures = required_keys
            .iter()
            .map(|key| {
                signers
                    .iter()
                    .find(|signer| signer.pubkey() == *key)
                    .map(|signer| signer.sign(&bytes))
                    .ok_or_else(|| SolanaError::Sign(format!("no signer for {key}")))
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            signatures,
            message,
        })
    }

    /// The transaction id: the payer's signature.
    pub fn signature(&self) -> Signature {
        self.signatures[0]
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if matches!(self.message, VersionedMessage::V1(_)) {
            out.extend(self.message.serialize());
            for signature in &self.signatures {
                out.extend(signature.as_bytes());
            }
            return out;
        }
        push_len(self.signatures.len(), &mut out);
        for signature in &self.signatures {
            out.extend(signature.as_bytes());
        }
        out.extend(self.message.serialize());
        out
    }

    /// The encoding `sendTransaction` takes with `"encoding": "base64"`.
    pub fn to_base64(&self) -> String {
        base64::engine::general_purpose::STANDARD.encode(self.serialize())
    }
}

fn first_duplicate(keys: impl Iterator<Item = Pubkey>) -> Option<Pubkey> {
    let mut seen = Vec::new();
    for key in keys {
        if seen.contains(&key) {
            return Some(key);
        }
        seen.push(key);
    }
    None
}

/// Instructions for the ComputeBudget program.
pub mod compute_budget {
    use super::{COMPUTE_BUDGET_PROGRAM_ID, Instruction};

    /// Cap the compute units the transaction may use.
    pub fn set_compute_unit_limit(units: u32) -> Instruction {
        instruction(2, &units.to_le_bytes())
    }

    /// The priority fee, in micro-lamports per compute unit.
    pub fn set_compute_unit_price(micro_lamports: u64) -> Instruction {
        instruction(3, &micro_lamports.to_le_bytes())
    }

    fn instruction(discriminator: u8, value: &[u8]) -> Instruction {
        let mut data = Vec::with_capacity(1 + value.len());
        data.push(discriminator);
        data.extend_from_slice(value);
        Instruction {
            program_id: COMPUTE_BUDGET_PROGRAM_ID,
            accounts: vec![],
            data,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(byte: u8) -> Pubkey {
        Pubkey([byte; 32])
    }

    #[test]
    fn duplicate_accounts_merge_their_flags_and_programs_come_last() {
        let payer = key(50);
        let program = key(10);
        let ix = |accounts| Instruction {
            program_id: program,
            accounts,
            data: vec![],
        };
        let message = Message::compile(
            payer,
            &[
                ix(vec![
                    AccountMeta::new_readonly(key(3), false),
                    AccountMeta::new_readonly(key(2), true),
                ]),
                ix(vec![
                    AccountMeta::new(key(3), false),
                    AccountMeta::new_readonly(payer, false),
                    AccountMeta::new_readonly(key(1), false),
                ]),
            ],
            [0; 32],
        )
        .unwrap();
        assert_eq!(
            message.account_keys,
            vec![payer, key(2), key(3), key(1), program]
        );
        assert_eq!(
            message.header,
            MessageHeader {
                num_required_signatures: 2,
                num_readonly_signed_accounts: 1,
                num_readonly_unsigned_accounts: 2,
            }
        );
        assert_eq!(message.instructions[0].program_id_index, 4);
        assert_eq!(message.instructions[0].accounts, vec![2, 1]);
        assert_eq!(message.instructions[1].accounts, vec![2, 0, 3]);
    }

    #[test]
    fn a_program_passed_as_writable_stays_writable() {
        let payer = key(50);
        let message = Message::compile(
            payer,
            &[Instruction {
                program_id: key(10),
                accounts: vec![AccountMeta::new(key(10), false)],
                data: vec![],
            }],
            [0; 32],
        )
        .unwrap();
        assert_eq!(message.account_keys, vec![payer, key(10)]);
        assert_eq!(message.header.num_readonly_unsigned_accounts, 0);
    }

    #[test]
    fn signing_needs_exactly_the_required_signers() {
        let payer = SolanaSigner::from_seed([1; 32]);
        let other = SolanaSigner::from_seed([2; 32]);
        let ix = Instruction {
            program_id: key(10),
            accounts: vec![AccountMeta::new_readonly(other.pubkey(), true)],
            data: vec![1],
        };
        let message = Message::compile(payer.pubkey(), &[ix], [0; 32]).unwrap();
        let message = VersionedMessage::Legacy(message);
        assert!(Transaction::sign(message.clone(), &[&payer]).is_err());
        let stranger = SolanaSigner::from_seed([3; 32]);
        assert!(Transaction::sign(message.clone(), &[&payer, &other, &stranger]).is_err());
        let tx = Transaction::sign(message, &[&other, &payer]).unwrap();
        assert_eq!(tx.signatures.len(), 2);
        assert_eq!(tx.signature(), payer.sign(&tx.message.serialize()));
    }

    fn sign_err(message: VersionedMessage, signers: &[&SolanaSigner]) -> String {
        match Transaction::sign(message, signers).unwrap_err() {
            SolanaError::Sign(msg) => msg,
            other => panic!("expected a Sign error, got {other:?}"),
        }
    }

    #[test]
    fn signing_rejects_a_signer_passed_twice() {
        let payer = SolanaSigner::from_seed([1; 32]);
        let other = SolanaSigner::from_seed([2; 32]);
        let ix = Instruction {
            program_id: key(10),
            accounts: vec![AccountMeta::new_readonly(other.pubkey(), true)],
            data: vec![],
        };
        let message =
            VersionedMessage::Legacy(Message::compile(payer.pubkey(), &[ix], [0; 32]).unwrap());
        let msg = sign_err(message.clone(), &[&payer, &payer]);
        assert!(msg.contains("passed twice"), "{msg}");
        let msg = sign_err(message, &[&payer, &other, &other]);
        assert!(msg.contains("passed twice"), "{msg}");
    }

    #[test]
    fn v1_transaction_encodes_simd_0385_header_config_and_trailing_signature() {
        let payer = SolanaSigner::from_seed([7; 32]);
        let ix = Instruction {
            program_id: key(10),
            accounts: vec![AccountMeta::new(payer.pubkey(), true)],
            data: vec![1, 2, 3, 4],
        };
        let config = TransactionConfigV1 {
            priority_fee_lamports: Some(12_345),
            compute_unit_limit: Some(400_000),
            loaded_accounts_data_size_limit: Some(DEFAULT_LOADED_ACCOUNTS_DATA_SIZE_LIMIT),
            heap_size: None,
        };
        let tx = Transaction::new_v1_signed(&payer, &[ix], [9; 32], config).unwrap();
        let bytes = tx.serialize();
        assert_eq!(bytes[0], V1_PREFIX);
        assert_eq!(&bytes[1..4], &[1, 0, 1]);
        assert_eq!(
            u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
            0b0000_1111
        );
        assert_eq!(&bytes[8..40], &[9; 32]);
        assert_eq!(bytes[40], 1, "1 instruction");
        assert_eq!(bytes[41], 2, "payer + program");
        // Trailing 64 bytes are the payer signature over the message prefix.
        assert_eq!(&bytes[bytes.len() - 64..], tx.signature().as_bytes());
        assert_eq!(bytes[..bytes.len() - 64], tx.message.serialize());
    }

    #[test]
    fn signing_rejects_a_malformed_header() {
        let payer = SolanaSigner::from_seed([1; 32]);
        let message = |num_required_signatures, account_keys| {
            VersionedMessage::Legacy(Message {
                header: MessageHeader {
                    num_required_signatures,
                    num_readonly_signed_accounts: 0,
                    num_readonly_unsigned_accounts: 0,
                },
                account_keys,
                recent_blockhash: [0; 32],
                instructions: vec![],
            })
        };
        let msg = sign_err(message(0, vec![payer.pubkey()]), &[]);
        assert!(msg.contains("no signatures"), "{msg}");
        // More required signatures than account keys must not panic.
        let msg = sign_err(message(2, vec![payer.pubkey()]), &[&payer]);
        assert!(msg.contains("account keys"), "{msg}");
        let msg = sign_err(message(2, vec![payer.pubkey(), payer.pubkey()]), &[&payer]);
        assert!(msg.contains("twice as a required signer"), "{msg}");
    }

    #[test]
    fn a_legacy_message_with_128_signers_is_rejected() {
        let accounts = (0..127u8)
            .map(|i| AccountMeta::new_readonly(Pubkey([i; 32]), true))
            .collect();
        let ix = Instruction {
            program_id: key(200),
            accounts,
            data: vec![],
        };
        // The payer and 127 others: the count byte would read as 0x80.
        let err = Message::compile(key(250), std::slice::from_ref(&ix), [0; 32]).unwrap_err();
        assert!(matches!(err, SolanaError::Compile(_)), "{err:?}");
        let mut fewer = ix;
        fewer.accounts.pop();
        let message = Message::compile(key(250), &[fewer], [0; 32]).unwrap();
        assert_eq!(message.header.num_required_signatures, 127);
    }

    #[test]
    fn a_transaction_may_be_exactly_max_tx_bytes() {
        let payer = SolanaSigner::from_seed([1; 32]);
        let tx_with_data = |len: usize| {
            let ix = Instruction {
                program_id: key(10),
                accounts: vec![],
                data: vec![7; len],
            };
            Transaction::new_signed(&payer, &[ix], [0; 32])
        };
        // Both lengths take a 2-byte compact-u16, so the size moves 1:1.
        let probe = tx_with_data(1_000).unwrap().serialize().len();
        let fits = 1_000 + MAX_TX_BYTES - probe;
        assert_eq!(tx_with_data(fits).unwrap().serialize().len(), MAX_TX_BYTES);
        let err = tx_with_data(fits + 1).unwrap_err();
        assert!(
            matches!(&err, SolanaError::Sign(msg) if msg.contains("1233 bytes")),
            "{err:?}"
        );
    }

    #[test]
    fn a_v0_program_or_signer_found_in_a_lookup_table_stays_static() {
        let payer = key(50);
        let program = key(10);
        let signer = key(20);
        let loaded = key(30);
        let table = AddressLookupTableAccount {
            key: key(99),
            addresses: vec![program, signer, loaded, payer],
        };
        let ix = Instruction {
            program_id: program,
            accounts: vec![
                AccountMeta::new_readonly(signer, true),
                AccountMeta::new_readonly(loaded, false),
            ],
            data: vec![],
        };
        let message = MessageV0::compile(payer, &[ix], &[table], [0; 32]).unwrap();
        assert_eq!(message.account_keys, vec![payer, signer, program]);
        assert_eq!(
            message.address_table_lookups,
            vec![MessageAddressTableLookup {
                account_key: key(99),
                writable_indexes: vec![],
                readonly_indexes: vec![2],
            }]
        );
        assert_eq!(message.instructions[0].program_id_index, 2);
        assert_eq!(message.instructions[0].accounts, vec![1, 3]);
    }

    #[test]
    fn v0_loaded_writable_keys_come_before_loaded_readonly_keys_across_tables() {
        let payer = key(50);
        let program = key(10);
        let (w1, r1, w2, r2) = (key(31), key(32), key(33), key(34));
        let tables = [
            AddressLookupTableAccount {
                key: key(98),
                addresses: vec![r1, w1],
            },
            AddressLookupTableAccount {
                key: key(99),
                addresses: vec![r2, w2],
            },
        ];
        let ix = Instruction {
            program_id: program,
            accounts: vec![
                AccountMeta::new_readonly(r2, false),
                AccountMeta::new(w2, false),
                AccountMeta::new_readonly(r1, false),
                AccountMeta::new(w1, false),
            ],
            data: vec![],
        };
        let message = MessageV0::compile(payer, &[ix], &tables, [0; 32]).unwrap();
        assert_eq!(message.account_keys, vec![payer, program]);
        assert_eq!(
            message.address_table_lookups,
            vec![
                MessageAddressTableLookup {
                    account_key: key(98),
                    writable_indexes: vec![1],
                    readonly_indexes: vec![0],
                },
                MessageAddressTableLookup {
                    account_key: key(99),
                    writable_indexes: vec![1],
                    readonly_indexes: vec![0],
                },
            ]
        );
        // Static keys 0-1, then loaded w1 = 2, w2 = 3, r1 = 4, r2 = 5.
        assert_eq!(message.instructions[0].accounts, vec![5, 3, 4, 2]);
    }

    #[test]
    fn v0_rejects_one_table_listed_with_two_different_contents() {
        let payer = key(50);
        let ix = Instruction {
            program_id: key(10),
            accounts: vec![AccountMeta::new(key(30), false)],
            data: vec![],
        };
        let table = |addresses| AddressLookupTableAccount {
            key: key(99),
            addresses,
        };
        let same = [table(vec![key(30)]), table(vec![key(30)])];
        assert!(MessageV0::compile(payer, std::slice::from_ref(&ix), &same, [0; 32]).is_ok());
        let conflicting = [table(vec![key(31)]), table(vec![key(30)])];
        let err = MessageV0::compile(payer, &[ix], &conflicting, [0; 32]).unwrap_err();
        assert!(matches!(err, SolanaError::Compile(_)), "{err:?}");
    }

    #[test]
    fn v0_rejects_a_lookup_table_index_past_255() {
        let payer = key(50);
        let target = key(30);
        let mut addresses: Vec<Pubkey> = (0..256u32)
            .map(|i| {
                let mut bytes = [1u8; 32];
                bytes[..4].copy_from_slice(&i.to_le_bytes());
                Pubkey(bytes)
            })
            .collect();
        addresses.push(target);
        let table = AddressLookupTableAccount {
            key: key(99),
            addresses,
        };
        let ix = Instruction {
            program_id: key(10),
            accounts: vec![AccountMeta::new_readonly(target, false)],
            data: vec![],
        };
        let err = MessageV0::compile(payer, &[ix], &[table], [0; 32]).unwrap_err();
        assert!(
            matches!(&err, SolanaError::Compile(msg) if msg.contains("past 255")),
            "{err:?}"
        );
    }

    #[test]
    fn instruction_data_too_long_for_a_compact_u16_is_rejected() {
        let ix = Instruction {
            program_id: key(10),
            accounts: vec![],
            data: vec![0; usize::from(u16::MAX) + 1],
        };
        assert!(Message::compile(key(50), &[ix], [0; 32]).is_err());
    }

    #[test]
    fn compute_budget_instructions_carry_their_discriminator() {
        let limit = compute_budget::set_compute_unit_limit(0x0102_0304);
        assert_eq!(limit.program_id, COMPUTE_BUDGET_PROGRAM_ID);
        assert_eq!(limit.data, vec![2, 4, 3, 2, 1]);
        let price = compute_budget::set_compute_unit_price(1);
        assert_eq!(price.data, vec![3, 1, 0, 0, 0, 0, 0, 0, 0]);
    }
}
