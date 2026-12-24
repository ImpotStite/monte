//! Phoenix Eternal account and collateral instructions: `RegisterTrader`,
//! `DepositFunds`, `WithdrawFunds`, `TransferCollateral`, and Ember's
//! `Deposit` and `Withdraw`, plus the PDAs and token accounts they name.
//! Order entry sends none of them; they are builders for funding a trader
//! account.
//!
//! Collateral is the exchange's canonical mint, a token Ember swaps 1:1 for
//! USDC. Funding a trader account takes an Ember deposit (USDC to canonical
//! tokens in the wallet), then a `DepositFunds` (canonical tokens into the
//! trader account). Withdrawing is the reverse; Ember's withdraw spends the
//! wallet's canonical tokens through the Ember state PDA, so the wallet must
//! first approve that PDA as an SPL delegate for the amount.
//!
//! Layouts follow the Phoenix SDK (`rise/rust/ix`), as in `instructions`.
//! None of these builders take a permission account: they sign as the trader
//! account's own authority.

use super::instructions::{ProgramAccounts, trader_account};
use crate::solana::{AccountMeta, Instruction, Pubkey, SYSTEM_PROGRAM_ID, SolanaError};

/// `EMBERpYNE6ehWmXymZZS2skiFmCa9V5dp14e1iduM5qy`
pub const EMBER_PROGRAM_ID: Pubkey = Pubkey([
    198, 83, 29, 115, 0, 180, 85, 12, 224, 1, 166, 20, 58, 234, 43, 8, 63, 30, 176, 113, 184, 86,
    125, 118, 14, 204, 18, 87, 3, 196, 103, 200,
]);
/// `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA`
pub const SPL_TOKEN_PROGRAM_ID: Pubkey = Pubkey([
    6, 221, 246, 225, 215, 101, 161, 147, 217, 203, 225, 70, 206, 235, 121, 172, 28, 180, 133, 237,
    95, 91, 55, 145, 58, 140, 245, 133, 126, 255, 0, 169,
]);
/// `ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL`
pub const ASSOCIATED_TOKEN_PROGRAM_ID: Pubkey = Pubkey([
    140, 151, 37, 143, 78, 36, 137, 241, 187, 61, 16, 41, 20, 142, 13, 131, 11, 90, 19, 153, 218,
    255, 16, 132, 4, 142, 123, 216, 219, 233, 248, 89,
]);
/// Mainnet USDC, `EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v`: the mint
/// Ember swaps the canonical mint against on mainnet.
pub const MAINNET_USDC_MINT: Pubkey = Pubkey([
    198, 250, 122, 243, 190, 219, 173, 58, 61, 101, 243, 106, 171, 201, 116, 49, 177, 187, 228,
    194, 210, 246, 224, 228, 124, 166, 2, 3, 69, 47, 93, 97,
]);

pub(crate) const REGISTER_TRADER: [u8; 8] = [75, 243, 224, 167, 1, 5, 51, 32];
pub(crate) const DEPOSIT_FUNDS: [u8; 8] = [202, 39, 52, 211, 53, 20, 250, 88];
pub(crate) const WITHDRAW_FUNDS: [u8; 8] = [241, 36, 29, 111, 208, 31, 104, 217];
pub(crate) const TRANSFER_COLLATERAL: [u8; 8] = [157, 163, 63, 27, 242, 72, 251, 97];
/// Ember's `sha256("global:deposit")[..8]`.
pub(crate) const EMBER_DEPOSIT: [u8; 8] = [242, 35, 198, 137, 82, 225, 242, 182];
/// Ember's `sha256("global:withdraw")[..8]`.
pub(crate) const EMBER_WITHDRAW: [u8; 8] = [183, 18, 70, 156, 148, 109, 161, 34];

/// The most positions a trader account may hold.
pub const MAX_TRADER_POSITIONS: u32 = 128;
/// The highest subaccount index the program registers.
pub const MAX_SUBACCOUNT_INDEX: u8 = 100;
/// `RegisterTrader`'s one preference bit: refuse permissionless sweeps of an
/// isolated subaccount's collateral back to its parent.
pub const PREFERENCE_DISABLE_COLLATERAL_SWEEP: u32 = 1 << 0;

/// The program's global vault for `mint`: `["vault", mint]`.
pub fn global_vault(program_id: &Pubkey, mint: &Pubkey) -> Result<Pubkey, SolanaError> {
    Pubkey::find_program_address(&[b"vault", mint.as_ref()], program_id).map(|(pda, _)| pda)
}

/// Ember's state PDA for a Phoenix program: `[program_id, "state"]` under
/// Ember. It is the SPL delegate an Ember withdraw spends through.
pub fn ember_state(program_id: &Pubkey) -> Result<Pubkey, SolanaError> {
    Pubkey::find_program_address(&[program_id.as_ref(), b"state"], &EMBER_PROGRAM_ID)
        .map(|(pda, _)| pda)
}

/// Ember's USDC vault for a Phoenix program: `[program_id, "vault"]` under
/// Ember.
pub fn ember_vault(program_id: &Pubkey) -> Result<Pubkey, SolanaError> {
    Pubkey::find_program_address(&[program_id.as_ref(), b"vault"], &EMBER_PROGRAM_ID)
        .map(|(pda, _)| pda)
}

/// The SPL associated token account of `owner` for `mint`.
pub fn associated_token_account(owner: &Pubkey, mint: &Pubkey) -> Result<Pubkey, SolanaError> {
    Pubkey::find_program_address(
        &[owner.as_ref(), SPL_TOKEN_PROGRAM_ID.as_ref(), mint.as_ref()],
        &ASSOCIATED_TOKEN_PROGRAM_ID,
    )
    .map(|(pda, _)| pda)
}

/// A `RegisterTrader` the program would refuse.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegisterTraderError {
    /// Outside 1 to [`MAX_TRADER_POSITIONS`].
    MaxPositions(u32),
    /// Isolated subaccounts (`subaccount_index > 0`) hold exactly one position.
    IsolatedMaxPositions(u32),
    /// Above [`MAX_SUBACCOUNT_INDEX`].
    TraderPdaIndex(u8),
    /// Above [`MAX_SUBACCOUNT_INDEX`].
    SubaccountIndex(u8),
    /// Bits other than [`PREFERENCE_DISABLE_COLLATERAL_SWEEP`].
    PreferenceBits(u32),
    Seeds(SolanaError),
}

impl std::fmt::Display for RegisterTraderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MaxPositions(n) => {
                write!(
                    f,
                    "max_positions {n} is not between 1 and {MAX_TRADER_POSITIONS}"
                )
            }
            Self::IsolatedMaxPositions(n) => {
                write!(
                    f,
                    "isolated subaccount requires max_positions == 1, got {n}"
                )
            }
            Self::TraderPdaIndex(i) => {
                write!(f, "trader_pda_index {i} is above {MAX_SUBACCOUNT_INDEX}")
            }
            Self::SubaccountIndex(i) => {
                write!(f, "subaccount_index {i} is above {MAX_SUBACCOUNT_INDEX}")
            }
            Self::PreferenceBits(bits) => write!(f, "unknown trader preference bits {bits:#x}"),
            Self::Seeds(error) => write!(f, "cannot derive the trader account: {error}"),
        }
    }
}

impl std::error::Error for RegisterTraderError {}

/// `RegisterTrader`'s arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegisterTrader {
    /// Positions the account has room for: 1 to [`MAX_TRADER_POSITIONS`].
    /// An isolated subaccount holds one.
    pub max_positions: u32,
    pub trader_preference_bits: u32,
    pub trader_pda_index: u8,
    /// 0 is the cross-margin subaccount; others are isolated.
    pub subaccount_index: u8,
}

/// `RegisterTrader`: creates `authority`'s trader account PDA for
/// `params.trader_pda_index` and `params.subaccount_index`, its rent paid by
/// `payer`.
pub fn register_trader(
    program: &ProgramAccounts,
    payer: Pubkey,
    authority: Pubkey,
    params: &RegisterTrader,
) -> Result<Instruction, RegisterTraderError> {
    if !(1..=MAX_TRADER_POSITIONS).contains(&params.max_positions) {
        return Err(RegisterTraderError::MaxPositions(params.max_positions));
    }
    if params.trader_pda_index > MAX_SUBACCOUNT_INDEX {
        return Err(RegisterTraderError::TraderPdaIndex(params.trader_pda_index));
    }
    if params.subaccount_index > MAX_SUBACCOUNT_INDEX {
        return Err(RegisterTraderError::SubaccountIndex(
            params.subaccount_index,
        ));
    }
    if params.subaccount_index > 0 && params.max_positions != 1 {
        return Err(RegisterTraderError::IsolatedMaxPositions(
            params.max_positions,
        ));
    }
    if params.trader_preference_bits & !PREFERENCE_DISABLE_COLLATERAL_SWEEP != 0 {
        return Err(RegisterTraderError::PreferenceBits(
            params.trader_preference_bits,
        ));
    }
    let trader = trader_account(
        &program.program_id,
        &authority,
        params.trader_pda_index,
        params.subaccount_index,
    )
    .map_err(RegisterTraderError::Seeds)?;
    let mut data = Vec::with_capacity(18);
    data.extend_from_slice(&REGISTER_TRADER);
    data.extend_from_slice(&params.max_positions.to_le_bytes());
    data.extend_from_slice(&params.trader_preference_bits.to_le_bytes());
    data.push(params.trader_pda_index);
    data.push(params.subaccount_index);
    Ok(Instruction {
        program_id: program.program_id,
        accounts: vec![
            AccountMeta::new_readonly(program.program_id, false),
            AccountMeta::new_readonly(program.log_authority, false),
            AccountMeta::new_readonly(program.global_config, false),
            AccountMeta::new(payer, true),
            AccountMeta::new_readonly(authority, false),
            AccountMeta::new(trader, false),
            AccountMeta::new_readonly(SYSTEM_PROGRAM_ID, false),
        ],
        data,
    })
}

/// Every account a collateral instruction names for one trader account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollateralAccounts {
    pub program: ProgramAccounts,
    /// The wallet that signs and holds the canonical tokens.
    pub authority: Pubkey,
    pub trader_account: Pubkey,
    /// The exchange's collateral token (the exchange view's
    /// `canonicalMint`).
    pub canonical_mint: Pubkey,
    pub perp_asset_map: Pubkey,
    pub global_trader_index: Vec<Pubkey>,
    pub active_trader_buffer: Vec<Pubkey>,
}

impl CollateralAccounts {
    /// The wallet's canonical-token account.
    pub fn wallet_token_account(&self) -> Result<Pubkey, SolanaError> {
        associated_token_account(&self.authority, &self.canonical_mint)
    }

    fn global_vault(&self) -> Result<Pubkey, SolanaError> {
        global_vault(&self.program.program_id, &self.canonical_mint)
    }

    fn log_accounts(&self) -> [AccountMeta; 2] {
        [
            AccountMeta::new_readonly(self.program.program_id, false),
            AccountMeta::new_readonly(self.program.log_authority, false),
        ]
    }

    fn push_trader_indexes(&self, metas: &mut Vec<AccountMeta>) {
        metas.extend(
            self.global_trader_index
                .iter()
                .chain(&self.active_trader_buffer)
                .map(|key| AccountMeta::new(*key, false)),
        );
    }

    fn phoenix(
        &self,
        accounts: Vec<AccountMeta>,
        discriminant: [u8; 8],
        amount: u64,
    ) -> Instruction {
        let mut data = Vec::with_capacity(16);
        data.extend_from_slice(&discriminant);
        data.extend_from_slice(&amount.to_le_bytes());
        Instruction {
            program_id: self.program.program_id,
            accounts,
            data,
        }
    }

    /// `DepositFunds`: `amount` canonical-token base units from the wallet's
    /// token account into the trader account.
    pub fn deposit_funds(&self, amount: u64) -> Result<Instruction, SolanaError> {
        let mut metas = self.log_accounts().to_vec();
        metas.extend([
            AccountMeta::new(self.program.global_config, false),
            AccountMeta::new_readonly(self.authority, true),
            AccountMeta::new(self.wallet_token_account()?, false),
            AccountMeta::new(self.trader_account, false),
            AccountMeta::new(self.global_vault()?, false),
            AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
        ]);
        self.push_trader_indexes(&mut metas);
        Ok(self.phoenix(metas, DEPOSIT_FUNDS, amount))
    }

    /// `WithdrawFunds`: `amount` canonical-token base units from the trader
    /// account to the wallet's token account. The program may queue it on
    /// `withdraw_queue` (the exchange view's `withdrawQueue`) instead of
    /// paying at once.
    pub fn withdraw_funds(
        &self,
        withdraw_queue: Pubkey,
        amount: u64,
    ) -> Result<Instruction, SolanaError> {
        let mut metas = self.log_accounts().to_vec();
        metas.extend([
            AccountMeta::new(self.program.global_config, false),
            AccountMeta::new_readonly(self.authority, true),
            AccountMeta::new(self.trader_account, false),
            AccountMeta::new(self.perp_asset_map, false),
            AccountMeta::new(self.global_vault()?, false),
            AccountMeta::new(self.wallet_token_account()?, false),
            AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
        ]);
        self.push_trader_indexes(&mut metas);
        metas.push(AccountMeta::new(withdraw_queue, false));
        Ok(self.phoenix(metas, WITHDRAW_FUNDS, amount))
    }

    /// `TransferCollateral`: `amount` base units from one of the authority's
    /// trader accounts to another, e.g. the cross-margin subaccount to an
    /// isolated one. `trader_account` is not used: the two accounts are named
    /// here, so either direction is one call.
    pub fn transfer_collateral(
        &self,
        source: Pubkey,
        destination: Pubkey,
        amount: u64,
    ) -> Instruction {
        let mut metas = self.log_accounts().to_vec();
        metas.extend([
            AccountMeta::new_readonly(self.program.global_config, false),
            AccountMeta::new_readonly(self.authority, true),
            AccountMeta::new(source, false),
            AccountMeta::new(destination, false),
            AccountMeta::new_readonly(self.perp_asset_map, false),
        ]);
        self.push_trader_indexes(&mut metas);
        self.phoenix(metas, TRANSFER_COLLATERAL, amount)
    }

    /// The accounts Ember's deposit and withdraw both name.
    fn ember_metas(&self, usdc_mint: &Pubkey) -> Result<Vec<AccountMeta>, SolanaError> {
        Ok(vec![
            AccountMeta::new_readonly(self.authority, true),
            AccountMeta::new_readonly(ember_state(&self.program.program_id)?, false),
            AccountMeta::new_readonly(*usdc_mint, false),
            AccountMeta::new(self.canonical_mint, false),
            AccountMeta::new(associated_token_account(&self.authority, usdc_mint)?, false),
            AccountMeta::new(self.wallet_token_account()?, false),
            AccountMeta::new(ember_vault(&self.program.program_id)?, false),
            AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
        ])
    }

    /// Ember `Deposit`: swap `amount` USDC base units in the wallet's USDC
    /// account for as many canonical tokens in its canonical-token account.
    pub fn ember_deposit(
        &self,
        usdc_mint: &Pubkey,
        amount: u64,
    ) -> Result<Instruction, SolanaError> {
        let mut data = Vec::with_capacity(16);
        data.extend_from_slice(&EMBER_DEPOSIT);
        data.extend_from_slice(&amount.to_le_bytes());
        Ok(Instruction {
            program_id: EMBER_PROGRAM_ID,
            accounts: self.ember_metas(usdc_mint)?,
            data,
        })
    }

    /// Ember `Withdraw`: swap canonical tokens back to USDC in the wallet's
    /// USDC account, `amount` base units or, for `None`, all of them. It
    /// spends through [`ember_state`], which must hold an SPL approval.
    pub fn ember_withdraw(
        &self,
        usdc_mint: &Pubkey,
        amount: Option<u64>,
    ) -> Result<Instruction, SolanaError> {
        let mut data = Vec::with_capacity(17);
        data.extend_from_slice(&EMBER_WITHDRAW);
        match amount {
            Some(amount) => {
                data.push(1);
                data.extend_from_slice(&amount.to_le_bytes());
            }
            None => data.push(0),
        }
        Ok(Instruction {
            program_id: EMBER_PROGRAM_ID,
            accounts: self.ember_metas(usdc_mint)?,
            data,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::phoenix::order_entry::instructions::PROD_PROGRAM_ID;
    use sha2::{Digest, Sha256};
    use std::str::FromStr;

    fn key(byte: u8) -> Pubkey {
        Pubkey::from_bytes([byte; 32])
    }

    fn discriminant(name: &str) -> [u8; 8] {
        let hash = Sha256::digest(format!("global:{name}").as_bytes());
        hash[..8].try_into().unwrap()
    }

    fn prod_program() -> ProgramAccounts {
        ProgramAccounts::derive(Pubkey::from_str(PROD_PROGRAM_ID).unwrap()).unwrap()
    }

    fn fake_program() -> ProgramAccounts {
        ProgramAccounts {
            program_id: key(1),
            log_authority: key(2),
            global_config: key(3),
        }
    }

    /// Fake keys for everything but the derived accounts, which only the
    /// mainnet program, mint, and wallet derive vectors for.
    fn collateral() -> CollateralAccounts {
        CollateralAccounts {
            program: prod_program(),
            authority: Pubkey::from_str("GdxfTLSsdSY37G6fZoYtdGDSfgFnbT2EmRpuePZxWShS").unwrap(),
            trader_account: key(5),
            canonical_mint: MAINNET_USDC_MINT,
            perp_asset_map: key(6),
            global_trader_index: vec![key(7), key(8)],
            active_trader_buffer: vec![key(9)],
        }
    }

    fn metas(ix: &Instruction) -> Vec<(Pubkey, bool, bool)> {
        ix.accounts
            .iter()
            .map(|meta| (meta.pubkey, meta.is_signer, meta.is_writable))
            .collect()
    }

    fn pk(text: &str) -> Pubkey {
        Pubkey::from_str(text).unwrap()
    }

    #[test]
    fn discriminants_match_the_sdk_catalog() {
        assert_eq!(discriminant("register_trader"), REGISTER_TRADER);
        assert_eq!(discriminant("deposit_funds"), DEPOSIT_FUNDS);
        assert_eq!(discriminant("withdraw_funds"), WITHDRAW_FUNDS);
        assert_eq!(discriminant("transfer_collateral"), TRANSFER_COLLATERAL);
        assert_eq!(discriminant("deposit"), EMBER_DEPOSIT);
        assert_eq!(discriminant("withdraw"), EMBER_WITHDRAW);
    }

    #[test]
    fn program_ids_match_their_base58() {
        for (key, text) in [
            (
                EMBER_PROGRAM_ID,
                "EMBERpYNE6ehWmXymZZS2skiFmCa9V5dp14e1iduM5qy",
            ),
            (
                SPL_TOKEN_PROGRAM_ID,
                "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
            ),
            (
                ASSOCIATED_TOKEN_PROGRAM_ID,
                "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL",
            ),
            (
                MAINNET_USDC_MINT,
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
            ),
        ] {
            assert_eq!(key.to_string(), text);
        }
    }

    /// Vectors from `solana find-program-derived-address` (Solana CLI): a
    /// seed in the wrong order derives an account the program refuses.
    #[test]
    fn pdas_match_the_solana_cli() {
        let program = prod_program().program_id;
        let wallet = pk("GdxfTLSsdSY37G6fZoYtdGDSfgFnbT2EmRpuePZxWShS");
        assert_eq!(
            global_vault(&program, &MAINNET_USDC_MINT).unwrap(),
            pk("5G4eP6BpJ8rdk82N7KnywDzJ26v5etx3NG7ijETgQqax")
        );
        assert_eq!(
            ember_state(&program).unwrap(),
            pk("6ur7v6AXNpnHeEb6xuk7PyezvZ1i5GrgYyWZkNCpzbRz")
        );
        assert_eq!(
            ember_vault(&program).unwrap(),
            pk("FKcEb4TdPDTRuMnQDpSEPQBcrm15S73xiUD6Qf8ZLUkq")
        );
        assert_eq!(
            associated_token_account(&wallet, &MAINNET_USDC_MINT).unwrap(),
            pk("BTkX5uRTmsBi2UC3vbfvAVBfHy9mUMisbzFvuMKk1HbJ")
        );
    }

    #[test]
    fn register_trader_bytes_and_accounts() {
        let program = fake_program();
        let params = RegisterTrader {
            max_positions: 1,
            trader_preference_bits: PREFERENCE_DISABLE_COLLATERAL_SWEEP,
            trader_pda_index: 4,
            subaccount_index: 5,
        };
        let ix = register_trader(&program, key(10), key(11), &params).unwrap();
        let mut expected = REGISTER_TRADER.to_vec();
        expected.extend(1_u32.to_le_bytes());
        expected.extend(1_u32.to_le_bytes());
        expected.extend([4, 5]);
        assert_eq!(ix.data, expected);
        assert_eq!(ix.program_id, key(1));
        let trader = trader_account(&key(1), &key(11), 4, 5).unwrap();
        assert_eq!(
            metas(&ix),
            vec![
                (key(1), false, false),
                (key(2), false, false),
                (key(3), false, false),
                (key(10), true, true),
                (key(11), false, false),
                (trader, false, true),
                (SYSTEM_PROGRAM_ID, false, false),
            ]
        );
    }

    #[test]
    fn register_trader_refuses_what_the_program_refuses() {
        let program = fake_program();
        let base = RegisterTrader {
            max_positions: 1,
            trader_preference_bits: 0,
            trader_pda_index: 0,
            subaccount_index: 0,
        };
        for (params, error) in [
            (
                RegisterTrader {
                    max_positions: 0,
                    ..base
                },
                RegisterTraderError::MaxPositions(0),
            ),
            (
                RegisterTrader {
                    max_positions: 129,
                    ..base
                },
                RegisterTraderError::MaxPositions(129),
            ),
            (
                RegisterTrader {
                    max_positions: 2,
                    subaccount_index: 1,
                    ..base
                },
                RegisterTraderError::IsolatedMaxPositions(2),
            ),
            (
                RegisterTrader {
                    trader_pda_index: 101,
                    ..base
                },
                RegisterTraderError::TraderPdaIndex(101),
            ),
            (
                RegisterTrader {
                    subaccount_index: 101,
                    ..base
                },
                RegisterTraderError::SubaccountIndex(101),
            ),
            (
                RegisterTrader {
                    trader_preference_bits: 2,
                    ..base
                },
                RegisterTraderError::PreferenceBits(2),
            ),
        ] {
            assert_eq!(
                register_trader(&program, key(10), key(11), &params),
                Err(error)
            );
        }
    }

    #[test]
    fn deposit_funds_bytes_and_accounts() {
        let accounts = collateral();
        let ix = accounts.deposit_funds(1_000_000).unwrap();
        let mut expected = DEPOSIT_FUNDS.to_vec();
        expected.extend(1_000_000_u64.to_le_bytes());
        assert_eq!(ix.data, expected);
        let program = accounts.program;
        assert_eq!(ix.program_id, program.program_id);
        assert_eq!(
            metas(&ix),
            vec![
                (program.program_id, false, false),
                (program.log_authority, false, false),
                (program.global_config, false, true),
                (accounts.authority, true, false),
                (
                    pk("BTkX5uRTmsBi2UC3vbfvAVBfHy9mUMisbzFvuMKk1HbJ"),
                    false,
                    true
                ),
                (key(5), false, true),
                (
                    pk("5G4eP6BpJ8rdk82N7KnywDzJ26v5etx3NG7ijETgQqax"),
                    false,
                    true
                ),
                (SPL_TOKEN_PROGRAM_ID, false, false),
                (key(7), false, true),
                (key(8), false, true),
                (key(9), false, true),
            ]
        );
    }

    #[test]
    fn withdraw_funds_bytes_and_accounts() {
        let accounts = collateral();
        let ix = accounts.withdraw_funds(key(12), 42).unwrap();
        let mut expected = WITHDRAW_FUNDS.to_vec();
        expected.extend(42_u64.to_le_bytes());
        assert_eq!(ix.data, expected);
        let program = accounts.program;
        assert_eq!(
            metas(&ix),
            vec![
                (program.program_id, false, false),
                (program.log_authority, false, false),
                (program.global_config, false, true),
                (accounts.authority, true, false),
                (key(5), false, true),
                (key(6), false, true),
                (
                    pk("5G4eP6BpJ8rdk82N7KnywDzJ26v5etx3NG7ijETgQqax"),
                    false,
                    true
                ),
                (
                    pk("BTkX5uRTmsBi2UC3vbfvAVBfHy9mUMisbzFvuMKk1HbJ"),
                    false,
                    true
                ),
                (SPL_TOKEN_PROGRAM_ID, false, false),
                (key(7), false, true),
                (key(8), false, true),
                (key(9), false, true),
                (key(12), false, true),
            ]
        );
    }

    /// Unlike a deposit, a transfer takes the global config and the perp
    /// asset map read-only; and the source comes before the destination.
    #[test]
    fn transfer_collateral_bytes_and_accounts() {
        let accounts = collateral();
        let ix = accounts.transfer_collateral(key(20), key(21), 7);
        let mut expected = TRANSFER_COLLATERAL.to_vec();
        expected.extend(7_u64.to_le_bytes());
        assert_eq!(ix.data, expected);
        let program = accounts.program;
        assert_eq!(
            metas(&ix),
            vec![
                (program.program_id, false, false),
                (program.log_authority, false, false),
                (program.global_config, false, false),
                (accounts.authority, true, false),
                (key(20), false, true),
                (key(21), false, true),
                (key(6), false, false),
                (key(7), false, true),
                (key(8), false, true),
                (key(9), false, true),
            ]
        );
        let back = accounts.transfer_collateral(key(21), key(20), 7);
        assert_eq!(back.accounts[4].pubkey, key(21));
        assert_eq!(back.accounts[5].pubkey, key(20));
    }

    /// With a fake canonical mint, so the USDC and canonical-token accounts
    /// differ.
    #[test]
    fn ember_deposit_and_withdraw_bytes_and_accounts() {
        let accounts = CollateralAccounts {
            canonical_mint: key(30),
            ..collateral()
        };
        let wallet = accounts.authority;
        let expected_metas = vec![
            (wallet, true, false),
            (
                pk("6ur7v6AXNpnHeEb6xuk7PyezvZ1i5GrgYyWZkNCpzbRz"),
                false,
                false,
            ),
            (MAINNET_USDC_MINT, false, false),
            (key(30), false, true),
            (
                pk("BTkX5uRTmsBi2UC3vbfvAVBfHy9mUMisbzFvuMKk1HbJ"),
                false,
                true,
            ),
            (
                associated_token_account(&wallet, &key(30)).unwrap(),
                false,
                true,
            ),
            (
                pk("FKcEb4TdPDTRuMnQDpSEPQBcrm15S73xiUD6Qf8ZLUkq"),
                false,
                true,
            ),
            (SPL_TOKEN_PROGRAM_ID, false, false),
        ];

        let deposit = accounts.ember_deposit(&MAINNET_USDC_MINT, 5).unwrap();
        assert_eq!(deposit.program_id, EMBER_PROGRAM_ID);
        let mut expected = EMBER_DEPOSIT.to_vec();
        expected.extend(5_u64.to_le_bytes());
        assert_eq!(deposit.data, expected);
        assert_eq!(metas(&deposit), expected_metas);

        let withdraw = accounts
            .ember_withdraw(&MAINNET_USDC_MINT, Some(6))
            .unwrap();
        assert_eq!(withdraw.program_id, EMBER_PROGRAM_ID);
        let mut expected = EMBER_WITHDRAW.to_vec();
        expected.push(1);
        expected.extend(6_u64.to_le_bytes());
        assert_eq!(withdraw.data, expected);
        assert_eq!(metas(&withdraw), expected_metas);

        let all = accounts.ember_withdraw(&MAINNET_USDC_MINT, None).unwrap();
        let mut expected = EMBER_WITHDRAW.to_vec();
        expected.push(0);
        assert_eq!(all.data, expected);
    }
}
