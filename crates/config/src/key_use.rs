/// How a venue uses its signing key, which decides whether two venues in a
/// multi-venue strategy may share one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyUse {
    /// Sends its own transactions, numbered from the key's account nonce:
    /// Crystal and KURU2 with `order_entry` `direct`. A second sender
    /// on the key would take its nonces, and Crystal stops when the
    /// nonce moves under it.
    AccountNonce,
    /// Signs Kuru Relay intents, numbered by the key's own intent nonce on
    /// the trading wallet, and sends no transaction: KURU2 through Relay. Its
    /// account nonce never moves.
    RelayIntents,
    /// Signs Solana transactions whose replay protection is a recent blockhash
    /// rather than a sequential account nonce (Phoenix). Multiple Solana venues
    /// in one strategy can keep concurrent in-flight transactions from the same
    /// cross-margin wallet without nonce collisions, so any number of
    /// `SolanaBlockhash` venues may share a key with each other (but not with
    /// EVM or off-chain venues).
    SolanaBlockhash,
    /// Signs for an off-chain or non-EVM venue (AftermathPerps, Arcus, Atlas,
    /// Extended, HelloTrade, Hyperliquid, Kalshi, Lighter, QFEX, Travix), whose signing
    /// nonces are not checked against the others; it shares its key with nothing.
    Unshared,
}

impl KeyUse {
    /// Whether venues using one key in these ways can share it: any number of
    /// [`KeyUse::SolanaBlockhash`] venues may share a Solana wallet with each
    /// other; otherwise at most one moves the EVM account nonce, at most one
    /// signs Relay intents (two would interleave intent nonces and each other's
    /// would revert), and none is [`KeyUse::Unshared`] unless it is alone.
    pub fn can_share(uses: &[KeyUse]) -> bool {
        let count = |kind| uses.iter().filter(|&&used| used == kind).count();
        uses.len() <= 1
            || uses.iter().all(|&used| used == KeyUse::SolanaBlockhash)
            || (count(KeyUse::Unshared) == 0
                && count(KeyUse::SolanaBlockhash) == 0
                && count(KeyUse::AccountNonce) <= 1
                && count(KeyUse::RelayIntents) <= 1)
    }
}
