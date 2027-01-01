//! Reading the words a pool's events and storage hold.
use anyhow::{Result, bail, ensure};
use monte_venues::evm::abi::Word;
use monte_venues::univ4::{MAX_TICK, MIN_TICK};
use num_bigint::BigUint;
use std::collections::BTreeMap;
use std::future::Future;

/// An unsigned word that must fit in `bits` bits.
pub(crate) fn unsigned(word: &[u8], bits: u64) -> Result<BigUint> {
    let value = BigUint::from_bytes_be(word);
    ensure!(
        value.bits() <= bits,
        "{} is not a uint{bits}",
        hex::encode(word)
    );
    Ok(value)
}

/// A two's-complement word that must fit in a signed `bits`-bit integer, at
/// most 128.
pub(crate) fn signed(word: &[u8], bits: u32) -> Result<i128> {
    debug_assert!(bits <= 128);
    let negative = word[0] & 0x80 != 0;
    let fill = if negative { 0xff } else { 0 };
    if word[..16].iter().any(|byte| *byte != fill) {
        bail!("{} is not an int{bits}", hex::encode(word));
    }
    let value = i128::from_be_bytes(word[16..].try_into().expect("16 bytes"));
    if bits < 128 {
        let bound = 1i128 << (bits - 1);
        ensure!(
            (-bound..bound).contains(&value),
            "{} is not an int{bits}",
            hex::encode(word)
        );
    }
    Ok(value)
}

/// The `liquidityNet` of every initialized tick in `tick_range` (inclusive,
/// clamped to `[MIN_TICK, MAX_TICK]`), leaving out zeros. `bitmap_slot` and
/// `tick_slot` give the storage slots of a tick bitmap word and of a tick's
/// info; `read` reads the words at slots, however the venue reaches the pool's
/// storage.
///
/// Every such tick has its bit set in the bitmap, by tick divided by the
/// spacing, and its info's first word holds `liquidityNet` in its high 128
/// bits, in v3 and v4 alike.
pub(crate) async fn initialized_ticks<Read, Fut>(
    spacing: i32,
    tick_range: (i32, i32),
    bitmap_slot: impl Fn(i16) -> Word,
    tick_slot: impl Fn(i32) -> Word,
    read: Read,
) -> Result<BTreeMap<i32, i128>>
where
    Read: Fn(Vec<Word>) -> Fut,
    Fut: Future<Output = Result<Vec<Word>>>,
{
    ensure!(spacing > 0, "tick spacing {spacing}");
    let lo = tick_range.0.clamp(MIN_TICK, MAX_TICK);
    let hi = tick_range.1.clamp(MIN_TICK, MAX_TICK);
    ensure!(lo <= hi, "empty tick range {lo}..={hi}");
    let first_word = (lo.div_euclid(spacing) >> 8) as i16;
    let last_word = (hi.div_euclid(spacing) >> 8) as i16;
    let words: Vec<i16> = (first_word..=last_word).collect();
    let bitmap = read(words.iter().map(|word| bitmap_slot(*word)).collect()).await?;
    ensure!(
        bitmap.len() == words.len(),
        "read {} bitmap words for {}",
        bitmap.len(),
        words.len()
    );
    let mut ticks = Vec::new();
    for (word, bits) in words.iter().zip(&bitmap) {
        for (byte_index, byte) in bits.iter().enumerate() {
            for bit in 0..8 {
                if byte & (1 << bit) != 0 {
                    let position = (31 - byte_index) * 8 + bit;
                    let tick = (i32::from(*word) * 256 + position as i32) * spacing;
                    if (lo..=hi).contains(&tick) {
                        ticks.push(tick);
                    }
                }
            }
        }
    }
    if ticks.is_empty() {
        return Ok(BTreeMap::new());
    }
    ticks.sort_unstable();
    let infos = read(ticks.iter().map(|tick| tick_slot(*tick)).collect()).await?;
    ensure!(
        infos.len() == ticks.len(),
        "read {} tick infos for {}",
        infos.len(),
        ticks.len()
    );
    let mut net = BTreeMap::new();
    for (tick, info) in ticks.iter().zip(&infos) {
        let value = i128::from_be_bytes(info[..16].try_into().expect("16 bytes"));
        if value != 0 {
            net.insert(*tick, value);
        }
    }
    Ok(net)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn word(bytes: &[u8]) -> Word {
        let mut word = [0u8; 32];
        word[32 - bytes.len()..].copy_from_slice(bytes);
        word
    }

    #[test]
    fn words_decode_within_their_widths() {
        assert_eq!(unsigned(&word(&[1, 0]), 16).unwrap(), BigUint::from(256u32));
        assert!(unsigned(&word(&[1, 0]), 8).is_err());
        let mut minus_one = [0xff; 32];
        assert_eq!(signed(&minus_one, 24).unwrap(), -1);
        minus_one[0] = 0x7f;
        assert!(signed(&minus_one, 128).is_err());
    }

    /// Bits for compressed ticks -1 and 2 at spacing 10: ticks -10 and 20.
    #[test]
    fn set_bits_are_the_initialized_ticks() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let bitmap_slot = |word: i16| word_for(1, i64::from(word));
        let tick_slot = |tick: i32| word_for(2, i64::from(tick));
        let net = runtime
            .block_on(initialized_ticks(
                10,
                (-500, 500),
                bitmap_slot,
                tick_slot,
                |slots| async move {
                    Ok(slots
                        .iter()
                        .map(|slot| match (slot[0], read_i64(slot)) {
                            // Word -1's top bit is compressed tick -1; word 0's
                            // bit 2 is compressed tick 2.
                            (1, -1) => word_with_bit(255),
                            (1, 0) => word_with_bit(2),
                            (2, -10) => net_word(5),
                            (2, 20) => net_word(-5),
                            _ => [0; 32],
                        })
                        .collect())
                },
            ))
            .unwrap();
        assert_eq!(net, BTreeMap::from([(-10, 5), (20, -5)]));
    }

    #[test]
    fn initialized_ticks_reads_only_requested_window() {
        use std::sync::{Arc, Mutex};

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let bitmap_slot = |word: i16| word_for(1, i64::from(word));
        let tick_slot = |tick: i32| word_for(2, i64::from(tick));
        let requested_words = Arc::new(Mutex::new(Vec::new()));
        let requested_ticks = Arc::new(Mutex::new(Vec::new()));
        let words_seen = Arc::clone(&requested_words);
        let ticks_seen = Arc::clone(&requested_ticks);

        // At spacing 10, word 0 covers ticks 0..=2550 and word -1 covers -2560..=-10.
        // Bit 2 in word 0 is tick 20 (inside -100..=100); bit 20 in word 0 is tick 200 (outside).
        // Word 10 is completely outside -100..=100 and must never be requested.
        let mut word0 = word_with_bit(2);
        let bit20 = word_with_bit(20);
        for (dst, src) in word0.iter_mut().zip(&bit20) {
            *dst |= *src;
        }
        let net = runtime
            .block_on(initialized_ticks(
                10,
                (-100, 100),
                bitmap_slot,
                tick_slot,
                move |slots| {
                    let words_seen = Arc::clone(&words_seen);
                    let ticks_seen = Arc::clone(&ticks_seen);
                    async move {
                        Ok(slots
                            .iter()
                            .map(|slot| match (slot[0], read_i64(slot)) {
                                (1, word) => {
                                    words_seen.lock().unwrap().push(word);
                                    match word {
                                        -1 => word_with_bit(255),
                                        0 => word0,
                                        _ => [0; 32],
                                    }
                                }
                                (2, tick) => {
                                    ticks_seen.lock().unwrap().push(tick);
                                    match tick {
                                        -10 => net_word(5),
                                        20 => net_word(-5),
                                        _ => [0; 32],
                                    }
                                }
                                _ => [0; 32],
                            })
                            .collect())
                    }
                },
            ))
            .unwrap();
        assert_eq!(net, BTreeMap::from([(-10, 5), (20, -5)]));
        assert_eq!(*requested_words.lock().unwrap(), vec![-1, 0]);
        assert_eq!(*requested_ticks.lock().unwrap(), vec![-10, 20]);
    }

    fn word_for(kind: u8, key: i64) -> Word {
        let mut slot = [0u8; 32];
        slot[0] = kind;
        slot[24..].copy_from_slice(&key.to_be_bytes());
        slot
    }

    fn read_i64(slot: &Word) -> i64 {
        i64::from_be_bytes(slot[24..].try_into().unwrap())
    }

    fn word_with_bit(bit: usize) -> Word {
        let mut word = [0u8; 32];
        word[31 - bit / 8] = 1 << (bit % 8);
        word
    }

    fn net_word(net: i128) -> Word {
        let mut word = [0u8; 32];
        word[..16].copy_from_slice(&net.to_be_bytes());
        word
    }
}
