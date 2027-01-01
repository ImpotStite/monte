use super::*;
use crate::clmm::{BASE_CHAIN_ID, BASE_WRAPPED_NATIVE, ELYSIUM_CHAIN_ID, ELYSIUM_WRAPPED_NATIVE};
use crate::evm::abi::{encode_call, int_word, uint_word};
use crate::evm::hex::{parse_address, parse_contract_address};
use crate::evm::market_definition::ViewCall;
use crate::slipstream::{BASE_FACTORY, ELYSIUM_FACTORY};

const WHYPE_KNTQ_POOL: &str = "0x5ecb73050f35d8bd67231512c3bef91ad0b3dcc7";
const KNTQ: &str = "0xe45a355d9e9cad2ad85f2d03e3ee3102a036acf0";
const USDC: &str = "0xb47c4c8f73f009cc0c0d3f92b388d13e293f0b65";

fn encode_string(value: &str) -> Vec<u8> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(64 + bytes.len().div_ceil(32) * 32);
    out.extend_from_slice(&uint_word(32));
    out.extend_from_slice(&uint_word(bytes.len() as u128));
    out.extend_from_slice(bytes);
    let pad = (32 - bytes.len() % 32) % 32;
    out.extend(std::iter::repeat_n(0, pad));
    out
}

struct MockViews {
    pool_factory: String,
    queried_factory: String,
    pool: String,
    token0: (&'static str, &'static str, u32),
    token1: (&'static str, &'static str, u32),
    fee: u32,
    unstaked_fee: u32,
    tick_spacing: i32,
    listed_pool: &'static str,
}

impl ViewCall for MockViews {
    async fn call(&self, to: String, data: Vec<u8>) -> Result<Vec<u8>, String> {
        let sel = &data[..4];
        if to.eq_ignore_ascii_case(&self.pool) {
            if sel == &encode_call("factory()", &[])[..4] {
                return Ok(
                    address_word(&parse_contract_address(&self.pool_factory).unwrap()).to_vec(),
                );
            }
            if sel == &encode_call("token0()", &[])[..4] {
                return Ok(address_word(&parse_contract_address(self.token0.0).unwrap()).to_vec());
            }
            if sel == &encode_call("token1()", &[])[..4] {
                return Ok(address_word(&parse_contract_address(self.token1.0).unwrap()).to_vec());
            }
            if sel == &encode_call("fee()", &[])[..4] {
                return Ok(uint_word(u128::from(self.fee)).to_vec());
            }
            if sel == &encode_call("unstakedFee()", &[])[..4] {
                return Ok(uint_word(u128::from(self.unstaked_fee)).to_vec());
            }
            if sel == &encode_call("tickSpacing()", &[])[..4] {
                return Ok(int_word(i128::from(self.tick_spacing)).to_vec());
            }
        } else if to.eq_ignore_ascii_case(&self.queried_factory) {
            let expected = encode_call(
                "getPool(address,address,int24)",
                &[
                    address_word(&parse_contract_address(self.token0.0).unwrap()),
                    address_word(&parse_contract_address(self.token1.0).unwrap()),
                    int_word(i128::from(self.tick_spacing)),
                ],
            );
            if data == expected {
                return Ok(address_word(&parse_address(self.listed_pool).unwrap()).to_vec());
            }
        } else if to.eq_ignore_ascii_case(self.token0.0) {
            if sel == &encode_call("symbol()", &[])[..4] {
                return Ok(encode_string(self.token0.1));
            }
            if sel == &encode_call("decimals()", &[])[..4] {
                return Ok(uint_word(u128::from(self.token0.2)).to_vec());
            }
        } else if to.eq_ignore_ascii_case(self.token1.0) {
            if sel == &encode_call("symbol()", &[])[..4] {
                return Ok(encode_string(self.token1.1));
            }
            if sel == &encode_call("decimals()", &[])[..4] {
                return Ok(uint_word(u128::from(self.token1.2)).to_vec());
            }
        }
        Ok(Vec::new())
    }
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

#[test]
fn resolves_aero_whype_kntq_as_inverted_kntqhype() {
    let views = MockViews {
        pool_factory: ELYSIUM_FACTORY.to_owned(),
        queried_factory: ELYSIUM_FACTORY.to_owned(),
        pool: WHYPE_KNTQ_POOL.to_owned(),
        token0: (ELYSIUM_WRAPPED_NATIVE, "WHYPE", 18),
        token1: (KNTQ, "KNTQ", 18),
        fee: 2168,
        unstaked_fee: 0,
        tick_spacing: 200,
        listed_pool: WHYPE_KNTQ_POOL,
    };
    let def = block_on(fetch_definition(
        &views,
        ELYSIUM_CHAIN_ID,
        ELYSIUM_FACTORY,
        WHYPE_KNTQ_POOL,
    ))
    .unwrap();
    assert_eq!(def.instrument, "SLIPSTREAM.99901.KNTQHYPE_200");
    assert_eq!(def.base, "KNTQ");
    assert_eq!(def.quote, "HYPE");
    assert_eq!(def.base_token, ELYSIUM_WRAPPED_NATIVE);
    assert_eq!(def.quote_token, KNTQ);
    assert_eq!(
        (def.fee, def.unstaked_fee, def.tick_spacing),
        (2168, 0, 200)
    );
    assert!(def.inverted);
}

#[test]
fn resolves_aero_usdc_whype_as_inverted_hypeusdc() {
    let pool = "0x97796d80b6a1db78632f7451196b04f307329eb6";
    let views = MockViews {
        pool_factory: ELYSIUM_FACTORY.to_owned(),
        queried_factory: ELYSIUM_FACTORY.to_owned(),
        pool: pool.to_owned(),
        token0: (USDC, "USDC", 6),
        token1: (ELYSIUM_WRAPPED_NATIVE, "WHYPE", 18),
        fee: 501,
        unstaked_fee: 0,
        tick_spacing: 100,
        listed_pool: pool,
    };
    let def = block_on(fetch_definition(
        &views,
        ELYSIUM_CHAIN_ID,
        ELYSIUM_FACTORY,
        pool,
    ))
    .unwrap();
    assert_eq!(def.instrument, "SLIPSTREAM.99901.HYPEUSDC_100");
    assert_eq!((def.base_decimals, def.quote_decimals), (6, 18));
    assert!(def.inverted);
}

#[test]
fn refuses_wrong_factory_or_unlisted_pool() {
    let unlisted = MockViews {
        pool_factory: ELYSIUM_FACTORY.to_owned(),
        queried_factory: ELYSIUM_FACTORY.to_owned(),
        pool: WHYPE_KNTQ_POOL.to_owned(),
        token0: (ELYSIUM_WRAPPED_NATIVE, "WHYPE", 18),
        token1: (KNTQ, "KNTQ", 18),
        fee: 2168,
        unstaked_fee: 0,
        tick_spacing: 200,
        listed_pool: "0x0000000000000000000000000000000000000000",
    };
    let err = block_on(fetch_definition(
        &unlisted,
        ELYSIUM_CHAIN_ID,
        ELYSIUM_FACTORY,
        WHYPE_KNTQ_POOL,
    ))
    .unwrap_err();
    assert!(err.contains("lists 0x000000"), "{err}");

    let wrong_factory = MockViews {
        pool_factory: "0x1111111111111111111111111111111111111111".to_owned(),
        queried_factory: ELYSIUM_FACTORY.to_owned(),
        pool: WHYPE_KNTQ_POOL.to_owned(),
        token0: (ELYSIUM_WRAPPED_NATIVE, "WHYPE", 18),
        token1: (KNTQ, "KNTQ", 18),
        fee: 2168,
        unstaked_fee: 0,
        tick_spacing: 200,
        listed_pool: "0x0000000000000000000000000000000000000000",
    };
    let err = block_on(fetch_definition(
        &wrong_factory,
        ELYSIUM_CHAIN_ID,
        ELYSIUM_FACTORY,
        WHYPE_KNTQ_POOL,
    ))
    .unwrap_err();
    assert!(err.contains("was deployed by"), "{err}");
}

#[test]
fn resolves_base_aerodrome_weth_usdc() {
    let pool = "0xb2cc224c1c9fee385f8ad6a55b4d94e92359dc59";
    let base_usdc = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913";
    let views = MockViews {
        pool_factory: BASE_FACTORY.to_owned(),
        queried_factory: BASE_FACTORY.to_owned(),
        pool: pool.to_owned(),
        token0: (BASE_WRAPPED_NATIVE, "WETH", 18),
        token1: (base_usdc, "USDC", 6),
        fee: 131,
        unstaked_fee: 100_000,
        tick_spacing: 100,
        listed_pool: pool,
    };
    let def = block_on(fetch_definition(&views, BASE_CHAIN_ID, BASE_FACTORY, pool)).unwrap();
    assert_eq!(def.instrument, "SLIPSTREAM.8453.ETHUSDC_100");
    assert_eq!(def.base, "ETH");
    assert_eq!(def.quote, "USDC");
    assert_eq!(
        (def.fee, def.unstaked_fee, def.tick_spacing),
        (131, 100_000, 100)
    );
    assert!(!def.inverted);
    let json = serde_json::to_string(&def).unwrap();
    assert!(!json.contains("\"inverted\""), "{json}");
    assert_eq!(
        serde_json::from_str::<MarketDefinition>(&json).unwrap(),
        def
    );
}

#[test]
fn fetch_definition_and_resolve_reject_unsupported_chains_and_bad_addresses_upfront() {
    struct PanicViews;
    impl ViewCall for PanicViews {
        async fn call(&self, _to: String, _data: Vec<u8>) -> Result<Vec<u8>, String> {
            panic!("RPC view must not be called on unsupported chain or bad factory");
        }
    }

    for non_slipstream in [1, 143, 999, 42161, 999_999] {
        let err = block_on(fetch_definition(
            &PanicViews,
            non_slipstream,
            ELYSIUM_FACTORY,
            WHYPE_KNTQ_POOL,
        ))
        .unwrap_err();
        assert!(
            err.contains("Slipstream") || err.contains("SLIPSTREAM"),
            "{err}"
        );

        let err = resolve(
            non_slipstream,
            ELYSIUM_FACTORY,
            WHYPE_KNTQ_POOL,
            &ChainPool {
                factory: ELYSIUM_FACTORY.to_owned(),
                token0: crate::evm::market_definition::Token {
                    address: ELYSIUM_WRAPPED_NATIVE.to_owned(),
                    symbol: "WHYPE".to_owned(),
                    decimals: 18,
                },
                token1: crate::evm::market_definition::Token {
                    address: KNTQ.to_owned(),
                    symbol: "KNTQ".to_owned(),
                    decimals: 18,
                },
                fee: 500,
                unstaked_fee: 0,
                tick_spacing: 100,
            },
        )
        .unwrap_err();
        assert!(err.contains("SLIPSTREAM"), "{err}");
    }

    for bad_factory in [
        "0x0000000000000000000000000000000000000000",
        "not-an-address",
    ] {
        let err =
            block_on(fetch_chain_pool(&PanicViews, bad_factory, WHYPE_KNTQ_POOL)).unwrap_err();
        assert!(err.contains("factory"), "{err}");
    }
}

#[test]
fn wrong_factory_short_circuits_and_abi_bounds_are_enforced() {
    // Wrong factory fails right after fetch_v3_pool_views without calling unstakedFee/getPool/fetch_token.
    struct GuardedViews;
    impl ViewCall for GuardedViews {
        async fn call(&self, to: String, data: Vec<u8>) -> Result<Vec<u8>, String> {
            let sel = &data[..4];
            if to.eq_ignore_ascii_case(WHYPE_KNTQ_POOL) {
                if sel == &encode_call("factory()", &[])[..4] {
                    return Ok(address_word(
                        &parse_contract_address("0x1111111111111111111111111111111111111111")
                            .unwrap(),
                    )
                    .to_vec());
                }
                if sel == &encode_call("token0()", &[])[..4] {
                    return Ok(address_word(
                        &parse_contract_address(ELYSIUM_WRAPPED_NATIVE).unwrap(),
                    )
                    .to_vec());
                }
                if sel == &encode_call("token1()", &[])[..4] {
                    return Ok(address_word(&parse_contract_address(KNTQ).unwrap()).to_vec());
                }
                if sel == &encode_call("fee()", &[])[..4] {
                    return Ok(uint_word(500).to_vec());
                }
                if sel == &encode_call("tickSpacing()", &[])[..4] {
                    return Ok(int_word(200).to_vec());
                }
            }
            panic!("unexpected view call to {to}");
        }
    }
    let err = block_on(fetch_chain_pool(
        &GuardedViews,
        ELYSIUM_FACTORY,
        WHYPE_KNTQ_POOL,
    ))
    .unwrap_err();
    assert!(err.contains("was deployed by"), "{err}");

    // Unstaked fee == 1_000_000 succeeds while 1_000_001 is rejected.
    let valid_100pct_skim = MockViews {
        pool_factory: ELYSIUM_FACTORY.to_owned(),
        queried_factory: ELYSIUM_FACTORY.to_owned(),
        pool: WHYPE_KNTQ_POOL.to_owned(),
        token0: (ELYSIUM_WRAPPED_NATIVE, "WHYPE", 18),
        token1: (KNTQ, "KNTQ", 18),
        fee: 500,
        unstaked_fee: 1_000_000,
        tick_spacing: 200,
        listed_pool: WHYPE_KNTQ_POOL,
    };
    let def = block_on(fetch_definition(
        &valid_100pct_skim,
        ELYSIUM_CHAIN_ID,
        ELYSIUM_FACTORY,
        WHYPE_KNTQ_POOL,
    ))
    .unwrap();
    assert_eq!(def.unstaked_fee, 1_000_000);

    let too_high_skim = MockViews {
        unstaked_fee: 1_000_001,
        ..valid_100pct_skim
    };
    assert!(
        block_on(fetch_definition(
            &too_high_skim,
            ELYSIUM_CHAIN_ID,
            ELYSIUM_FACTORY,
            WHYPE_KNTQ_POOL,
        ))
        .is_err()
    );

    // Invalid int24 sign extension (0x01 in upper byte) is rejected, and MAX_INT24+1 in resolve is rejected.
    struct MalformedViews {
        tick_spacing_word: Vec<u8>,
        factory_bytes: Vec<u8>,
        token1_addr: &'static str,
    }
    impl ViewCall for MalformedViews {
        async fn call(&self, to: String, data: Vec<u8>) -> Result<Vec<u8>, String> {
            let sel = &data[..4];
            if to.eq_ignore_ascii_case(WHYPE_KNTQ_POOL) {
                if sel == &encode_call("factory()", &[])[..4] {
                    return Ok(self.factory_bytes.clone());
                }
                if sel == &encode_call("token0()", &[])[..4] {
                    return Ok(address_word(
                        &parse_contract_address(ELYSIUM_WRAPPED_NATIVE).unwrap(),
                    )
                    .to_vec());
                }
                if sel == &encode_call("token1()", &[])[..4] {
                    return Ok(address_word(&parse_address(self.token1_addr).unwrap()).to_vec());
                }
                if sel == &encode_call("fee()", &[])[..4] {
                    return Ok(uint_word(500).to_vec());
                }
                if sel == &encode_call("tickSpacing()", &[])[..4] {
                    return Ok(self.tick_spacing_word.clone());
                }
            }
            Ok(Vec::new())
        }
    }

    let mut bad_int24 = uint_word(200);
    bad_int24[0] = 0x01;
    let err = block_on(fetch_v3_pool_views(
        &MalformedViews {
            tick_spacing_word: bad_int24.to_vec(),
            factory_bytes: address_word(&parse_contract_address(ELYSIUM_FACTORY).unwrap()).to_vec(),
            token1_addr: KNTQ,
        },
        VENUE,
        WHYPE_KNTQ_POOL,
    ))
    .err()
    .unwrap();
    assert!(err.contains("int24"), "{err}");

    let err_non_empty_addr = block_on(fetch_v3_pool_views(
        &MalformedViews {
            tick_spacing_word: int_word(200).to_vec(),
            factory_bytes: vec![0xaa, 0xbb],
            token1_addr: KNTQ,
        },
        VENUE,
        WHYPE_KNTQ_POOL,
    ))
    .err()
    .unwrap();
    assert!(
        !err_non_empty_addr.contains("answers nothing"),
        "{err_non_empty_addr}"
    );

    let err_zero_token = block_on(fetch_v3_pool_views(
        &MalformedViews {
            tick_spacing_word: int_word(200).to_vec(),
            factory_bytes: address_word(&parse_contract_address(ELYSIUM_FACTORY).unwrap()).to_vec(),
            token1_addr: "0x0000000000000000000000000000000000000000",
        },
        VENUE,
        WHYPE_KNTQ_POOL,
    ))
    .err()
    .unwrap();
    assert!(err_zero_token.contains("zero"), "{err_zero_token}");

    let err_same_tokens = block_on(fetch_v3_pool_views(
        &MalformedViews {
            tick_spacing_word: int_word(200).to_vec(),
            factory_bytes: address_word(&parse_contract_address(ELYSIUM_FACTORY).unwrap()).to_vec(),
            token1_addr: ELYSIUM_WRAPPED_NATIVE,
        },
        VENUE,
        WHYPE_KNTQ_POOL,
    ))
    .err()
    .unwrap();
    assert!(
        err_same_tokens.contains("token0 equals token1"),
        "{err_same_tokens}"
    );

    let err_tick_overflow = resolve(
        ELYSIUM_CHAIN_ID,
        ELYSIUM_FACTORY,
        WHYPE_KNTQ_POOL,
        &ChainPool {
            factory: ELYSIUM_FACTORY.to_owned(),
            token0: crate::evm::market_definition::Token {
                address: ELYSIUM_WRAPPED_NATIVE.to_owned(),
                symbol: "WHYPE".to_owned(),
                decimals: 18,
            },
            token1: crate::evm::market_definition::Token {
                address: KNTQ.to_owned(),
                symbol: "KNTQ".to_owned(),
                decimals: 18,
            },
            fee: 500,
            unstaked_fee: 0,
            tick_spacing: crate::univ3::definition::MAX_INT24 + 1,
        },
    )
    .unwrap_err();
    assert!(
        err_tick_overflow.contains("tick spacing"),
        "{err_tick_overflow}"
    );
}
