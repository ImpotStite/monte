//! Onboard a strategy's trading key for KURU2 through Kuru Relay: the owner
//! grants it `TRADE` on the owner's root account, and the key installs its
//! `KuruTradingWallet` delegation, in one Relay request that Relay pays for.
//!
//! ```text
//! kuru2_onboard --secrets-env "$HOME/.config/monte/onboard.env"            # check and print the plan
//! kuru2_onboard --secrets-env "$HOME/.config/monte/onboard.env" --expiry-days DAYS --submit   # carry it out
//! ```
//!
//! The env file holds `RPC_URL`, `KURU2_OWNER_ADDRESS`, and the
//! strategy's `STRATEGY_PRIVATE_KEY`. Keep it off
//! the trading host and pass it as a file, never as arguments. Optional:
//! `KURU_RELAY_URL`, `KURU_ACCOUNT_CORE`, `KURU_TRADING_WALLET_DELEGATE`.

use monte_venues::evm::fees;
use monte_venues::kuru::v2::onboard::{OnboardPlan, Onboarding};
use monte_venues::strategy_key;
use std::env;
use std::process::ExitCode;

const OWNER_ADDRESS: &str = "KURU2_OWNER_ADDRESS";
const USAGE: &str = "usage: kuru2_onboard --secrets-env PATH [--submit --expiry-days DAYS]";

fn main() -> ExitCode {
    monte_core::logging::init();
    match run(env::args().skip(1).collect()) {
        Ok(message) => {
            println!("{message}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Vec<String>) -> Result<String, String> {
    let mut submit = false;
    let mut expiry_days = None;
    let mut secrets = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--submit" => submit = true,
            "--expiry-days" => {
                expiry_days = Some(
                    args.next()
                        .ok_or(USAGE)?
                        .parse::<std::num::NonZeroU32>()
                        .map_err(|_| "--expiry-days requires a positive integer")?,
                );
            }
            "--secrets-env" => secrets = Some(args.next().ok_or(USAGE)?),
            "--help" | "-h" => return Err(USAGE.to_owned()),
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    if submit != expiry_days.is_some() {
        return Err(USAGE.to_owned());
    }
    let secrets = secrets.ok_or(USAGE)?;
    let path =
        std::fs::canonicalize(&secrets).map_err(|e| format!("cannot resolve secrets file: {e}"))?;
    validate_secrets_path(&path)?;
    monte_runtime::secrets_env::load(&path)?;
    if env::var_os("KURU2_OWNER_PRIVATE_KEY").is_some() {
        return Err("remove the owner private key and use an external signer".into());
    }
    let rpc_url = fees::rpc_url_from_env().map_err(|error| error.to_string())?;
    let owner_address = env::var(OWNER_ADDRESS)
        .ok()
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| format!("{OWNER_ADDRESS} is not set in {secrets}"))?;
    let trading_key = strategy_key::from_env()?;

    let onboarding = Onboarding::new(&rpc_url, None, None, &owner_address, &trading_key)
        .map_err(|error| error.to_string())?;
    let plan = onboarding.plan().map_err(|error| error.to_string())?;
    let summary = describe(&plan);
    if plan.is_done() {
        return Ok(format_already_onboarded(&summary));
    }
    if !submit {
        return Ok(format!(
            "{summary}\nnothing sent; rerun with --submit --expiry-days DAYS to onboard"
        ));
    }
    let outcome = onboarding
        .execute(&plan, expiry_days.ok_or(USAGE)?.get(), |typed_data| {
            use std::io::{BufRead, Read, Write};
            eprintln!("{summary}\nCheck the following grant on the owner hardware signer.");
            println!("{typed_data}");
            std::io::stdout().flush().map_err(|e| e.to_string())?;
            eprintln!("Enter the 65-byte EIP-712 signature as hex:");
            let mut line = String::new();
            std::io::stdin()
                .lock()
                .take(135)
                .read_line(&mut line)
                .map_err(|e| e.to_string())?;
            Ok(line.trim().to_owned())
        })
        .map_err(|error| format!("{summary}\n{error}"))?;
    Ok(format_outcome(&summary, &plan, &outcome))
}

fn format_already_onboarded(summary: &str) -> String {
    format!(
        "{summary}\nalready onboarded; the existing grant expiry has not changed and the grant was not renewed"
    )
}

fn format_outcome(
    summary: &str,
    plan: &OnboardPlan,
    outcome: &monte_venues::kuru::v2::onboard::OnboardOutcome,
) -> String {
    let expiry = chrono::DateTime::from_timestamp(outcome.grant_expiry as i64, 0)
        .map(|date| date.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| format!("Unix timestamp {}", outcome.grant_expiry));
    format!(
        "{summary}\nonboarded in {}; account {} authorization epoch is now {}.\n\
         Trading grant expires at {expiry}.\n\
         Set \"account_id\": {} in the strategy's venue config and restart any strategy \
         already trading this account: its signed orders now revert.",
        outcome.tx_hash, plan.account_id, outcome.authorization_epoch, plan.account_id
    )
}

fn describe(plan: &OnboardPlan) -> String {
    let todo = match (plan.needs_delegation, plan.needs_grant) {
        (true, _) => "delegate to KuruTradingWallet and grant TRADE",
        (false, true) => "grant TRADE (already delegated)",
        (false, false) => "nothing",
    };
    format!(
        "chain {}\nowner {} (account {})\ntrading wallet {}\nto do: {todo}",
        plan.chain_id, plan.owner, plan.account_id, plan.trading_wallet
    )
}

fn validate_secrets_path(path: &std::path::Path) -> Result<(), String> {
    for dir in path.ancestors().skip(1) {
        if dir.join(".git").try_exists().map_err(|e| e.to_string())? {
            return Err("keep onboarding secrets outside Git worktrees".into());
        }
    }
    let metadata = path.metadata().map_err(|e| e.to_string())?;
    if !metadata.is_file() {
        return Err("onboarding secrets must be a regular file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err("onboarding secrets must be private to their owner".into());
        }
    }
    Ok(())
}

#[test]
fn refuses_onboarding_secrets_in_a_worktree() {
    let root = std::env::temp_dir().join(format!("monte-onboard-test-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join(".git"), "gitdir: elsewhere").unwrap();
    let error = validate_secrets_path(&root.join("onboard.env")).unwrap_err();
    std::fs::remove_file(root.join(".git")).unwrap();
    std::fs::remove_dir(root).unwrap();
    assert!(error.contains("worktree"));
}

#[test]
fn submitting_requires_a_positive_grant_lifetime() {
    for args in [
        vec!["--submit"],
        vec!["--submit", "--expiry-days", "0"],
        vec!["--submit", "--expiry-days", "-1"],
        vec!["--expiry-days", "1"],
    ] {
        let error = run(args.into_iter().map(String::from).collect()).unwrap_err();
        assert!(error.contains("--expiry-days"));
    }
}

#[test]
fn onboarding_messages_report_grant_expiry_and_no_renewal() {
    let plan = OnboardPlan {
        chain_id: 143,
        owner: "0x0000000000000000000000000000000000000001".into(),
        trading_wallet: "0x0000000000000000000000000000000000000002".into(),
        account_id: 7,
        needs_delegation: false,
        needs_grant: true,
    };
    let outcome = monte_venues::kuru::v2::onboard::OnboardOutcome {
        tx_hash: "0xtest".into(),
        authorization_epoch: 4,
        grant_expiry: 1_800_000_000,
    };
    let message = format_outcome("test plan", &plan, &outcome);
    assert!(
        message.contains("Trading grant expires at 2027-01-15 08:00:00 UTC"),
        "{message}"
    );
    let message = format_already_onboarded("test plan");
    assert!(message.contains("expiry has not changed"), "{message}");
    assert!(message.contains("grant was not renewed"), "{message}");
}
