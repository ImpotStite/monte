use crate::apply::apply_envelope;
use crate::config::ViewerConfig;
use crate::control::apply_control_response_status;
use crate::http::{
    StreamEncoding, allowed_hosts, cors_headers, handle_http_client,
    handle_http_client_with_bound_ip, ladder_instruments, parse_host_header, query_param,
};
use crate::state::{LOG_EVENT_BACKLOG, SharedState, ViewerStrategy, ViewerStrategyMarkout};
use crate::strategy_history::{HISTORY_CAPACITY, HISTORY_SAMPLE_INTERVAL_NS};
use crate::strategy_log::StrategyLogBatch;
use crate::trades::{LadderTrade, RecentTrades, TRADE_FADE};
use crate::ui::{INDEX_HTML, index_html_from_source};
use monte_core::{InstrumentId, Side};
use monte_engine::MarketDataEngine;
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_signals::{SignalGraph, SignalRegistry};
use serde_json::json;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::mpsc::TryRecvError;
use std::time::Duration;

#[test]
fn applies_delta_through_market_data_engine() {
    let registry = SignalRegistry::with_builtins();
    let signal_graph = SignalGraph::from_configs(&[], &registry).unwrap();
    let mut engine = MarketDataEngine::new(signal_graph, Vec::<InstrumentId>::new());
    let payload = json!({
        "schema_version": 1,
        "feed_id": "COINBASE.MONUSD.default",
        "exchange": "COINBASE",
        "instrument": "MONUSD",
        "channel": "default",
        "event_ts_ns": 1780000000000000000_u64,
        "updates": [{
            "type": "BookDelta",
            "side": "bid",
            "price": 1.25,
            "qty_after": 3.0
        }]
    });
    let envelope = parse_market_data_envelope(payload.to_string().as_bytes())
        .unwrap()
        .unwrap();
    let applied = apply_envelope(envelope, &mut engine, 10).unwrap().unwrap();

    assert_eq!(applied.books.len(), 1);
    assert_eq!(applied.books[0].instrument, "COINBASE.MONUSD");
    assert_eq!(applied.books[0].bids[0].price, 1.25);
    assert_eq!(applied.books[0].bids[0].quantity, 3.0);
    // One delta is not a book: the ladder renders as unseeded until a
    // snapshot arrives.
    assert!(!applied.books[0].valid);
}

#[test]
fn a_snapshot_marks_the_ladder_seeded() {
    let registry = SignalRegistry::with_builtins();
    let signal_graph = SignalGraph::from_configs(&[], &registry).unwrap();
    let mut engine = MarketDataEngine::new(signal_graph, Vec::<InstrumentId>::new());
    let payload = json!({
        "schema_version": 1,
        "feed_id": "COINBASE.MONUSD.default",
        "exchange": "COINBASE",
        "instrument": "MONUSD",
        "channel": "default",
        "event_ts_ns": 1780000000000000000_u64,
        "updates": [{
            "type": "BookSnapshot",
            "bids": [{"price": 1.25, "quantity": 3.0}],
            "asks": [{"price": 1.26, "quantity": 4.0}]
        }]
    });
    let envelope = parse_market_data_envelope(payload.to_string().as_bytes())
        .unwrap()
        .unwrap();
    let applied = apply_envelope(envelope, &mut engine, 10).unwrap().unwrap();

    assert!(applied.books[0].valid);
}

#[test]
fn parses_cli_subjects_and_nats_url() {
    let config = ViewerConfig::from_env_and_args([
        "--bind".to_owned(),
        "0.0.0.0:9000".to_owned(),
        "--nats-url".to_owned(),
        "nats://localhost:4222".to_owned(),
        "--clear-subjects".to_owned(),
        "--subject".to_owned(),
        "md.kuru.monusdc.default".to_owned(),
        "--book-depth".to_owned(),
        "25".to_owned(),
        "--allowed-origin".to_owned(),
        "https://viewer.example.com".to_owned(),
        "--ui-from-source".to_owned(),
        "--read-only".to_owned(),
    ])
    .unwrap();

    assert_eq!(config.bind_addr, "0.0.0.0:9000");
    assert_eq!(config.nats_addr, "localhost:4222");
    assert_eq!(config.subjects, vec!["md.kuru.monusdc.default"]);
    assert_eq!(
        config.strategy_subjects,
        vec!["strategy.*.status", "strategy.*.log"]
    );
    assert_eq!(config.book_depth, 25);
    assert_eq!(config.allowed_origins, vec!["https://viewer.example.com"]);
    assert!(config.ui_from_source);
    assert!(config.read_only);
}

/// The viewer serves its NATS label to the browser, so the password never
/// reaches it, nor its `Debug`; the address keeps it for `CONNECT`. A URL
/// whose credentials are not percent-encoded is refused, and its error
/// carries none of them either.
#[test]
fn the_nats_label_never_carries_the_password() {
    for (password, encoded) in [
        ("s3cret", "s3cret"),
        ("s3/cret", "s3%2Fcret"),
        ("s3?c#r et", "s3%3Fc%23r%20et"),
    ] {
        let config = ViewerConfig::from_env_and_args([
            "--nats-url".to_owned(),
            format!("nats://viewer:{encoded}@localhost:4222"),
        ])
        .unwrap();
        assert_eq!(config.nats_label, "nats://viewer:***@localhost:4222");
        assert_eq!(config.nats_addr, format!("viewer:{encoded}@localhost:4222"));
        let debug = format!("{config:?}");
        assert!(!debug.contains(encoded), "{debug}");
        assert!(!debug.contains(password), "{debug}");
    }
    for url in [
        "nats://viewer:s3/cret@localhost:4222",
        "nats://viewer:s3 cret@localhost:4222",
        "wss://viewer:s3cret@localhost:4222",
        "nats://viewer:s3cret@",
    ] {
        let error =
            ViewerConfig::from_env_and_args(["--nats-url".to_owned(), url.to_owned()]).unwrap_err();
        let message = format!("{error:#}");
        for secret in ["s3/cret", "s3 cret", "s3cret"] {
            assert!(!message.contains(secret), "{url}: {message}");
        }
    }
}

#[test]
fn cors_headers_require_an_allowed_origin() {
    let mut config = ViewerConfig {
        bind_addr: "127.0.0.1:8787".to_owned(),
        nats_addr: "127.0.0.1:4222".to_owned(),
        nats_label: "127.0.0.1:4222".to_owned(),
        subjects: vec!["md.*.*.*".to_owned()],
        strategy_subjects: vec!["strategy.*.status".to_owned()],
        book_depth: 50,
        allowed_origins: Vec::new(),
        ui_from_source: false,
        read_only: false,
        control_token: None,
        embed_control_token: false,
        default_query: None,
        show_help: false,
    };

    assert_eq!(cors_headers(&config, None, None).unwrap(), "");
    assert!(
        cors_headers(
            &config,
            Some("https://viewer.example.com"),
            Some("127.0.0.1:8787")
        )
        .is_err()
    );

    let same_origin = cors_headers(
        &config,
        Some("http://127.0.0.1:8787"),
        Some("127.0.0.1:8787"),
    )
    .unwrap();
    assert!(same_origin.contains("Access-Control-Allow-Origin: http://127.0.0.1:8787"));

    config
        .allowed_origins
        .push("https://viewer.example.com".to_owned());
    let headers = cors_headers(&config, Some("https://viewer.example.com"), None).unwrap();
    assert!(headers.contains("Access-Control-Allow-Origin: https://viewer.example.com"));
    assert!(headers.contains("Access-Control-Allow-Credentials: true"));
    assert!(
        cors_headers(
            &config,
            Some("https://evil.example.com"),
            Some("127.0.0.1:8787")
        )
        .is_err()
    );
}

#[test]
fn ignores_stale_strategy_status_for_same_session() {
    let shared = SharedState::new(test_config());
    shared.apply_strategy(strategy_status("session-1", 10, "Normal"));
    shared.apply_strategy(strategy_status("session-1", 9, "Stopped"));

    let snapshot = shared.snapshot();
    assert_eq!(snapshot.strategies.len(), 1);
    assert_eq!(snapshot.strategies[0].session_id, "session-1");
    assert_eq!(snapshot.strategies[0].sequence, 10);
    assert_eq!(snapshot.strategies[0].mode, "Normal");
}

#[test]
fn accepts_lower_strategy_sequence_for_new_session() {
    let shared = SharedState::new(test_config());
    shared.apply_strategy(strategy_status("session-1", 10, "Normal"));
    shared.apply_strategy(strategy_status("session-2", 1, "Stopped"));

    let snapshot = shared.snapshot();
    assert_eq!(snapshot.strategies.len(), 1);
    assert_eq!(snapshot.strategies[0].session_id, "session-2");
    assert_eq!(snapshot.strategies[0].sequence, 1);
    assert_eq!(snapshot.strategies[0].mode, "Stopped");
}

/// A control request the server refuses for the viewer's identity reports
/// the server's reason to the operator, not a timeout.
#[test]
fn a_denied_control_request_reports_the_servers_reason() {
    use std::io::{BufRead, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = test_config();
    config.nats_addr = listener.local_addr().unwrap().to_string();
    let shared = SharedState::new(config.clone());
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        let mut line = String::new();
        while !line.starts_with("PUB ") {
            line.clear();
            reader.read_line(&mut line).unwrap();
        }
        socket
            .write_all(b"-ERR 'Permissions Violation for Publish to \"strategy.s.control\"'\r\n")
            .unwrap();
        // Hold the connection until the viewer closes it.
        let mut rest = String::new();
        while reader.read_line(&mut rest).is_ok_and(|read| read > 0) {}
    });
    let body = json!({"strategy_id": "s", "command": {"set_mode": "Stopped"}}).to_string();
    let started = std::time::Instant::now();
    let error = crate::control::send_strategy_control(&config, &shared, body.as_bytes())
        .expect_err("a denied request is an error");
    let message = format!("{error:#}");
    assert!(message.contains("refused"), "{message}");
    assert!(message.contains("strategy.s.control"), "{message}");
    assert!(!message.contains("timed out"), "{message}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "answered at once"
    );
    server.join().unwrap();
}

/// Control requests published to NATS keep `strategy_id` in the payload so
/// strategies sharing a normalized control subject can verify the target.
#[test]
fn strategy_control_request_preserves_strategy_id_in_nats_payload() {
    use std::io::{BufRead, BufReader, Read};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = test_config();
    config.nats_addr = listener.local_addr().unwrap().to_string();
    let shared = SharedState::new(config.clone());
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        let mut line = String::new();
        while !line.starts_with("PUB ") {
            line.clear();
            reader.read_line(&mut line).unwrap();
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        assert_eq!(parts[1], "strategy.strategy_btc_mm.control");
        let reply_subject = parts[2].to_owned();
        let payload_len: usize = parts[3].parse().unwrap();
        let mut payload = vec![0u8; payload_len];
        reader.read_exact(&mut payload).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(parsed["strategy_id"], "Strategy:btc-mm");
        assert_eq!(parsed["command"], "set_mode");
        assert_eq!(parsed["mode"], "Stopped");

        let response = br#"{"accepted":true,"message":"mode updated"}"#;
        write!(socket, "MSG {reply_subject} 1 {}\r\n", response.len()).unwrap();
        socket.write_all(response).unwrap();
        socket.write_all(b"\r\n").unwrap();
        socket.flush().unwrap();
        // Hold the connection until the viewer closes it so unread trailing
        // bytes from PUB do not trigger a TCP RST before the reply is read.
        let mut rest = String::new();
        while reader.read_line(&mut rest).is_ok_and(|read| read > 0) {}
    });
    let body = json!({
        "strategy_id": "Strategy:btc-mm",
        "command": "set_mode",
        "mode": "Stopped",
    })
    .to_string();
    let response = crate::control::send_strategy_control(&config, &shared, body.as_bytes())
        .expect("control request succeeds");
    let response_json: serde_json::Value = serde_json::from_slice(&response).unwrap();
    assert_eq!(response_json["accepted"], true);
    server.join().unwrap();
}

#[test]
fn applies_strategy_status_from_control_response() {
    let shared = SharedState::new(test_config());
    shared.apply_strategy(strategy_status("session-1", 10, "Normal"));
    let response = serde_json::to_vec(&json!({
        "accepted": true,
        "message": "mode updated",
        "status": strategy_status("session-1", 11, "Stopped"),
    }))
    .unwrap();

    apply_control_response_status(&shared, &response);

    let snapshot = shared.snapshot();
    assert_eq!(snapshot.strategies.len(), 1);
    assert_eq!(snapshot.strategies[0].session_id, "session-1");
    assert_eq!(snapshot.strategies[0].sequence, 11);
    assert_eq!(snapshot.strategies[0].mode, "Stopped");
}

#[test]
fn reads_percent_encoded_query_params() {
    let query = "strategy_id=Strategy%3Akuru_mon+a&x=1&bad=%zz%4";
    assert_eq!(
        query_param(query, "strategy_id").as_deref(),
        Some("Strategy:kuru_mon a")
    );
    assert_eq!(query_param(query, "bad").as_deref(), Some("%zz%4"));
    assert_eq!(query_param(query, "missing"), None);
}

#[test]
fn the_page_from_source_matches_the_embedded_page() {
    assert_eq!(index_html_from_source().unwrap(), *INDEX_HTML);
}

#[test]
fn a_read_only_viewer_refuses_strategy_control() {
    let config = ViewerConfig {
        read_only: true,
        ..test_config()
    };
    let body = r#"{"strategy_id":"Strategy:test","command":"set_mode","mode":"Stopped"}"#;
    let response = http_exchange(
        config,
        &format!(
            "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );

    assert!(response.starts_with("HTTP/1.1 403 Forbidden\r\n"));
    assert!(response.contains(r#""accepted":false"#));
}

#[test]
fn parses_read_only_env_var() {
    for raw in ["1", "true", "TRUE", "yes"] {
        let config = ViewerConfig::from_lookup_and_args(
            |name| (name == "LIVE_VIEWER_READ_ONLY").then(|| raw.to_owned()),
            Vec::<String>::new(),
        )
        .unwrap();
        assert!(config.read_only, "{raw}");
        assert!(config.control_token.is_none(), "{raw}");
    }
    for raw in ["", "0", "false", "no"] {
        let config = ViewerConfig::from_lookup_and_args(
            |name| (name == "LIVE_VIEWER_READ_ONLY").then(|| raw.to_owned()),
            Vec::<String>::new(),
        )
        .unwrap();
        assert!(!config.read_only, "{raw}");
        assert!(config.control_token.is_some(), "{raw}");
        assert!(config.embed_control_token, "{raw}");
    }
    let cli_override = ViewerConfig::from_lookup_and_args(
        |name| (name == "LIVE_VIEWER_READ_ONLY").then(|| "false".to_owned()),
        ["--read-only".to_owned()],
    )
    .unwrap();
    assert!(cli_override.read_only);
    assert!(
        ViewerConfig::from_lookup_and_args(
            |name| (name == "LIVE_VIEWER_READ_ONLY").then(|| "maybe".to_owned()),
            Vec::<String>::new(),
        )
        .is_err()
    );
}

#[test]
fn the_docker_sandbox_starts_the_viewer() {
    let compose = include_str!("../../../docker/docker-compose.yml");
    let viewer = compose.split_once("\n  live-viewer:\n").unwrap().1;
    let environment = viewer.split_once("    environment:\n").unwrap().1;
    let variables: Vec<(&str, &str)> = environment
        .lines()
        .map_while(|line| line.strip_prefix("      ")?.split_once(": "))
        .collect();
    assert!(variables.contains(&("LIVE_VIEWER_BIND", "0.0.0.0:8787")));
    ViewerConfig::from_lookup_and_args(
        |name| {
            let (_, value) = variables.iter().find(|(key, _)| *key == name)?;
            Some(value.trim_matches('"').to_owned())
        },
        Vec::<String>::new(),
    )
    .unwrap();
}

#[test]
fn refuses_non_loopback_bind_without_read_only_or_control_token() {
    for bind in ["0.0.0.0:8787", "[::]:8787", "10.0.0.5:8787"] {
        let error =
            ViewerConfig::from_lookup_and_args(|_| None, ["--bind".to_owned(), bind.to_owned()])
                .unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("refusing to bind"), "{bind}: {message}");

        let read_only = ViewerConfig::from_lookup_and_args(
            |name| (name == "LIVE_VIEWER_READ_ONLY").then(|| "true".to_owned()),
            ["--bind".to_owned(), bind.to_owned()],
        )
        .unwrap();
        assert!(read_only.read_only);

        let with_token = ViewerConfig::from_lookup_and_args(
            |name| (name == "LIVE_VIEWER_CONTROL_TOKEN").then(|| "s3cret-token".to_owned()),
            ["--bind".to_owned(), bind.to_owned()],
        )
        .unwrap();
        assert_eq!(with_token.control_token.as_deref(), Some("s3cret-token"));
        assert!(!with_token.embed_control_token);
        let debug = format!("{with_token:?}");
        assert!(!debug.contains("s3cret-token"), "{debug}");
    }

    for bind in ["127.0.0.1:8787", "[::1]:8787"] {
        let config =
            ViewerConfig::from_lookup_and_args(|_| None, ["--bind".to_owned(), bind.to_owned()])
                .unwrap();
        let token = config.control_token.as_deref().unwrap();
        assert_eq!(token.len(), 64);
        assert!(config.embed_control_token);

        let explicit = ViewerConfig::from_lookup_and_args(
            |_| None,
            [
                "--bind".to_owned(),
                bind.to_owned(),
                "--control-token".to_owned(),
                "cli-token".to_owned(),
            ],
        )
        .unwrap();
        assert_eq!(explicit.control_token.as_deref(), Some("cli-token"));
        assert!(!explicit.embed_control_token);
    }

    for invalid in ["", "   ", "bad\ntoken", "bad\rtoken"] {
        assert!(
            ViewerConfig::from_lookup_and_args(
                |_| None,
                ["--control-token".to_owned(), invalid.to_owned()],
            )
            .is_err(),
            "{invalid:?}"
        );
    }
}

#[test]
fn strategy_control_requires_matching_control_token_header() {
    let body = r#"{"strategy_id":"Strategy:test","command":"set_mode","mode":"Stopped"}"#;

    let missing = http_exchange(
        test_config(),
        &format!(
            "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(
        missing.starts_with("HTTP/1.1 403 Forbidden\r\n"),
        "{missing}"
    );
    assert!(missing.contains(r#""accepted":false"#));
    assert!(missing.contains("X-Control-Token"));

    let wrong = http_exchange(
        test_config(),
        &format!(
            "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Control-Token: wrong\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(wrong.starts_with("HTTP/1.1 403 Forbidden\r\n"), "{wrong}");
    assert!(wrong.contains(r#""accepted":false"#));

    let unconfigured = http_exchange(
        ViewerConfig {
            control_token: None,
            ..test_config()
        },
        &format!(
            "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Control-Token: test-control-token\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(
        unconfigured.starts_with("HTTP/1.1 403 Forbidden\r\n"),
        "{unconfigured}"
    );

    let read_only_with_valid_token = http_exchange(
        ViewerConfig {
            read_only: true,
            ..test_config()
        },
        &format!(
            "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Control-Token: test-control-token\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(
        read_only_with_valid_token.starts_with("HTTP/1.1 403 Forbidden\r\n"),
        "{read_only_with_valid_token}"
    );
    assert!(read_only_with_valid_token.contains("--read-only"));

    let preflight = http_exchange(
        test_config(),
        "OPTIONS /strategy-control HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: http://127.0.0.1\r\n\r\n",
    );
    assert!(
        preflight.starts_with("HTTP/1.1 204 No Content\r\n"),
        "{preflight}"
    );
    assert!(preflight.contains("X-Control-Token"), "{preflight}");
}

#[test]
fn strategy_control_accepts_matching_control_token_header() {
    use std::io::{BufRead, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = test_config();
    config.nats_addr = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        let mut line = String::new();
        while !line.starts_with("PUB ") {
            line.clear();
            reader.read_line(&mut line).unwrap();
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        let reply_subject = parts[2].to_owned();
        let payload_len: usize = parts[3].parse().unwrap();
        let mut payload = vec![0u8; payload_len];
        reader.read_exact(&mut payload).unwrap();
        let response = br#"{"accepted":true,"message":"mode updated"}"#;
        write!(socket, "MSG {reply_subject} 1 {}\r\n", response.len()).unwrap();
        socket.write_all(response).unwrap();
        socket.write_all(b"\r\n").unwrap();
        socket.flush().unwrap();
        let mut rest = String::new();
        while reader.read_line(&mut rest).is_ok_and(|read| read > 0) {}
    });

    let body = r#"{"strategy_id":"Strategy:test","command":"set_mode","mode":"Stopped"}"#;
    let response = http_exchange(
        config,
        &format!(
            "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Control-Token: test-control-token\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    assert!(response.contains(r#""accepted":true"#), "{response}");
    server.join().unwrap();
}

#[test]
fn index_html_embeds_only_auto_generated_loopback_control_token() {
    for host in ["127.0.0.1:8787", "localhost:8787", "[::1]:8787"] {
        let embedded = http_exchange(
            test_config(),
            &format!("GET / HTTP/1.1\r\nHost: {host}\r\n\r\n"),
        );
        assert!(
            embedded.contains(
                r#"<meta name="live-viewer-control-token" content="test-control-token">"#
            ),
            "{host}: auto-generated loopback token is embedded for same-origin UI"
        );
    }

    // DNS rebinding guard: non-loopback Host headers never receive the embedded token.
    for host in ["attacker.example:8787", "[::ffff:127.0.0.1]:8787"] {
        let rebind = http_exchange(
            test_config(),
            &format!("GET / HTTP/1.1\r\nHost: {host}\r\n\r\n"),
        );
        assert!(
            !rebind.contains(r#"<meta name="live-viewer-control-token""#),
            "{host}"
        );
        assert!(!rebind.contains("test-control-token"), "{host}");
    }

    // Reverse proxy with allowlisted origin still receives the embedded loopback token.
    let proxied = http_exchange(
        ViewerConfig {
            allowed_origins: vec!["https://viewer.example.com".to_owned()],
            ..test_config()
        },
        "GET / HTTP/1.1\r\nHost: viewer.example.com\r\n\r\n",
    );
    assert!(
        proxied.contains(r#"<meta name="live-viewer-control-token" content="test-control-token">"#)
    );

    let explicit = http_exchange(
        ViewerConfig {
            embed_control_token: false,
            ..test_config()
        },
        "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    );
    assert!(!explicit.contains(r#"<meta name="live-viewer-control-token""#));
    assert!(!explicit.contains("test-control-token"));

    let read_only = http_exchange(
        ViewerConfig {
            read_only: true,
            ..test_config()
        },
        "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
    );
    assert!(!read_only.contains(r#"<meta name="live-viewer-control-token""#));
    assert!(!read_only.contains("test-control-token"));
    assert!(read_only.contains(r#"class="read-only-tag">"#));
    assert!(!read_only.contains(r#"class="read-only-tag" hidden"#));
}

#[test]
fn keeps_strategy_log_lines_for_history_requests() {
    let shared = SharedState::new(test_config());
    let rx = shared.subscribe();
    shared.apply_strategy_log(strategy_log_batch(1));

    let event = rx.try_recv().unwrap();
    assert!(event.starts_with("event: strategy_log\n"));
    let history = shared.strategy_log("Strategy:test");
    assert_eq!(history.lines.len(), 1);
    assert_eq!(history.lines[0].price, Some(0.0341));
    assert_eq!(
        history.lines[0].transaction_hash.as_deref(),
        Some("0xsubmit")
    );
    assert!(shared.strategy_log("Strategy:other").lines.is_empty());
}

/// A status at `timestamp_ns` carrying `pnl` and a markout per horizon.
fn status_at(
    session_id: &str,
    timestamp_ns: u64,
    pnl: f64,
    markouts: &[(u64, f64)],
) -> ViewerStrategy {
    let mut status = strategy_status(session_id, timestamp_ns, "Normal");
    status.timestamp_ns = timestamp_ns;
    status.pnl = Some(pnl);
    status.markouts = markouts
        .iter()
        .map(|(horizon_seconds, markout_quote)| ViewerStrategyMarkout {
            horizon_seconds: *horizon_seconds,
            markout_quote: *markout_quote,
            fee_quote: None,
        })
        .collect();
    status
}

#[test]
fn samples_strategy_history_once_per_interval() {
    let shared = SharedState::new(test_config());
    let step = HISTORY_SAMPLE_INTERVAL_NS;
    let markouts = [(0, -0.5), (1, -0.25)];
    shared.apply_strategy(status_at("run-1", 10 * step, 1.0, &markouts));
    // Statuses arrive every 250ms; only the first in each interval is kept.
    shared.apply_strategy(status_at("run-1", 10 * step + step / 2, 2.0, &markouts));
    shared.apply_strategy(status_at("run-1", 11 * step, 3.0, &[(1, -0.75), (0, -1.0)]));

    let history = shared.strategy_history("Strategy:test");
    assert_eq!(history.session_id, "run-1");
    assert_eq!(history.sample_interval_ms, step / 1_000_000);
    assert_eq!(history.horizons_seconds, [0, 1]);
    let pnls: Vec<_> = history.points.iter().map(|point| point.pnl).collect();
    assert_eq!(pnls, [Some(1.0), Some(3.0)]);
    assert_eq!(
        history.points[1].markouts,
        [Some(-1.0), Some(-0.75)],
        "markouts line up with the horizons, whatever order the status sends"
    );
    assert!(shared.strategy_history("Strategy:other").points.is_empty());
}

/// The chart shows markouts net of fees, where a net rebate adds to the
/// markout, and before fees for a horizon the bot sent no fees for, as a bot
/// from before fees were counted does.
#[test]
fn strategy_history_charts_markouts_net_of_fees() {
    let shared = SharedState::new(test_config());
    let mut status = status_at(
        "run-1",
        HISTORY_SAMPLE_INTERVAL_NS,
        1.0,
        &[(0, 2.0), (1, -1.0), (2, 3.0)],
    );
    status.markouts[0].fee_quote = Some(0.5);
    status.markouts[1].fee_quote = Some(-0.25);
    shared.apply_strategy(status);

    let history = shared.strategy_history("Strategy:test");
    assert_eq!(
        history.points[0].markouts,
        [Some(1.5), Some(-0.75), Some(3.0)]
    );
}

/// The chart is of one run: a new session starts it over, and a status from
/// a bot without markouts still charts its PnL.
#[test]
fn a_new_session_starts_strategy_history_over() {
    let shared = SharedState::new(test_config());
    let step = HISTORY_SAMPLE_INTERVAL_NS;
    shared.apply_strategy(status_at("run-1", step, 1.0, &[(1, 0.5)]));
    shared.apply_strategy(status_at("run-1", 2 * step, 2.0, &[(1, 0.5)]));
    shared.apply_strategy(status_at("run-2", 3 * step, -1.0, &[]));

    let history = shared.strategy_history("Strategy:test");
    assert_eq!(history.session_id, "run-2");
    assert!(history.horizons_seconds.is_empty());
    assert_eq!(history.points.len(), 1);
    assert_eq!(history.points[0].pnl, Some(-1.0));
    assert!(history.points[0].markouts.is_empty());
}

/// A run longer than the capacity is kept whole at a coarser grain: one point
/// past it drops every other point, from the first, and doubles the interval.
#[test]
fn a_long_run_coarsens_strategy_history_rather_than_losing_its_start() {
    let shared = SharedState::new(test_config());
    let step = HISTORY_SAMPLE_INTERVAL_NS;
    let count = HISTORY_CAPACITY as u64 + 1;
    for index in 0..count {
        shared.apply_strategy(status_at("run-1", (index + 1) * step, index as f64, &[]));
    }
    let history = shared.strategy_history("Strategy:test");
    assert_eq!(history.points.len(), HISTORY_CAPACITY / 2 + 1);
    assert_eq!(history.sample_interval_ms, 2 * step / 1_000_000);
    assert_eq!(history.points[0].pnl, Some(0.0), "the run's start is kept");
    assert_eq!(
        history.points[1].pnl,
        Some(2.0),
        "every other point is kept"
    );
    assert_eq!(
        history.points.last().unwrap().pnl,
        Some((count - 1) as f64),
        "so is the newest"
    );

    // The next point comes one doubled interval after the newest.
    shared.apply_strategy(status_at("run-1", (count + 1) * step, -1.0, &[]));
    assert_eq!(
        shared.strategy_history("Strategy:test").points.len(),
        HISTORY_CAPACITY / 2 + 1,
        "too soon at the coarser interval"
    );
    shared.apply_strategy(status_at("run-1", (count + 2) * step, -2.0, &[]));
    let history = shared.strategy_history("Strategy:test");
    assert_eq!(history.points.len(), HISTORY_CAPACITY / 2 + 2);
    assert_eq!(history.points.last().unwrap().pnl, Some(-2.0));

    // A new run starts back at the finest interval.
    shared.apply_strategy(status_at("run-2", (count + 3) * step, 0.0, &[]));
    assert_eq!(
        shared.strategy_history("Strategy:test").sample_interval_ms,
        step / 1_000_000
    );
}

#[test]
fn serves_strategy_history() {
    let response = http_exchange(
        test_config(),
        "GET /strategy-history?strategy_id=Strategy%3Atest HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    let body = &response[response.find("\r\n\r\n").unwrap() + 4..];
    let history: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(history["strategy_id"], "Strategy:test");
    assert_eq!(history["capacity"], HISTORY_CAPACITY);
    assert_eq!(history["points"], json!([]));
}

#[test]
fn coalesces_snapshots_into_one_event_per_version() {
    let shared = SharedState::new(test_config());
    let seen = shared.version();
    assert!(shared.snapshot_event_since(seen).is_none());

    for index in 0..100 {
        shared.set_connection("connected", format!("message {index}"));
    }
    let (version, event) = shared.snapshot_event_since(seen).unwrap();
    assert!(event.starts_with("event: status\n"));
    assert!(event.contains("message 99"));
    assert!(!event.contains("message 98"));
    // A second client at the same version shares the serialized event.
    let (_, again) = shared.snapshot_event_since(seen).unwrap();
    assert!(Arc::ptr_eq(&event, &again));
    assert!(shared.snapshot_event_since(version).is_none());

    shared.apply_strategy(strategy_status("session-1", 1, "normal"));
    let (_, event) = shared.snapshot_event_since(version).unwrap();
    assert!(event.starts_with("event: strategies\n"));
}

#[test]
fn drops_a_log_client_that_stops_reading() {
    let shared = SharedState::new(test_config());
    let rx = shared.subscribe();
    for sequence in 1..=LOG_EVENT_BACKLOG as u64 + 10 {
        shared.apply_strategy_log(strategy_log_batch(sequence));
    }

    assert_eq!(rx.try_iter().count(), LOG_EVENT_BACKLOG);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
}

fn strategy_log_batch(sequence: u64) -> StrategyLogBatch {
    serde_json::from_value(json!({
        "schema_version": 1,
        "message_type": "strategy_log",
        "strategy_id": "Strategy:test",
        "session_id": "session-1",
        "sequence": sequence,
        "entries": [{
            "timestamp_ns": 1780000000000000000_u64,
            "kind": "ack",
            "internal_order_id": "c1",
            "instrument": "KURU1.MONUSDC",
            "side": "buy",
            "price": 0.0341,
            "quantity": 120.0,
            "message": null,
            "transaction_hash": "0xsubmit"
        }]
    }))
    .unwrap()
}

/// Sends one raw request through the viewer's HTTP handler and returns the
/// whole response.
fn http_exchange(config: ViewerConfig, request: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    client.write_all(request.as_bytes()).unwrap();
    let handler = std::thread::spawn(move || {
        handle_http_client(server, SharedState::new(config.clone()), config).unwrap();
    });
    let mut response = String::new();
    client.read_to_string(&mut response).unwrap();
    handler.join().unwrap();
    response
}

fn test_config() -> ViewerConfig {
    ViewerConfig {
        bind_addr: "127.0.0.1:8787".to_owned(),
        nats_addr: "127.0.0.1:4222".to_owned(),
        nats_label: "127.0.0.1:4222".to_owned(),
        subjects: vec!["md.*.*.*".to_owned()],
        strategy_subjects: vec!["strategy.*.status".to_owned()],
        book_depth: 50,
        allowed_origins: Vec::new(),
        ui_from_source: false,
        read_only: false,
        control_token: Some("test-control-token".to_owned()),
        embed_control_token: true,
        default_query: None,
        show_help: false,
    }
}

fn strategy_status(session_id: &str, sequence: u64, mode: &str) -> ViewerStrategy {
    serde_json::from_value(json!({
        "schema_version": 1,
        "message_type": "strategy_status",
        "strategy_id": "Strategy:test",
        "prod_strategy_id": 1,
        "session_id": session_id,
        "status_subject": "strategy.strategy_test.status",
        "control_subject": "strategy.strategy_test.control",
        "timestamp_ns": 1780000000000000000_u64 + sequence,
        "sequence": sequence,
        "mode": mode,
        "positions": [],
        "pnl": null,
        "high_water_mark": 0.0,
        "drawdown": null,
        "drawdown_reduce": 1000.0,
        "drawdown_shutdown": 2500.0,
        "pnl_mark_valid": true,
        "fair_value": null,
        "actors": [],
        "active_orders": []
    }))
    .unwrap()
}

#[test]
fn a_ladder_stays_requested_for_the_grace_after_its_last_stream_closes() {
    let shared = SharedState::new(test_config()).with_release_grace(Duration::from_millis(300));
    let first = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    // The page reopens its stream to add a ladder; over a tunnel the new
    // request lands after the old stream is gone.
    drop(first);
    assert!(shared.requested_instruments().contains("KURU1.MONUSDC"));
    let reopened =
        shared.open_ladders(["KURU1.MONUSDC".to_owned(), "BINANCE.BTCUSDTP".to_owned()].into());
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(shared.requested_instruments().len(), 2);
    drop(reopened);
    assert_eq!(shared.requested_instruments().len(), 2);
    std::thread::sleep(Duration::from_millis(400));
    assert!(shared.requested_instruments().is_empty());
}

#[test]
fn ladder_interests_are_shared_across_tabs_and_released_on_drop() {
    let shared = SharedState::new(test_config()).with_release_grace(Duration::ZERO);
    let first = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    let second =
        shared.open_ladders(["KURU1.MONUSDC".to_owned(), "COINBASE.BTCUSD".to_owned()].into());
    assert_eq!(shared.requested_instruments().len(), 2);
    drop(first);
    assert_eq!(shared.requested_instruments().len(), 2);
    drop(second);
    assert!(shared.requested_instruments().is_empty());
}

#[test]
fn streamed_snapshots_leave_out_the_instrument_list() {
    let shared = SharedState::new(test_config());
    shared.note_live_instruments(["KURU2.MONUSDC".to_owned()].into());
    shared.set_connection("connected", "test");
    let (_, event) = shared.snapshot_event_since(0).unwrap();
    assert!(!event.contains("available_instruments"));
}

/// The list is what discovery saw: a client is sent it when it changes, and
/// an instrument unseen for the TTL leaves it.
#[test]
fn live_instruments_are_listed_until_unseen_for_the_ttl() {
    use crate::state::LIVE_INSTRUMENT_TTL;
    use std::time::Instant;
    let shared = SharedState::new(test_config());
    assert!(shared.snapshot().available_instruments.is_empty());
    let rx = shared.subscribe();
    let start = Instant::now();
    let seen = |names: &[&str]| names.iter().map(|name| name.to_string()).collect();

    shared.note_live_instruments_at(seen(&["UPBIT.SOLKRW", "OKX.BTCUSDTP"]), start);
    assert_eq!(
        shared.snapshot().available_instruments,
        ["OKX.BTCUSDTP", "UPBIT.SOLKRW"]
    );
    let event = rx.try_recv().unwrap();
    assert!(event.starts_with("event: instruments\n"), "{event}");
    assert!(
        event.contains(r#"{"available_instruments":["OKX.BTCUSDTP","UPBIT.SOLKRW"]}"#),
        "{event}"
    );

    // Seeing the same instruments again changes nothing a client is sent.
    let later = start + Duration::from_secs(60);
    shared.note_live_instruments_at(seen(&["UPBIT.SOLKRW"]), later);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));

    // A quiet pass keeps both until the TTL from when each was last seen.
    shared.note_live_instruments_at(seen(&[]), start + LIVE_INSTRUMENT_TTL / 2);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    shared.note_live_instruments_at(seen(&[]), start + LIVE_INSTRUMENT_TTL);
    assert_eq!(shared.snapshot().available_instruments, ["UPBIT.SOLKRW"]);
    let event = rx.try_recv().unwrap();
    assert!(
        event.contains(r#"{"available_instruments":["UPBIT.SOLKRW"]}"#),
        "{event}"
    );
    shared.note_live_instruments_at(seen(&[]), later + LIVE_INSTRUMENT_TTL);
    assert!(shared.snapshot().available_instruments.is_empty());
}

/// Accept a discovery connection and read its handshake: the subjects it
/// subscribes to, in order.
fn accept_discovery(
    listener: &TcpListener,
) -> (
    std::net::TcpStream,
    std::io::BufReader<std::net::TcpStream>,
    Vec<String>,
) {
    use std::io::{BufRead, BufReader};
    let (mut socket, _) = listener.accept().unwrap();
    socket.write_all(b"INFO {}\r\n").unwrap();
    let mut reader = BufReader::new(socket.try_clone().unwrap());
    let mut subscribed = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        match line.trim() {
            "PING" => return (socket, reader, subscribed),
            line if line.starts_with("CONNECT ") => {}
            line => subscribed.push(line.to_owned()),
        }
    }
}

fn send_msg(socket: &mut std::net::TcpStream, subject: &str, payload: serde_json::Value) {
    let payload = payload.to_string();
    write!(socket, "MSG {subject} 1 {}\r\n{payload}\r\n", payload.len()).unwrap();
}

/// Discovery stays subscribed to the publishers' instrument lists, notes
/// each as it arrives, keeps the markets the configured subjects match, and
/// never subscribes to the stream itself.
#[test]
fn discovery_stays_subscribed_to_the_publishers_instrument_lists() {
    use monte_market_data::instrument_list::instrument_list_subjects;
    use std::io::BufRead;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = test_config();
    config.nats_addr = listener.local_addr().unwrap().to_string();
    config.subjects = vec!["md.*.*.default".into()];
    let shared = SharedState::new(config.clone());
    let worker = {
        let shared = shared.clone();
        std::thread::spawn(move || {
            let lists = instrument_list_subjects(&config.subjects);
            crate::nats::run_discovery_once(&config, &lists, &shared)
        })
    };
    let (mut socket, mut reader, subscribed) = accept_discovery(&listener);
    assert_eq!(subscribed, ["SUB md.*.instruments 1"]);
    let market = |subject: &str, exchange: &str, instrument: &str| json!({"subject": subject, "exchange": exchange, "instrument": instrument});
    let listed = || shared.snapshot().available_instruments;
    let wait_for = |expected: &[&str]| {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while listed() != expected {
            assert!(
                std::time::Instant::now() < deadline,
                "listed {:?}",
                listed()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    };

    send_msg(
        &mut socket,
        "md.kuru.instruments",
        json!({"packet_type": "Heartbeat", "instruments": [
            market("md.kuru.monusdc.default", "KURU", "MONUSDC"),
            market("md.kuru.ethusdc.proposed", "KURU", "ETHUSDC"),
        ]}),
    );
    // A proposed-only market is not on the configured subjects.
    wait_for(&["KURU1.MONUSDC"]);
    send_msg(
        &mut socket,
        "md.okx.instruments",
        json!({"packet_type": "Heartbeat"}),
    );
    send_msg(&mut socket, "md.okx.instruments", json!("not a list"));
    send_msg(
        &mut socket,
        "md.upbit.instruments",
        json!({"packet_type": "Heartbeat", "instruments": [
            market("md.upbit.solkrw.default", "UPBIT", "UPBIT.SOLKRW"),
        ]}),
    );
    wait_for(&["KURU1.MONUSDC", "UPBIT.SOLKRW"]);
    // Still subscribed: a list long after the first is noted too.
    std::thread::sleep(Duration::from_millis(300));
    send_msg(
        &mut socket,
        "md.okx.instruments",
        json!({"packet_type": "Heartbeat", "instruments": [
            market("md.okx.btcusdtp.default", "OKX", "BTCUSDTP"),
        ]}),
    );
    wait_for(&["KURU1.MONUSDC", "OKX.BTCUSDTP", "UPBIT.SOLKRW"]);

    // The server goes away; discovery reports it, having subscribed to
    // nothing but the lists.
    socket.shutdown(std::net::Shutdown::Both).unwrap();
    assert!(worker.join().unwrap().is_err());
    let rest: Vec<String> = reader.by_ref().lines().map_while(Result::ok).collect();
    assert!(
        rest.iter().all(|line| !line.starts_with("SUB ")),
        "{rest:?}"
    );
}

#[test]
fn subscription_status_names_ladders_the_subjects_exclude() {
    use crate::nats::subscription_message;
    let ladders = [
        ("COINBASE.BTCUSD".to_owned(), vec![]),
        (
            "KURU1.MONUSDC".to_owned(),
            vec!["md.kuru.monusdc.default".to_owned()],
        ),
    ]
    .into();
    assert_eq!(
        subscription_message(
            &ladders,
            &["COINBASE.BTCUSD".to_owned()].into(),
            &Default::default()
        ),
        "waiting for data on 1 ladders; not allowed by --subject: COINBASE.BTCUSD"
    );
    assert_eq!(
        subscription_message(
            &Default::default(),
            &Default::default(),
            &Default::default()
        ),
        "waiting for open ladders"
    );
    // A subject the server refused is named with its reason.
    let denied = [(
        "md.kuru.monusdc.default".to_owned(),
        "-ERR 'Permissions Violation for Subscription to \"md.kuru.monusdc.default\"'".to_owned(),
    )]
    .into();
    assert_eq!(
        subscription_message(&ladders, &Default::default(), &denied),
        "waiting for data on 2 ladders; denied by the NATS server: md.kuru.monusdc.default \
         (-ERR 'Permissions Violation for Subscription to \"md.kuru.monusdc.default\"')"
    );
}

#[test]
fn ladder_subjects_intersect_config_without_broad_subscriptions() {
    use crate::nats::ladder_subjects;
    // One channel only: a wildcard would also bring in an on-chain venue's
    // `proposed` channel and apply every update to the book twice.
    assert_eq!(
        ladder_subjects("KURU1.MONUSDC", &["md.*.*.*".into()]),
        vec!["md.kuru.monusdc.default"]
    );
    assert_eq!(
        ladder_subjects("KURU2.MONUSDC", &["md.kuru2.monusdc.proposed".into()]),
        vec!["md.kuru2.monusdc.proposed"],
        "a configuration naming only proposed gets proposed"
    );
    assert_eq!(
        ladder_subjects(
            "KURU2.MONUSDC",
            &["md.kuru2.*.proposed".into(), "md.kuru2.*.default".into()]
        ),
        vec!["md.kuru2.monusdc.default"]
    );
    assert!(ladder_subjects("COINBASE.BTCUSD", &["md.kuru.*.*".into()]).is_empty());
    assert_eq!(
        ladder_subjects("KURU1.MONUSDC", &["md.kuru.monusdc.default".into()]),
        vec!["md.kuru.monusdc.default"]
    );
    assert_eq!(
        ladder_subjects(
            "KURU1.MONUSDC",
            &["md.>".into(), "md.kuru.*.default".into()]
        ),
        vec!["md.kuru.monusdc.default"]
    );
    assert!(ladder_subjects("KURU1.MONUSDC", &["strategy.>".into()]).is_empty());
}

#[test]
fn idle_nats_connection_tracks_ladders_and_reseeds_reopened_books() {
    use std::io::{BufRead, BufReader};
    use std::time::{Duration, Instant};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = test_config();
    config.nats_addr = listener.local_addr().unwrap().to_string();
    let shared = SharedState::new(config.clone()).with_release_grace(Duration::ZERO);
    let worker_state = shared.clone();
    let worker = std::thread::spawn(move || crate::nats::run_nats_once(&config, &worker_state));
    let (mut socket, _) = listener.accept().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    socket.write_all(b"INFO {}\r\n").unwrap();
    let mut reader = BufReader::new(socket.try_clone().unwrap());
    let read_line = |reader: &mut BufReader<TcpStream>| {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        line.trim().to_owned()
    };
    assert!(read_line(&mut reader).starts_with("CONNECT "));
    // No SUB before a browser asks for a ladder.
    assert_eq!(read_line(&mut reader), "PING");
    let first = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    assert_eq!(read_line(&mut reader), "SUB md.kuru.monusdc.default 1");
    let second = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    drop(first);
    // PING/PONG makes any unintended UNSUB visible before PONG.
    socket.write_all(b"PING\r\n").unwrap();
    assert_eq!(read_line(&mut reader), "PONG");

    let publish = |socket: &mut TcpStream, snapshot: bool, sid: u64| {
        let updates = if snapshot {
            json!([{"type":"BookSnapshot", "bids":[{"price":1.0,"quantity":2.0}], "asks":[]}])
        } else {
            json!([{"type":"BookDelta", "side":"bid", "price":1.1,"qty_after":3.0}])
        };
        let payload = json!({"schema_version":1, "feed_id":"KURU1.MONUSDC.default", "exchange":"KURU", "instrument":"MONUSDC", "channel":"default", "updates":updates}).to_string();
        write!(
            socket,
            "MSG md.kuru.monusdc.default {sid} {}\r\n{payload}\r\n",
            payload.len()
        )
        .unwrap();
    };
    let wait_for_book = |valid: bool| {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let books = shared.snapshot().books;
            if let Some(book) = books.first() {
                assert_eq!(book.valid, valid);
                return;
            }
            assert!(Instant::now() < deadline, "book was not received");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    publish(&mut socket, true, 1);
    wait_for_book(true);
    drop(second);
    assert_eq!(read_line(&mut reader), "UNSUB 1");
    // Wait until the same subscription update has also removed the cached book.
    let deadline = Instant::now() + Duration::from_secs(3);
    while !shared.snapshot().books.is_empty() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let reopened = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    assert_eq!(read_line(&mut reader), "SUB md.kuru.monusdc.default 2");
    publish(&mut socket, true, 1); // queued data from the closed subscription
    publish(&mut socket, false, 2);
    wait_for_book(false);
    drop(reopened);
    assert_eq!(read_line(&mut reader), "UNSUB 2");
    socket.shutdown(std::net::Shutdown::Both).unwrap();
    assert!(worker.join().unwrap().is_err());
}

#[test]
fn events_drop_malformed_instruments_and_keep_the_rest() {
    // A wildcard, a name without a venue, and an empty part never subscribe,
    // but the valid ladders beside them still do. A symbol may hold a dot, as
    // a Hyperliquid builder-dex perp's does.
    assert_eq!(
        ladder_instruments(
            "KURU.*,BTC,,KURU..USDC,KURU1.MON.,kuru.monusdc,COINBASE.BTC-USD,\
             hyperliquid.xyz.antusdcp"
        ),
        [
            "COINBASE.BTC-USD".to_owned(),
            "HYPERLIQUID.XYZ.ANTUSDCP".to_owned(),
            "KURU1.MONUSDC".to_owned()
        ]
        .into()
    );
    assert_eq!(ladder_instruments(&vec!["A.B"; 300].join(",")).len(), 1);
}

#[test]
fn closing_event_connection_releases_its_ladders() {
    use std::time::{Duration, Instant};
    let config = test_config();
    let shared = SharedState::new(config.clone()).with_release_grace(Duration::ZERO);
    let worker_state = shared.clone();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        handle_http_client(stream, worker_state, config)
    });
    let mut socket = TcpStream::connect(address).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    socket
        .write_all(b"GET /events?instruments=KURU1.MONUSDC HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut received = [0; 4096];
    assert!(socket.read(&mut received).unwrap() > 0);
    assert!(shared.requested_instruments().contains("KURU1.MONUSDC"));
    socket.shutdown(std::net::Shutdown::Both).unwrap();
    drop(socket);
    // Released by noticing the close, well before the next keepalive write.
    let deadline = Instant::now() + Duration::from_secs(1);
    while !shared.requested_instruments().is_empty() {
        assert!(
            Instant::now() < deadline,
            "disconnected browser kept its ladders"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Whether a write raced the close and failed does not matter here.
    let _ = worker.join().unwrap();
}

/// Opens `/events` on a fresh handler and reads the response headers.
fn open_event_stream(
    accept_encoding: Option<&str>,
) -> (
    std::io::BufReader<TcpStream>,
    String,
    std::thread::JoinHandle<anyhow::Result<()>>,
) {
    use std::io::BufRead;
    let config = test_config();
    let shared = SharedState::new(config.clone());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        handle_http_client(stream, shared, config)
    });
    let mut socket = TcpStream::connect(address).unwrap();
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(3)))
        .unwrap();
    let encoding = accept_encoding
        .map(|value| format!("Accept-Encoding: {value}\r\n"))
        .unwrap_or_default();
    write!(
        socket,
        "GET /events?instruments=KURU1.MONUSDC HTTP/1.1\r\nHost: localhost\r\n{encoding}\r\n"
    )
    .unwrap();
    let mut reader = std::io::BufReader::new(socket);
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        if line == "\r\n" {
            break;
        }
        headers.push_str(&line);
    }
    (reader, headers, worker)
}

/// Reads up to the end of the first SSE event of a plain stream.
fn read_first_event(mut body: impl Read) -> String {
    let mut event = Vec::new();
    let mut byte = [0_u8; 1];
    while !event.ends_with(b"\n\n") {
        body.read_exact(&mut byte).unwrap();
        event.push(byte[0]);
    }
    String::from_utf8(event).unwrap()
}

/// Reads a compressed stream until the bytes so far decode to a whole first
/// event. The stream never ends, so this decodes what has arrived, as a
/// browser does: the initial snapshot must decode from the flushed bytes alone.
fn read_first_compressed_event(
    reader: &mut impl Read,
    decode: impl Fn(&[u8], &mut Vec<u8>),
) -> String {
    let mut compressed = Vec::new();
    loop {
        let mut chunk = [0_u8; 4096];
        let read = reader.read(&mut chunk).unwrap();
        assert!(read > 0, "stream closed before the first event");
        compressed.extend_from_slice(&chunk[..read]);
        let mut decoded = Vec::new();
        decode(&compressed, &mut decoded);
        if let Some(end) = decoded.windows(2).position(|window| window == b"\n\n") {
            return String::from_utf8(decoded[..end + 2].to_vec()).unwrap();
        }
    }
}

#[test]
fn event_stream_is_zstd_when_the_browser_accepts_it() {
    let (mut reader, headers, worker) = open_event_stream(Some("gzip, deflate, br, zstd"));
    assert!(headers.contains("Content-Encoding: zstd\r\n"), "{headers}");
    let event = read_first_compressed_event(&mut reader, |compressed, decoded| {
        // An unfinished frame errors after yielding what it decoded.
        let mut decoder = zstd::stream::read::Decoder::new(compressed).unwrap();
        let _ = decoder.read_to_end(decoded);
    });
    assert!(event.starts_with("event: snapshot\ndata: {"), "{event}");
    drop(reader);
    // Whether a write raced the close and failed does not matter here.
    let _ = worker.join().unwrap();
}

#[test]
fn event_stream_is_gzipped_when_the_browser_accepts_gzip_but_not_zstd() {
    let (mut reader, headers, worker) = open_event_stream(Some("gzip, deflate, br"));
    assert!(headers.contains("Content-Encoding: gzip\r\n"), "{headers}");
    let event = read_first_compressed_event(&mut reader, |compressed, decoded| {
        let _ = flate2::read::GzDecoder::new(compressed).read_to_end(decoded);
    });
    assert!(event.starts_with("event: snapshot\ndata: {"), "{event}");
    drop(reader);
    let _ = worker.join().unwrap();
}

#[test]
fn event_stream_is_plain_without_a_supported_accept_encoding() {
    for accept_encoding in [None, Some("br"), Some("gzip;q=0, zstd;q=0, br")] {
        let (reader, headers, worker) = open_event_stream(accept_encoding);
        assert!(!headers.contains("Content-Encoding"), "{headers}");
        let mut reader = reader;
        let event = read_first_event(&mut reader);
        assert!(event.starts_with("event: snapshot\ndata: {"), "{event}");
        drop(reader);
        let _ = worker.join().unwrap();
    }
}

#[test]
fn negotiates_the_event_stream_encoding() {
    use StreamEncoding::{Gzip, Identity, Zstd};
    assert_eq!(StreamEncoding::negotiate("gzip, deflate, br, zstd"), Zstd);
    assert_eq!(StreamEncoding::negotiate("ZSTD"), Zstd);
    assert_eq!(StreamEncoding::negotiate("deflate, GZIP;q=0.5, br"), Gzip);
    assert_eq!(StreamEncoding::negotiate("zstd;q=0, gzip"), Gzip);
    assert_eq!(StreamEncoding::negotiate("gzip;q=0"), Identity);
    assert_eq!(StreamEncoding::negotiate("br, x-gzip"), Identity);
}

#[test]
fn nats_idle_timeout_preserves_partial_protocol_lines() {
    use monte_market_data::live_consume::NatsClient;
    use std::io::{BufRead, BufReader};
    use std::time::Duration;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
        }
        socket.write_all(b"MSG md.kuru.").unwrap();
        rx.recv().unwrap();
        socket.write_all(b"monusdc.default 1 2\r\n{}\r\n").unwrap();
    });
    let mut client = NatsClient::connect(&address, "test", &[]).unwrap();
    assert!(
        client
            .next_message_timeout(Duration::from_millis(100))
            .unwrap()
            .is_none()
    );
    tx.send(()).unwrap();
    let message = client
        .next_message_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    assert_eq!(message.subject, "md.kuru.monusdc.default");
    assert_eq!(message.payload, b"{}");
    server.join().unwrap();
}

#[test]
fn nats_reports_pending_data_without_blocking() {
    use monte_market_data::live_consume::NatsClient;
    use std::io::{BufRead, BufReader};
    use std::time::{Duration, Instant};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
        }
        rx.recv().unwrap();
        socket
            .write_all(b"MSG md.kuru.monusdc.default 1 2\r\n{}\r\n")
            .unwrap();
        rx.recv().unwrap();
    });
    let mut client = NatsClient::connect(&address, "test", &[]).unwrap();

    let started = Instant::now();
    assert!(!client.has_pending_data().unwrap());
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "never blocks"
    );

    tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !client.has_pending_data().unwrap() {
        assert!(Instant::now() < deadline, "the message shows as pending");
    }
    let message = client
        .next_message_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    assert_eq!(message.payload, b"{}");
    assert!(!client.has_pending_data().unwrap());
    // The check leaves the socket blocking: a read still waits out its
    // idle timeout rather than returning at once.
    let started = Instant::now();
    assert!(
        client
            .next_message_timeout(Duration::from_millis(50))
            .unwrap()
            .is_none()
    );
    assert!(started.elapsed() >= Duration::from_millis(40));
    tx.send(()).unwrap();
    server.join().unwrap();
}

#[test]
fn nats_idle_timeout_waits_for_a_payload_split_across_reads() {
    use monte_market_data::live_consume::NatsClient;
    use std::io::{BufRead, BufReader};
    use std::time::Duration;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
        }
        socket
            .write_all(b"MSG md.kuru.monusdc.default 1 4\r\n{\"")
            .unwrap();
        // Longer than the idle timeout, as over a slow tunnel.
        std::thread::sleep(Duration::from_millis(300));
        socket.write_all(b"\"}\r\n").unwrap();
    });
    let mut client = NatsClient::connect(&address, "test", &[]).unwrap();
    let message = loop {
        if let Some(message) = client
            .next_message_timeout(Duration::from_millis(100))
            .unwrap()
        {
            break message;
        }
    };
    assert_eq!(message.subject, "md.kuru.monusdc.default");
    assert_eq!(message.payload, b"{\"\"}");
    server.join().unwrap();
}

#[test]
fn a_payload_that_never_lands_fails_at_the_payload_read_timeout() {
    use monte_market_data::live_consume::NatsClient;
    use std::io::{BufRead, BufReader};
    use std::time::Duration;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
        }
        // The MSG line arrives and the rest of the message never does, as on a
        // connection that dies mid-message.
        socket
            .write_all(b"MSG md.kuru.monusdc.default 1 4\r\n{\"")
            .unwrap();
        rx.recv().unwrap();
    });
    let mut client = NatsClient::connect(&address, "test", &[]).unwrap();
    client.set_payload_read_timeout(Duration::from_millis(100));
    let error = loop {
        match client.next_message_timeout(Duration::from_millis(10)) {
            Ok(Some(_)) => panic!("a payload that never lands must not parse"),
            Ok(None) => {}
            Err(error) => break format!("{error:#}"),
        }
    };
    assert!(error.contains("failed to read NATS payload"), "{error}");
    tx.send(()).unwrap();
    server.join().unwrap();
}

#[test]
fn recent_full_fills_reach_the_viewer_snapshot_separately_from_open_orders() {
    let shared = SharedState::new(test_config());
    let mut status = strategy_status("session-1", 10, "Normal");
    assert!(status.recently_filled_orders.is_empty());
    let order = json!({
        "internal_order_id": "order-1", "venue_order_id": null,
        "actor_id": "quoter", "instrument": "TEST.USD", "side": "buy",
        "order_type": "limit", "time_in_force": "gtc", "price": 10.0,
        "quantity": 4000.0, "remaining_quantity": 0.0, "filled_quantity": 4000.0,
        "fee_quote": 0.0, "status": "filled",
        "created_timestamp": 1, "updated_timestamp": status.timestamp_ns
    });
    status
        .recently_filled_orders
        .push(serde_json::from_value(order.clone()).unwrap());
    shared.apply_strategy(status);
    let snapshot = serde_json::to_value(shared.snapshot()).unwrap();
    assert_eq!(
        snapshot["strategies"][0]["recently_filled_orders"][0],
        order
    );
    assert_eq!(snapshot["strategies"][0]["active_orders"], json!([]));
    shared.apply_strategy(strategy_status("session-2", 1, "Normal"));
    assert!(
        shared.snapshot().strategies[0]
            .recently_filled_orders
            .is_empty()
    );
}

fn trade_envelope(trades: serde_json::Value) -> serde_json::Value {
    let mut updates = vec![json!({
        "type": "BookSnapshot",
        "bids": [{"price": 1.25, "quantity": 3.0}],
        "asks": [{"price": 1.26, "quantity": 4.0}]
    })];
    updates.extend(trades.as_array().unwrap().iter().cloned());
    json!({
        "schema_version": 1,
        "feed_id": "COINBASE.MONUSD.default",
        "exchange": "COINBASE",
        "instrument": "MONUSD",
        "channel": "default",
        "event_ts_ns": 1780000000000000000_u64,
        "updates": updates
    })
}

#[test]
fn trades_reach_the_snapshot_by_their_aggressor_side() {
    let registry = SignalRegistry::with_builtins();
    let signal_graph = SignalGraph::from_configs(&[], &registry).unwrap();
    let mut engine = MarketDataEngine::new(signal_graph, Vec::<InstrumentId>::new());
    let shared = SharedState::new(test_config());
    let payload = trade_envelope(json!([
        {"type": "Trade", "side": "sell", "price": 1.25, "quantity": 1.0, "trade_id": "1"},
        {"type": "Trade", "side": "sell", "price": 1.25, "quantity": 0.5, "trade_id": "2"},
        {"type": "Trade", "side": "buy", "price": 1.26, "quantity": 2.0, "trade_id": "3"}
    ]));
    let envelope = parse_market_data_envelope(payload.to_string().as_bytes())
        .unwrap()
        .unwrap();
    shared.apply_books(apply_envelope(envelope, &mut engine, 10).unwrap().unwrap());

    let snapshot = serde_json::to_value(shared.snapshot()).unwrap();
    let trades = snapshot["books"][0]["trades"].as_array().unwrap();
    let levels: Vec<_> = trades
        .iter()
        .map(|level| {
            (
                level["side"].as_str().unwrap(),
                level["price"].as_f64().unwrap(),
                level["quantity"].as_f64().unwrap(),
                level["count"].as_u64().unwrap(),
            )
        })
        .collect();
    // Totals keep the aggressor's side: a sell hit the bid at 1.25 and a buy
    // lifted the offer at 1.26.
    assert_eq!(levels, [("buy", 1.26, 2.0, 1), ("sell", 1.25, 1.5, 2)]);
    assert!(trades[0]["last_trade_unix_ms"].as_u64().unwrap() > 0);

    shared.clear_books_except(&Default::default());
    assert!(shared.snapshot().books.is_empty());
}

#[test]
fn a_trade_level_adds_up_until_it_goes_a_fade_without_trading() {
    let trade = |price: f64, quantity: f64| LadderTrade {
        instrument: "COINBASE.MONUSD".to_owned(),
        side: Side::Buy,
        price,
        quantity,
    };
    let fade = TRADE_FADE.as_millis();
    let mut trades = RecentTrades::default();
    let quantities = |trades: &RecentTrades, now: u128| -> Vec<(f64, f64, u64)> {
        trades
            .levels("COINBASE.MONUSD", now)
            .iter()
            .map(|level| (level.price, level.quantity, level.count))
            .collect()
    };

    trades.record(&[trade(1.0, 2.0)], 1_000);
    trades.record(&[trade(2.0, 5.0)], 1_500);
    // Each trade restarts its level's fade, so the total keeps growing.
    trades.record(&[trade(1.0, 3.0)], 1_000 + fade - 1);
    assert_eq!(
        quantities(&trades, 1_000 + fade - 1),
        [(1.0, 5.0, 2), (2.0, 5.0, 1)]
    );
    // The level at 2.0 has gone a whole fade without a trade.
    assert_eq!(quantities(&trades, 1_500 + fade), [(1.0, 5.0, 2)]);
    // Once faded, a level starts again from zero, even before anything
    // prunes it.
    trades.record(&[trade(1.0, 1.0)], 1_000 + 2 * fade);
    assert_eq!(quantities(&trades, 1_000 + 2 * fade), [(1.0, 1.0, 1)]);
    assert!(
        trades
            .levels("COINBASE.MONUSD", 1_000 + 3 * fade)
            .is_empty()
    );
    assert!(trades.levels("OTHER.MONUSD", 1_000 + 2 * fade).is_empty());
}

#[test]
fn trades_inside_the_spread_total_the_side_that_traded_there_last() {
    let trade = |side: Side, price: f64, quantity: f64| LadderTrade {
        instrument: "COINBASE.MONUSD".to_owned(),
        side,
        price,
        quantity,
    };
    let fade = TRADE_FADE.as_millis();
    let mut trades = RecentTrades::default();
    let inside = |trades: &mut RecentTrades, now: u128| {
        trades
            .inside_spread("COINBASE.MONUSD", 1.0, 2.0, now)
            .map(|total| {
                (
                    total.side,
                    total.quantity,
                    total.count,
                    total.last_trade_unix_ms,
                )
            })
    };

    assert_eq!(inside(&mut trades, 1_000), None);
    // The touch and beyond are not inside the spread.
    trades.record(
        &[trade(Side::Buy, 2.0, 9.0), trade(Side::Sell, 1.0, 9.0)],
        1_000,
    );
    assert_eq!(inside(&mut trades, 1_000), None);
    trades.record(&[trade(Side::Buy, 1.5, 2.0)], 1_100);
    trades.record(&[trade(Side::Buy, 1.6, 3.0)], 1_200);
    assert_eq!(inside(&mut trades, 1_200), Some(("buy", 5.0, 2, 1_200)));
    // A sell there ends the buys' total at once.
    trades.record(&[trade(Side::Sell, 1.4, 1.0)], 1_300);
    assert_eq!(inside(&mut trades, 1_300), Some(("sell", 1.0, 1, 1_300)));
    // A buy after it counts alone, though its level's own total still holds
    // the buy before the sell.
    trades.record(&[trade(Side::Buy, 1.5, 4.0)], 1_400);
    assert_eq!(inside(&mut trades, 1_400), Some(("buy", 4.0, 1, 1_400)));
    let level = trades
        .levels("COINBASE.MONUSD", 1_400)
        .into_iter()
        .find(|level| level.price == 1.5)
        .unwrap();
    assert_eq!((level.quantity, level.count), (6.0, 2));
    // Trades in one packet keep their order.
    trades.record(
        &[trade(Side::Buy, 1.6, 1.0), trade(Side::Sell, 1.4, 2.0)],
        1_500,
    );
    assert_eq!(inside(&mut trades, 1_500), Some(("sell", 2.0, 1, 1_500)));
    assert_eq!(
        inside(&mut trades, 1_400 + fade),
        Some(("sell", 2.0, 1, 1_500))
    );
    assert_eq!(inside(&mut trades, 1_500 + fade), None);

    // A total a sell ended stays ended after the sell fades, even while its
    // level's own total goes on.
    trades.record(&[trade(Side::Buy, 1.5, 2.0)], 10_000);
    trades.record(&[trade(Side::Sell, 1.4, 1.0)], 10_100);
    assert_eq!(inside(&mut trades, 10_100), Some(("sell", 1.0, 1, 10_100)));
    trades.record(&[trade(Side::Buy, 1.5, 3.0)], 12_000);
    assert_eq!(
        inside(&mut trades, 10_100 + fade),
        Some(("buy", 3.0, 1, 12_000))
    );
    // Prices outside the spread given are left out.
    assert_eq!(
        trades.inside_spread("COINBASE.MONUSD", 1.5, 2.0, 12_000),
        None
    );
}

#[test]
fn the_snapshot_totals_trades_inside_the_spread() {
    let registry = SignalRegistry::with_builtins();
    let signal_graph = SignalGraph::from_configs(&[], &registry).unwrap();
    let mut engine = MarketDataEngine::new(signal_graph, Vec::<InstrumentId>::new());
    let shared = SharedState::new(test_config());
    let payload = trade_envelope(json!([
        {"type": "Trade", "side": "buy", "price": 1.255, "quantity": 1.0, "trade_id": "1"},
        {"type": "Trade", "side": "buy", "price": 1.256, "quantity": 0.5, "trade_id": "2"},
        {"type": "Trade", "side": "buy", "price": 1.26, "quantity": 2.0, "trade_id": "3"}
    ]));
    let envelope = parse_market_data_envelope(payload.to_string().as_bytes())
        .unwrap()
        .unwrap();
    shared.apply_books(apply_envelope(envelope, &mut engine, 10).unwrap().unwrap());

    let snapshot = serde_json::to_value(shared.snapshot()).unwrap();
    let total = &snapshot["books"][0]["spread_trades"];
    assert_eq!(total["side"], "buy");
    assert_eq!(total["quantity"], 1.5);
    assert_eq!(total["count"], 2);
    // Each level still reaches the page too.
    assert_eq!(snapshot["books"][0]["trades"].as_array().unwrap().len(), 3);
}

#[test]
fn a_trade_on_the_other_side_replaces_a_prices_total_at_once() {
    let trade = |side: Side, price: f64, quantity: f64| LadderTrade {
        instrument: "COINBASE.MONUSD".to_owned(),
        side,
        price,
        quantity,
    };
    let mut trades = RecentTrades::default();
    let levels = |trades: &RecentTrades, now: u128| -> Vec<(&'static str, f64, f64, u64)> {
        trades
            .levels("COINBASE.MONUSD", now)
            .iter()
            .map(|level| (level.side, level.price, level.quantity, level.count))
            .collect()
    };

    trades.record(
        &[trade(Side::Buy, 1.0, 2.0), trade(Side::Buy, 1.0, 3.0)],
        1_000,
    );
    trades.record(&[trade(Side::Buy, 2.0, 1.0)], 1_000);
    assert_eq!(
        levels(&trades, 1_000),
        [("buy", 1.0, 5.0, 2), ("buy", 2.0, 1.0, 1)]
    );
    // The first sell at 1.0 ends the buys there; 2.0 keeps its buy.
    trades.record(&[trade(Side::Sell, 1.0, 0.5)], 1_100);
    assert_eq!(
        levels(&trades, 1_100),
        [("buy", 2.0, 1.0, 1), ("sell", 1.0, 0.5, 1)]
    );
    // And a buy there starts again from zero.
    trades.record(
        &[trade(Side::Sell, 1.0, 0.5), trade(Side::Buy, 1.0, 4.0)],
        1_200,
    );
    assert_eq!(
        levels(&trades, 1_200),
        [("buy", 1.0, 4.0, 1), ("buy", 2.0, 1.0, 1)]
    );
}

#[test]
fn parses_default_query_flag_and_rejects_header_injection() {
    let config = ViewerConfig::from_env_and_args([
        "--default-query".to_owned(),
        "?view=both&markets=KURU2.MONUSDC".to_owned(),
    ])
    .unwrap();
    assert_eq!(
        config.default_query.as_deref(),
        Some("view=both&markets=KURU2.MONUSDC")
    );

    let blank =
        ViewerConfig::from_env_and_args(["--default-query".to_owned(), " ? ".to_owned()]).unwrap();
    assert_eq!(blank.default_query, None);

    let err = ViewerConfig::from_env_and_args([
        "--default-query".to_owned(),
        "markets=A\r\nX-Injected: 1".to_owned(),
    ])
    .unwrap_err();
    assert!(err.to_string().contains("CR or LF"), "{err:#}");
}

#[test]
fn bare_root_redirects_to_default_query_when_configured() {
    let mut config = test_config();
    config.default_query = Some("strategies=collapsed&view=both&markets=KURU2.MONUSDC".to_owned());

    let bare = http_exchange(
        config.clone(),
        "GET / HTTP/1.1\r\nHost: 127.0.0.1:8787\r\n\r\n",
    );
    assert!(bare.starts_with("HTTP/1.1 302 Found\r\n"), "{bare}");
    assert!(
        bare.contains("Location: /?strategies=collapsed&view=both&markets=KURU2.MONUSDC\r\n"),
        "{bare}"
    );

    // Requests that already carry query parameters serve the page directly.
    let with_query = http_exchange(
        config,
        "GET /?levels=8 HTTP/1.1\r\nHost: 127.0.0.1:8787\r\n\r\n",
    );
    assert!(
        with_query.starts_with("HTTP/1.1 200 OK\r\n"),
        "{with_query}"
    );
    assert!(with_query.contains("LiveViewer"), "{with_query}");
}

#[test]
fn parse_host_header_handles_loopback_ipv6_and_malformed_values() {
    assert_eq!(
        parse_host_header("127.0.0.1:8787"),
        Some(("127.0.0.1".to_owned(), Some(8787)))
    );
    assert_eq!(
        parse_host_header("LOCALHOST"),
        Some(("localhost".to_owned(), None))
    );
    assert_eq!(
        parse_host_header("[::1]:8787"),
        Some(("::1".to_owned(), Some(8787)))
    );
    assert_eq!(parse_host_header("[::1]"), Some(("::1".to_owned(), None)));
    assert_eq!(
        parse_host_header("[0:0:0:0:0:0:0:1]:8787"),
        Some(("::1".to_owned(), Some(8787)))
    );
    assert_eq!(
        parse_host_header("[2001:0db8::1]:8787"),
        Some(("2001:db8::1".to_owned(), Some(8787)))
    );

    for malformed in [
        "",
        "   ",
        ":8787",
        "127.0.0.1:",
        "127.0.0.1:0",
        "127.0.0.1:70000",
        "127.0.0.1:notaport",
        "127.0.0.1:+80",
        "127.0.0.1:80:80",
        "::1",
        "[]",
        "[127.0.0.1]:8787",
        "[localhost]",
        "[::1]extra",
        "[::1]:",
        "127.0.0.1/path",
        "127.0.0.1?query",
        "127.0.0.1#frag",
        "127.0.0.1@attacker.example:8787",
        "127.0.0.1\\evil",
        "127.0.0.1 8787",
    ] {
        assert_eq!(parse_host_header(malformed), None, "{malformed}");
    }
}

#[test]
fn allowed_hosts_includes_loopback_explicit_bind_and_allowed_origin_hosts() {
    let mut config = test_config();
    let default_hosts = allowed_hosts(&config);
    assert!(default_hosts.contains("127.0.0.1"));
    assert!(default_hosts.contains("localhost"));
    assert!(default_hosts.contains("::1"));
    assert_eq!(default_hosts.len(), 3);

    for wildcard in ["0.0.0.0:8787", "[::]:8787", ""] {
        config.bind_addr = wildcard.to_owned();
        let hosts = allowed_hosts(&config);
        assert_eq!(hosts, default_hosts, "{wildcard}");
    }

    config.bind_addr = "10.0.0.5:8787".to_owned();
    assert!(allowed_hosts(&config).contains("10.0.0.5"));

    config.bind_addr = "[fe80::1]:8787".to_owned();
    assert!(allowed_hosts(&config).contains("fe80::1"));

    config.bind_addr = "mybox.lan:8787".to_owned();
    assert!(allowed_hosts(&config).contains("mybox.lan"));

    config.bind_addr = "127.0.0.1:8787".to_owned();
    config
        .allowed_origins
        .push("https://viewer.example.com".to_owned());
    config
        .allowed_origins
        .push("https://api.example.com:8443".to_owned());
    let hosts = allowed_hosts(&config);
    assert!(hosts.contains("viewer.example.com"));
    assert!(hosts.contains("api.example.com"));
}

#[test]
fn http_host_allowlist_rejects_dns_rebinding_missing_duplicate_and_malformed_hosts() {
    let config = test_config();

    for valid_host in [
        "127.0.0.1:8787",
        "localhost:8787",
        "LOCALHOST:8787",
        "[::1]:8787",
        "[0:0:0:0:0:0:0:1]:8787",
        "localhost:9999",
        "127.0.0.1",
    ] {
        let response = http_exchange(
            config.clone(),
            &format!("GET /state.json HTTP/1.1\r\nHost: {valid_host}\r\n\r\n"),
        );
        assert!(
            response.starts_with("HTTP/1.1 200 OK\r\n"),
            "{valid_host}: {response}"
        );
    }

    for path in ["/", "/state.json", "/healthz"] {
        let missing = http_exchange(config.clone(), &format!("GET {path} HTTP/1.1\r\n\r\n"));
        assert!(
            missing.starts_with("HTTP/1.1 421 Misdirected Request\r\n"),
            "missing Host on {path}: {missing}"
        );

        let duplicate = http_exchange(
            config.clone(),
            &format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nHost: localhost:8787\r\n\r\n"),
        );
        assert!(
            duplicate.starts_with("HTTP/1.1 421 Misdirected Request\r\n"),
            "duplicate Host on {path}: {duplicate}"
        );

        for bad_host in [
            "",
            "attacker.example:8787",
            "attacker.example",
            "127.0.0.1.attacker.example:8787",
            "localhost.attacker.example:8787",
            "127.0.0.1@attacker.example:8787",
            "[127.0.0.1]:8787",
            "127.0.0.1:notaport",
            "127.0.0.1:0",
            "127.0.0.1:70000",
        ] {
            let response = http_exchange(
                config.clone(),
                &format!("GET {path} HTTP/1.1\r\nHost: {bad_host}\r\n\r\n"),
            );
            assert!(
                response.starts_with("HTTP/1.1 421 Misdirected Request\r\n"),
                "{bad_host} on {path}: {response}"
            );
        }
    }

    // DNS rebinding with a matching Origin header is still blocked at the Host check.
    let rebind = http_exchange(
        config.clone(),
        "POST /strategy-control HTTP/1.1\r\nHost: attacker.example:8787\r\nOrigin: http://attacker.example:8787\r\nContent-Length: 2\r\n\r\n{}",
    );
    assert!(
        rebind.starts_with("HTTP/1.1 421 Misdirected Request\r\n"),
        "{rebind}"
    );

    // Explicit non-loopback bind_addr allows that host; wildcard bind_addr does not.
    let mut explicit_bind = config.clone();
    explicit_bind.bind_addr = "10.0.0.5:8787".to_owned();
    let explicit_ok = http_exchange(
        explicit_bind,
        "GET /state.json HTTP/1.1\r\nHost: 10.0.0.5:8787\r\nOrigin: http://10.0.0.5:8787\r\n\r\n",
    );
    assert!(
        explicit_ok.starts_with("HTTP/1.1 200 OK\r\n"),
        "{explicit_ok}"
    );

    let mut wildcard_bind = config;
    wildcard_bind.bind_addr = "0.0.0.0:8787".to_owned();
    let wildcard_rejected = http_exchange(
        wildcard_bind,
        "GET /state.json HTTP/1.1\r\nHost: 10.0.0.5:8787\r\n\r\n",
    );
    assert!(
        wildcard_rejected.starts_with("HTTP/1.1 421 Misdirected Request\r\n"),
        "{wildcard_rejected}"
    );
}

#[test]
fn http_strict_origin_check_rejects_malformed_cross_origin_and_duplicate_origins() {
    let config = test_config();

    for (host, origin) in [
        ("127.0.0.1:8787", "http://127.0.0.1:8787"),
        ("localhost:9999", "http://localhost:9999"),
        ("127.0.0.1", "http://127.0.0.1:80"),
        ("[::1]:8787", "http://[::1]:8787"),
    ] {
        let response = http_exchange(
            config.clone(),
            &format!("GET /state.json HTTP/1.1\r\nHost: {host}\r\nOrigin: {origin}\r\n\r\n"),
        );
        assert!(
            response.starts_with("HTTP/1.1 200 OK\r\n"),
            "{host} / {origin}: {response}"
        );
    }

    for bad_origin in [
        "",
        "null",
        "https://attacker.example",
        "http://attacker.example:8787",
        "http://localhost:8787",
        "http://127.0.0.1:8788",
        "http://127.0.0.1:8787/",
        "http://127.0.0.1:8787/extra",
        "http://127.0.0.1:8787?foo=1",
        "http://127.0.0.1:8787#frag",
        "http://user@127.0.0.1:8787",
        "http://[127.0.0.1]:8787",
        "javascript://127.0.0.1:8787",
        "ftp://127.0.0.1:8787",
        "http:// 127.0.0.1:8787",
    ] {
        let response = http_exchange(
            config.clone(),
            &format!(
                "GET /state.json HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: {bad_origin}\r\n\r\n"
            ),
        );
        assert!(
            response.starts_with("HTTP/1.1 403 Forbidden\r\n"),
            "{bad_origin}: {response}"
        );
    }

    // Cross-origin POST /strategy-control with a valid loopback Host is blocked with 403.
    let cross_origin_post = http_exchange(
        config.clone(),
        "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: https://attacker.example\r\nContent-Length: 2\r\n\r\n{}",
    );
    assert!(
        cross_origin_post.starts_with("HTTP/1.1 403 Forbidden\r\n"),
        "{cross_origin_post}"
    );
    assert!(
        cross_origin_post.ends_with("\r\n\r\nforbidden\n"),
        "{cross_origin_post}"
    );

    // OPTIONS preflight enforces both Host and Origin gates.
    let preflight_ok = http_exchange(
        config.clone(),
        "OPTIONS /strategy-control HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\n\r\n",
    );
    assert!(
        preflight_ok.starts_with("HTTP/1.1 204 No Content\r\n"),
        "{preflight_ok}"
    );
    assert!(
        preflight_ok.contains("Access-Control-Allow-Origin: http://127.0.0.1:8787\r\n"),
        "{preflight_ok}"
    );
    assert!(
        preflight_ok.contains("Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n"),
        "{preflight_ok}"
    );
    let preflight_bad_origin = http_exchange(
        config.clone(),
        "OPTIONS /strategy-control HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: https://attacker.example\r\n\r\n",
    );
    assert!(
        preflight_bad_origin.starts_with("HTTP/1.1 403 Forbidden\r\n"),
        "{preflight_bad_origin}"
    );
    let preflight_bad_host = http_exchange(
        config.clone(),
        "OPTIONS /strategy-control HTTP/1.1\r\nHost: attacker.example:8787\r\nOrigin: http://attacker.example:8787\r\n\r\n",
    );
    assert!(
        preflight_bad_host.starts_with("HTTP/1.1 421 Misdirected Request\r\n"),
        "{preflight_bad_host}"
    );

    // Default port mismatch: https defaults to 443, bare Host defaults to 80.
    let scheme_port_mismatch = http_exchange(
        config.clone(),
        "GET /state.json HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: https://127.0.0.1\r\n\r\n",
    );
    assert!(
        scheme_port_mismatch.starts_with("HTTP/1.1 403 Forbidden\r\n"),
        "{scheme_port_mismatch}"
    );

    // Duplicate Origin headers are rejected even when both would individually match.
    let duplicate_origin = http_exchange(
        config.clone(),
        "GET /state.json HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\n\r\n",
    );
    assert!(
        duplicate_origin.starts_with("HTTP/1.1 403 Forbidden\r\n"),
        "{duplicate_origin}"
    );

    // cors_headers also rejects a matching Origin paired with a non-allowlisted Host.
    assert!(
        cors_headers(
            &config,
            Some("http://attacker.example:8787"),
            Some("attacker.example:8787")
        )
        .is_err()
    );

    // Explicit allowed_origins normalizes case/default port and permits the proxy's forwarded
    // Host and Origin without allowing a scheme downgrade on that host.
    let mut proxy_config = test_config();
    proxy_config
        .allowed_origins
        .push("https://Viewer.Example.com:443".to_owned());
    let proxied = http_exchange(
        proxy_config.clone(),
        "GET /state.json HTTP/1.1\r\nHost: viewer.example.com\r\nOrigin: https://viewer.example.com\r\n\r\n",
    );
    assert!(proxied.starts_with("HTTP/1.1 200 OK\r\n"), "{proxied}");
    assert!(
        proxied.contains("Access-Control-Allow-Origin: https://viewer.example.com\r\n"),
        "{proxied}"
    );
    let downgraded = http_exchange(
        proxy_config,
        "GET /state.json HTTP/1.1\r\nHost: viewer.example.com\r\nOrigin: http://viewer.example.com\r\n\r\n",
    );
    assert!(
        downgraded.starts_with("HTTP/1.1 403 Forbidden\r\n"),
        "{downgraded}"
    );
}

#[test]
fn http_handler_allows_resolved_non_unspecified_bound_ip() {
    let exchange_with_bound_ip =
        |config: ViewerConfig, bound_ip: std::net::IpAddr, request: &str| -> String {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (server, _) = listener.accept().unwrap();
            client.write_all(request.as_bytes()).unwrap();
            let handler = std::thread::spawn(move || {
                handle_http_client_with_bound_ip(
                    server,
                    SharedState::new(config.clone()),
                    config,
                    Some(bound_ip),
                )
                .unwrap();
            });
            let mut response = String::new();
            client.read_to_string(&mut response).unwrap();
            handler.join().unwrap();
            response
        };

    // Hostname bind that resolves to 10.0.0.5 accepts requests targeting the printed IP.
    let mut hostname_bind = test_config();
    hostname_bind.bind_addr = "mybox.lan:8787".to_owned();
    let ok = exchange_with_bound_ip(
        hostname_bind,
        "10.0.0.5".parse().unwrap(),
        "GET /state.json HTTP/1.1\r\nHost: 10.0.0.5:8787\r\nOrigin: http://10.0.0.5:8787\r\n\r\n",
    );
    assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");

    // Unspecified bound IP (0.0.0.0) does not allow non-loopback hosts.
    let mut wildcard_bind = test_config();
    wildcard_bind.bind_addr = "0.0.0.0:8787".to_owned();
    let rejected = exchange_with_bound_ip(
        wildcard_bind,
        "0.0.0.0".parse().unwrap(),
        "GET /state.json HTTP/1.1\r\nHost: 0.0.0.0:8787\r\n\r\n",
    );
    assert!(
        rejected.starts_with("HTTP/1.1 421 Misdirected Request\r\n"),
        "{rejected}"
    );
}

#[test]
fn empty_snapshot_removes_the_cached_ladder_until_reseeded() {
    let graph = SignalGraph::from_configs(&[], &SignalRegistry::with_builtins()).unwrap();
    let mut engine = MarketDataEngine::new(graph, Vec::<InstrumentId>::new());
    let shared = SharedState::new(test_config());
    let seed = trade_envelope(json!([]));
    let mut reset = seed.clone();
    reset["updates"] = json!([{"type":"BookSnapshot","bids":[],"asks":[]}]);
    let mut empty = seed.clone();
    empty["updates"] = json!([]);
    for (payload, expected) in [(&seed, 1), (&empty, 1), (&reset, 0), (&seed, 1)] {
        let envelope = parse_market_data_envelope(payload.to_string().as_bytes())
            .unwrap()
            .unwrap();
        shared.apply_books(apply_envelope(envelope, &mut engine, 10).unwrap().unwrap());
        assert_eq!(shared.snapshot().books.len(), expected);
    }
}
