//! A fake chain for running an on-chain recorder end to end in a test: a
//! JSON-RPC endpoint answering contract views from a table, with no logs unless
//! a test adds some for `eth_queryLogs`, and one block per second from
//! `first_block` at `first_timestamp_s`.
use monte_venues::evm::abi::{Word, encode_call};
use monte_venues::evm::hex::hex_data;
use serde_json::{Value as JsonValue, json};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

/// Blocks per MIP-16 page, small enough that tests span several.
pub(crate) const MIP16_PAGE_BLOCKS: u64 = 40;

pub(crate) struct FakeChain {
    pub first_block: u64,
    pub first_timestamp_s: u64,
    pub head: u64,
    pub missing_view_error: Option<&'static str>,
    /// `(to, call data)`, both lowercase hex, to return data.
    pub views: HashMap<(String, String), String>,
    /// Logs `eth_queryLogs` serves, matched on block and a single address.
    pub logs: Vec<JsonValue>,
}

impl FakeChain {
    pub(crate) fn new(first_block: u64, first_timestamp_s: u64, head: u64) -> Self {
        Self {
            first_block,
            first_timestamp_s,
            head,
            views: HashMap::new(),
            logs: Vec::new(),
            missing_view_error: None,
        }
    }

    /// Answer `signature(args)` on `to` with `result`, hex.
    pub(crate) fn view(&mut self, to: &str, signature: &str, args: &[Word], result: String) {
        self.views.insert(
            (
                to.to_ascii_lowercase(),
                hex_data(encode_call(signature, args)),
            ),
            result,
        );
    }

    fn block(&self, number: u64) -> JsonValue {
        let timestamp = self.first_timestamp_s + number.saturating_sub(self.first_block);
        json!({
            "number": format!("0x{number:x}"),
            "hash": format!("0x{number:064x}"),
            "parentHash": format!("0x{:064x}", number.saturating_sub(1)),
            "timestamp": format!("0x{timestamp:x}"),
        })
    }

    /// One MIP-16 page of at most [`MIP16_PAGE_BLOCKS`] blocks.
    fn query(&self, kind: &str, query: &JsonValue) -> JsonValue {
        let number = |value: &JsonValue| {
            u64::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
        };
        let (from, to) = (number(&query["fromBlock"]), number(&query["toBlock"]));
        assert!(from <= to && to <= self.head, "invalid range {from}..={to}");
        let cursor = to.min(from + MIP16_PAGE_BLOCKS - 1);
        let objects: Vec<JsonValue> = match kind {
            "blocks" => (from..=cursor).map(|number| self.block(number)).collect(),
            _ => self
                .logs
                .iter()
                .filter(|log| {
                    (from..=cursor).contains(&number(&log["blockNumber"]))
                        && log["address"] == query["filter"]["address"]
                })
                .cloned()
                .collect(),
        };
        json!({
            "data": {kind: objects},
            "fromBlock": self.block(from),
            "toBlock": self.block(to),
            "cursorBlock": self.block(cursor),
        })
    }

    fn answer(&self, request: &JsonValue) -> JsonValue {
        let params = &request["params"];
        let result = match request["method"].as_str().unwrap_or_default() {
            "eth_blockNumber" => json!(format!("0x{:x}", self.head)),
            "eth_getBlockByNumber" => match params[0].as_str().unwrap_or_default() {
                "finalized" | "latest" => self.block(self.head),
                tag => self.block(u64::from_str_radix(tag.trim_start_matches("0x"), 16).unwrap()),
            },
            "eth_getLogs" => json!([]),
            "eth_queryLogs" => self.query("logs", &params[0]),
            "eth_queryBlocks" => self.query("blocks", &params[0]),
            // Monad mainnet.
            "eth_chainId" => json!("0x8f"),
            "eth_getCode" => json!("0x6000"),
            "eth_call" => {
                let to = params[0]["to"]
                    .as_str()
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let data = params[0]["data"]
                    .as_str()
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                match (self.views.get(&(to, data)), self.missing_view_error) {
                    (Some(value), _) => json!(value),
                    (None, Some(message)) => {
                        return json!({
                            "jsonrpc": "2.0", "id": request["id"],
                            "error": {"code": -32000, "message": message}
                        });
                    }
                    (None, None) => json!("0x"),
                }
            }
            method => panic!("the fake chain does not answer {method}"),
        };
        json!({"jsonrpc": "2.0", "id": request["id"], "result": result})
    }

    /// Serve this chain on a local port; returns its URL.
    pub(crate) fn serve(self) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let chain = Arc::new(self);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let chain = chain.clone();
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut stream = stream;
                    loop {
                        let mut length = 0usize;
                        let mut line = String::new();
                        loop {
                            line.clear();
                            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                                return;
                            }
                            let header = line.trim_end().to_ascii_lowercase();
                            if header.is_empty() {
                                break;
                            }
                            if let Some(value) = header.strip_prefix("content-length:") {
                                length = value.trim().parse().unwrap();
                            }
                        }
                        let mut body = vec![0; length];
                        if reader.read_exact(&mut body).is_err() {
                            return;
                        }
                        let request: JsonValue = serde_json::from_slice(&body).unwrap();
                        let response = match &request {
                            JsonValue::Array(requests) => {
                                JsonValue::Array(requests.iter().map(|r| chain.answer(r)).collect())
                            }
                            single => chain.answer(single),
                        }
                        .to_string();
                        let reply = format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                             content-length: {}\r\n\r\n{response}",
                            response.len()
                        );
                        if stream.write_all(reply.as_bytes()).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        url
    }
}

/// Hex return data of `words`.
pub(crate) fn words(values: &[u128]) -> String {
    format!(
        "0x{}",
        values
            .iter()
            .map(|value| format!("{value:064x}"))
            .collect::<String>()
    )
}

/// Hex return data of one address.
pub(crate) fn address(value: &str) -> String {
    format!(
        "0x{:0>64}",
        value.trim_start_matches("0x").to_ascii_lowercase()
    )
}

/// Hex return data of one ABI string.
pub(crate) fn string(text: &str) -> String {
    let mut padded = hex::encode(text);
    while !padded.len().is_multiple_of(64) || padded.is_empty() {
        padded.push('0');
    }
    format!("0x{:064x}{:064x}{padded}", 32, text.len())
}

/// A token's `symbol()` and `decimals()`.
pub(crate) fn token(chain: &mut FakeChain, token: &str, symbol: &str, decimals: u128) {
    chain.view(token, "symbol()", &[], string(symbol));
    chain.view(token, "decimals()", &[], words(&[decimals]));
}
