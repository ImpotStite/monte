//! Scripted JSON-RPC server for tests.

use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Answer each `(method, reply)` in order, one connection per call, and return
/// the params of every request received.
pub(crate) fn mock_rpc(script: Vec<(&'static str, Value)>) -> (String, JoinHandle<Vec<Value>>) {
    mock_rpc_with_status(
        script
            .into_iter()
            .map(|(method, reply)| (method, 200, reply))
            .collect(),
    )
}

/// Like [`mock_rpc`], but each reply is sent with its own HTTP status code.
pub(crate) fn mock_rpc_with_status(
    script: Vec<(&'static str, u16, Value)>,
) -> (String, JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = std::thread::spawn(move || {
        let mut params = Vec::new();
        for (method, status, reply) in script {
            let deadline = Instant::now() + Duration::from_secs(5);
            let (mut stream, _) = loop {
                match listener.accept() {
                    Ok(connection) => break connection,
                    Err(e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => panic!("mock RPC did not receive {method}: {e}"),
                }
            };
            // macOS can inherit nonblocking mode from the listener. Request
            // reads must wait for the client to send its HTTP headers and body.
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let header_end = loop {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
                if request.ends_with(b"\r\n\r\n") {
                    break request.len();
                }
            };
            let headers = String::from_utf8(request.clone()).unwrap();
            let length: usize = headers
                .lines()
                .find_map(|line| {
                    line.to_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse().unwrap())
                })
                .unwrap();
            request.resize(header_end + length, 0);
            stream.read_exact(&mut request[header_end..]).unwrap();
            let value: Value = serde_json::from_slice(&request[header_end..]).unwrap();
            assert_eq!(value["method"], method);
            if method.starts_with("eth_sendRawTransaction") {
                let raw = value["params"][0].as_str().unwrap();
                assert!(raw.starts_with("0x02"));
            }
            params.push(value["params"].clone());
            let body = reply.to_string();
            write!(stream,"HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",body.len(),body).unwrap();
        }
        params
    });
    (url, handle)
}
