//! The window's only origin: serves the built console and forwards the API
//! paths to the backend through the tunnel, the same way the Vite proxy does
//! in development. Because the page and the API share this origin, the
//! backend's same-origin check lets the controls through without any change
//! on the server.
//!
//! The page also asks the app for what a browser cannot do (system
//! notifications, the menu bar item, more windows) with plain POSTs here,
//! accepted only from the app's own pages.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;

use crate::settings::{Settings, valid_host};
use crate::tunnel::Tunnel;

/// Paths that belong to the backend. Must match `API_PATHS` in `vite.config.ts`.
const API_PATHS: [&str; 7] = [
    "/events",
    "/state.json",
    "/strategy-log",
    "/strategy-history",
    "/strategy-control",
    "/healthz",
    "/simulations",
];
/// The one API path that changes anything: the only one given the control token.
const CONTROL_PATH: &str = "/strategy-control";
/// Where the introduction saves the SSH host and port.
pub const CONNECTION_PAGE: &str = "/__desktop/connection";
/// The event the console opens its introduction on; `detail` is the step.
pub const INTRO_EVENT: &str = "monte:intro";
const STATUS_PATH: &str = "/__desktop/status";
/// The aliases of `~/.ssh/config`, the likeliest first, for the connection step.
const SSH_HOSTS_PATH: &str = "/__desktop/ssh-hosts";
/// Whether one host has the backend: asked by the operator, one host a request.
const PROBE_PATH: &str = "/__desktop/ssh-probe";
const NATIVE_PATHS: [&str; 7] = [
    "/__desktop/notify",
    "/__desktop/signal",
    "/__desktop/drawer",
    "/__desktop/drawer/toggle",
    "/__desktop/window",
    "/__desktop/focus",
    "/__desktop/watch",
];
const MAX_HEAD: usize = 64 * 1024;
const MAX_FORM: usize = 4 * 1024;
const MAX_CALL: usize = 64 * 1024;
/// The most of an answer read whole: the backend's page, or a control's reply.
const MAX_ANSWER: u64 = 4 * 1024 * 1024;
/// Marks the page as running in the app; `src/lib/desktop.ts` looks for it.
const DESKTOP_META: &str = "<meta name=\"monte-desktop\" content=\"1\">";

/// Looks up a built file of the console: its bytes and MIME type.
pub type Assets = Arc<dyn Fn(&str) -> Option<(Vec<u8>, String)> + Send + Sync>;

/// Carries out what the page asks of the system (or logs it, headless).
/// Most calls answer nothing; a question (the drawer's geometry) answers JSON.
pub type Native = Arc<dyn Fn(NativeCall) -> Option<serde_json::Value> + Send + Sync>;

/// A box on screen, in points, from the top left of the main screen.
#[derive(Clone, Copy, Debug, Default, Deserialize, serde::Serialize, PartialEq)]
pub struct Frame {
    pub x: f64,
    pub y: f64,
    pub w: f64,
    pub h: f64,
}

#[derive(Debug, Deserialize)]
pub struct Place {
    #[serde(flatten)]
    pub frame: Frame,
    /// Let the system animate the change (opening and folding).
    #[serde(default)]
    pub animate: bool,
    /// Show the window once placed (its first placement).
    #[serde(default)]
    pub show: bool,
    /// Cast the window's shadow (off in the notch, which casts none).
    #[serde(default)]
    pub shadow: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyLine {
    pub id: String,
    pub name: String,
    /// "critical", "warning" or "ok".
    pub severity: String,
    pub pnl: String,
}

/// The fleet as the menu bar item and the Dock badge show it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Signal {
    pub headline: String,
    /// "critical", "warning", "frozen" or none.
    pub dot: Option<String>,
    pub open: u32,
    pub strategies: Vec<StrategyLine>,
}

#[derive(Debug)]
pub enum NativeCall {
    Notify {
        title: String,
        body: String,
    },
    Signal(Signal),
    Window {
        hash: String,
        title: String,
    },
    /// The main window, brought forward on a route.
    Focus {
        hash: String,
    },
    /// Opens the watch window, or closes it.
    Watch,
    /// Opens the drawer, or closes it.
    Drawer,
    /// The screens' usable areas and the drawer's frame.
    DrawerGeometry,
    /// Moves and sizes the drawer in one step.
    DrawerPlace(Place),
}

#[derive(Deserialize)]
struct FocusBody {
    hash: String,
}

#[derive(Deserialize)]
struct NotifyBody {
    title: String,
    body: String,
}

#[derive(Deserialize)]
struct WindowBody {
    hash: String,
    title: String,
}

#[derive(Clone)]
pub struct Server {
    pub port: u16,
    pub tunnel: Tunnel,
    pub assets: Assets,
    pub settings_path: PathBuf,
    pub native: Native,
    /// Added to every control from the app's own pages; see `ControlToken`.
    pub control_token: Arc<ControlToken>,
}

impl Server {
    pub fn run(self, listener: TcpListener) {
        for stream in listener.incoming().flatten() {
            let server = self.clone();
            thread::spawn(move || {
                let _ = server.handle(stream);
            });
        }
    }

    fn handle(&self, mut client: TcpStream) -> io::Result<()> {
        client.set_read_timeout(Some(Duration::from_secs(30)))?;
        let Some((head, rest)) = read_head(&mut client)? else {
            return Ok(());
        };
        let Some(request) = Request::parse(&head) else {
            return respond(
                &mut client,
                "400 Bad Request",
                "text/plain",
                b"bad request",
                "",
            );
        };
        // Only this app's own address: a page elsewhere that points a name at
        // 127.0.0.1 (DNS rebinding) is turned away here.
        if !self.own_host(request.header("host")) {
            return respond(
                &mut client,
                "421 Misdirected Request",
                "text/plain",
                b"wrong host",
                "",
            );
        }
        let path = request.path();

        if API_PATHS
            .iter()
            .any(|api| path == *api || path.starts_with(&format!("{api}/")))
        {
            let generation = request.target.split_once('?')
                .and_then(|(_, query)| parse_form(query).get("monte_generation")?.parse::<u64>().ok());
            let current = self.tunnel.identity().0;
            // Keep read-only diagnostics usable without a page. An old page
            // must never follow a configuration change into a new backend.
            if generation.is_some_and(|g| g != current)
                || (path == CONTROL_PATH && generation != Some(current))
            {
                return respond(&mut client, "409 Conflict", "text/plain", b"connection changed", "");
            }
            client.set_read_timeout(None)?;
            if path == CONTROL_PATH && self.own_origin(&request) {
                return self.forward_control(client, &request, &head, rest, current);
            }
            if path == "/events" {
                return self.forward_events(client, &head, &rest, current);
            }
            return self.forward(client, &backend_head(&head, None), &rest, current);
        }
        match (request.method.as_str(), path) {
            ("GET", "/__desktop/drawer") => {
                let answer =
                    (self.native)(NativeCall::DrawerGeometry).unwrap_or(serde_json::Value::Null);
                respond(
                    &mut client,
                    "200 OK",
                    "application/json",
                    answer.to_string().as_bytes(),
                    "",
                )
            }
            ("GET", SSH_HOSTS_PATH) => {
                // The remote port the operator has in the form, to rank the hosts that forward it.
                let port = request
                    .target
                    .split_once('?')
                    .and_then(|(_, query)| query.split('&').find_map(|pair| pair.strip_prefix("port=")))
                    .and_then(|port| port.parse().ok())
                    .unwrap_or(self.tunnel.settings().remote_port);
                let body = json!(crate::ssh_config::ssh_hosts(port));
                respond(
                    &mut client,
                    "200 OK",
                    "application/json",
                    body.to_string().as_bytes(),
                    "",
                )
            }
            ("GET", STATUS_PATH) => {
                let body = json!({ "generation": self.tunnel.identity().0, "status": self.tunnel.status(), "settings": self.tunnel.settings(), "direct": self.tunnel.is_direct() });
                respond(
                    &mut client,
                    "200 OK",
                    "application/json",
                    body.to_string().as_bytes(),
                    "",
                )
            }
            ("POST", CONNECTION_PAGE) => self.save_connection(&mut client, &request, rest),
            ("POST", PROBE_PATH) => self.probe_host(&mut client, &request, rest),
            ("POST", _) if NATIVE_PATHS.contains(&path) => {
                self.native_call(&mut client, &request, path, rest)
            }
            ("GET", _) => self.asset(&mut client, path),
            _ => respond(
                &mut client,
                "405 Method Not Allowed",
                "text/plain",
                b"method not allowed",
                "",
            ),
        }
    }

    fn own_host(&self, host: Option<&str>) -> bool {
        host.is_some_and(|host| {
            let host = host.trim();
            host.eq_ignore_ascii_case(&format!("127.0.0.1:{}", self.port))
                || host.eq_ignore_ascii_case(&format!("localhost:{}", self.port))
        })
    }

    fn own_origin(&self, request: &Request) -> bool {
        request.header("origin").is_some_and(|origin| {
            origin == format!("http://127.0.0.1:{}", self.port)
                || origin == format!("http://localhost:{}", self.port)
        })
    }

    /// Passes the request through, Host and Origin unchanged, and streams the
    /// answer back, so the event stream flows as it arrives.
    fn forward(&self, mut client: TcpStream, head: &[u8], rest: &[u8], generation: u64) -> io::Result<()> {
        let backend = self
            .tunnel
            .backend_for(generation)
            .and_then(|addr| TcpStream::connect_timeout(&addr, Duration::from_secs(3)).ok());
        let Some(mut backend) = backend else {
            return respond(
                &mut client,
                "502 Bad Gateway",
                "text/plain",
                b"the tunnel to the backend is not open",
                "",
            );
        };
        backend.write_all(head)?;
        backend.write_all(rest)?;
        let mut upstream = backend.try_clone()?;
        let mut downstream = client.try_clone()?;
        let uploader = thread::spawn(move || {
            let _ = io::copy(&mut downstream, &mut upstream);
            let _ = upstream.shutdown(Shutdown::Write);
        });
        let _ = io::copy(&mut backend, &mut client);
        let _ = client.shutdown(Shutdown::Both);
        let _ = backend.shutdown(Shutdown::Both);
        let _ = uploader.join();
        Ok(())
    }

    /// Forwards `/events` asking the backend for zstd compression over the
    /// tunnel. WKWebView does not advertise `zstd` over plain `http://`, so
    /// without this the backend falls back to gzip's 32 KB window. When the
    /// backend answers with `Content-Encoding: zstd`, this proxy decompresses
    /// each flushed block locally and streams plain SSE to the webview.
    fn forward_events(
        &self,
        mut client: TcpStream,
        head: &[u8],
        rest: &[u8],
        generation: u64,
    ) -> io::Result<()> {
        let backend = self
            .tunnel
            .backend_for(generation)
            .and_then(|addr| TcpStream::connect_timeout(&addr, Duration::from_secs(3)).ok());
        let Some(mut backend) = backend else {
            return respond(
                &mut client,
                "502 Bad Gateway",
                "text/plain",
                b"the tunnel to the backend is not open",
                "",
            );
        };
        let _ = client.set_nodelay(true);
        backend.write_all(&rewrite_request_head(head, None, Some("zstd, gzip")))?;
        backend.write_all(rest)?;
        let mut upstream = backend.try_clone()?;
        let mut downstream = client.try_clone()?;
        let uploader = thread::spawn(move || {
            let _ = io::copy(&mut downstream, &mut upstream);
            let _ = upstream.shutdown(Shutdown::Write);
        });
        let _ = stream_events_response(&mut backend, &mut client);
        let _ = client.shutdown(Shutdown::Both);
        let _ = backend.shutdown(Shutdown::Both);
        let _ = uploader.join();
        Ok(())
    }

    /// A control from this app's own pages, with the backend's control token.
    /// When the token came from the backend's page and the backend refuses
    /// it, the backend has likely restarted with a new one: it is read again
    /// and the control sent once more, so a Stop does not fail on a token
    /// that changed under it. The backend answers a control once per
    /// request; a refused one changed nothing, so sending it again is safe.
    fn forward_control(
        &self,
        mut client: TcpStream,
        request: &Request,
        head: &[u8],
        rest: Vec<u8>,
        generation: u64,
    ) -> io::Result<()> {
        let Some(body) = self.own_body(&mut client, request, rest, MAX_CALL)? else {
            return Ok(());
        };
        let Some(addr) = self.tunnel.backend_for(generation) else {
            return respond(
                &mut client,
                "502 Bad Gateway",
                "text/plain",
                b"the tunnel to the backend is not open",
                "",
            );
        };
        let (token, from_page) = match &self.control_token.fixed {
            Some(fixed) => (Some(fixed.clone()), false),
            None => (self.control_token.page(addr, generation, false), true),
        };
        if self.tunnel.backend_for(generation) != Some(addr) {
            return respond(&mut client, "409 Conflict", "text/plain", b"connection changed", "");
        }
        let mut answer = exchange(addr, &backend_head(head, token.as_deref()), &body);
        if from_page && answer.as_deref().ok().and_then(status_code) == Some(403) {
            let fresh = self.control_token.page(addr, generation, true);
            if fresh.is_some() && fresh != token && self.tunnel.backend_for(generation) == Some(addr) {
                answer = exchange(addr, &backend_head(head, fresh.as_deref()), &body);
            }
        }
        match answer {
            Ok(bytes) => {
                client.write_all(&bytes)?;
                client.flush()?;
                let _ = client.shutdown(Shutdown::Both);
                Ok(())
            }
            Err(_) => respond(
                &mut client,
                "502 Bad Gateway",
                "text/plain",
                b"the backend did not answer the control",
                "",
            ),
        }
    }

    /// The body of a POST from this app's own pages, or `None` once the
    /// refusal is sent. A form or script on any other site posting here, to
    /// change where the app connects or to speak for it, is refused.
    fn own_body(
        &self,
        client: &mut TcpStream,
        request: &Request,
        mut body: Vec<u8>,
        limit: usize,
    ) -> io::Result<Option<Vec<u8>>> {
        if !self.own_origin(request) {
            respond(client, "403 Forbidden", "text/plain", b"forbidden", "")?;
            return Ok(None);
        }
        let length: usize = request
            .header("content-length")
            .and_then(|n| n.trim().parse().ok())
            .unwrap_or(0);
        if length > limit {
            respond(
                client,
                "413 Content Too Large",
                "text/plain",
                b"too large",
                "",
            )?;
            return Ok(None);
        }
        while body.len() < length {
            let mut chunk = [0u8; 4096];
            let read = client.read(&mut chunk)?;
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        body.truncate(length);
        Ok(Some(body))
    }

    fn native_call(
        &self,
        client: &mut TcpStream,
        request: &Request,
        path: &str,
        body: Vec<u8>,
    ) -> io::Result<()> {
        let Some(body) = self.own_body(client, request, body, MAX_CALL)? else {
            return Ok(());
        };
        let call = match path {
            "/__desktop/notify" => {
                serde_json::from_slice::<NotifyBody>(&body)
                    .ok()
                    .map(|b| NativeCall::Notify {
                        title: clip(&b.title, 120),
                        body: clip(&b.body, 400),
                    })
            }
            "/__desktop/signal" => serde_json::from_slice::<Signal>(&body)
                .ok()
                .map(NativeCall::Signal),
            "/__desktop/focus" => serde_json::from_slice::<FocusBody>(&body)
                .ok()
                .filter(|b| valid_hash(&b.hash))
                .map(|b| NativeCall::Focus { hash: b.hash }),
            "/__desktop/watch" => Some(NativeCall::Watch),
            "/__desktop/drawer/toggle" => Some(NativeCall::Drawer),
            "/__desktop/drawer" => serde_json::from_slice::<Place>(&body)
                .ok()
                .filter(|p| sane_frame(&p.frame))
                .map(NativeCall::DrawerPlace),
            _ => serde_json::from_slice::<WindowBody>(&body)
                .ok()
                .filter(|b| valid_hash(&b.hash))
                .map(|b| NativeCall::Window {
                    hash: b.hash,
                    title: clip(&b.title, 80),
                }),
        };
        match call {
            Some(call) => match (self.native)(call) {
                Some(answer) => respond(
                    client,
                    "200 OK",
                    "application/json",
                    answer.to_string().as_bytes(),
                    "",
                ),
                None => respond(client, "204 No Content", "text/plain", b"", ""),
            },
            None => respond(
                client,
                "422 Unprocessable Content",
                "text/plain",
                b"bad request",
                "",
            ),
        }
    }

    /// Asks one host whether the backend is behind it. Posted from this app's
    /// own page only, as a connection change is: it makes ssh log in.
    fn probe_host(&self, client: &mut TcpStream, request: &Request, body: Vec<u8>) -> io::Result<()> {
        let Some(body) = self.own_body(client, request, body, MAX_FORM)? else {
            return Ok(());
        };
        let form = parse_form(&String::from_utf8_lossy(&body));
        let host = form.get("host").map(|h| h.trim().to_string()).unwrap_or_default();
        let port = form.get("port").and_then(|p| p.trim().parse::<u16>().ok()).filter(|p| *p > 0);
        let (Some(port), true) = (port, valid_host(&host)) else {
            return respond(client, "422 Unprocessable Content", "text/plain", b"a host and a port are needed", "");
        };
        let body = json!(crate::probe::probe(&host, port));
        respond(client, "200 OK", "application/json", body.to_string().as_bytes(), "")
    }

    fn save_connection(
        &self,
        client: &mut TcpStream,
        request: &Request,
        body: Vec<u8>,
    ) -> io::Result<()> {
        let Some(body) = self.own_body(client, request, body, MAX_FORM)? else {
            return Ok(());
        };
        let form = parse_form(&String::from_utf8_lossy(&body));
        let host = form
            .get("host")
            .map(|h| h.trim().to_string())
            .unwrap_or_default();
        let port = form
            .get("port")
            .and_then(|p| p.trim().parse::<u16>().ok())
            .filter(|p| *p > 0);
        let (Some(port), true) = (port, valid_host(&host)) else {
            return respond(
                client,
                "422 Unprocessable Content",
                "text/plain",
                b"a host from ~/.ssh/config and a port are needed",
                "",
            );
        };
        let settings = Settings {
            ssh_host: host,
            remote_port: port,
        };
        if let Err(error) = settings.save(&self.settings_path) {
            return respond(
                client,
                "500 Internal Server Error",
                "text/plain",
                error.to_string().as_bytes(),
                "",
            );
        }
        self.tunnel.update(settings);
        respond(client, "204 No Content", "text/plain", b"", "")
    }

    fn asset(&self, client: &mut TcpStream, path: &str) -> io::Result<()> {
        let name = if path == "/" {
            "index.html"
        } else {
            path.trim_start_matches('/')
        };
        if name.split('/').any(|part| part == "..") {
            return respond(client, "404 Not Found", "text/plain", b"not found", "");
        }
        match (self.assets)(name) {
            Some((bytes, mime)) if name == "index.html" => {
                respond(client, "200 OK", &mime, &mark_desktop(&bytes, self.tunnel.identity()), "")
            }
            Some((bytes, mime)) => respond(client, "200 OK", &mime, &bytes, ""),
            None => respond(client, "404 Not Found", "text/plain", b"not found", ""),
        }
    }
}

/// Adds the meta tag that tells the console it runs in the app.
fn mark_desktop(html: &[u8], (generation, scope): (u64, u64)) -> Vec<u8> {
    let text = String::from_utf8_lossy(html);
    match text.find("<head>") {
        Some(at) => format!("{}{DESKTOP_META}<meta name=\"monte-source\" content=\"{generation}:{scope:x}\">{}", &text[..at + 6], &text[at + 6..]).into_bytes(),
        None => html.to_vec(),
    }
}

/// A console route: `#/` and then nothing that could leave the page's origin
/// or break out of the URL it is put in.
pub fn valid_hash(hash: &str) -> bool {
    hash.starts_with("#/")
        && hash.len() <= 2048
        && hash
            .chars()
            .all(|c| c.is_ascii_graphic() && !matches!(c, '"' | '\'' | '\\' | '<' | '>' | '`'))
}

/// A frame a window can take: finite, not absurdly large, not inside out.
fn sane_frame(frame: &Frame) -> bool {
    [frame.x, frame.y, frame.w, frame.h]
        .iter()
        .all(|v| v.is_finite() && v.abs() < 100_000.0)
        && frame.w >= 16.0
        && frame.h >= 16.0
}

fn clip(text: &str, max: usize) -> String {
    let text = text.trim();
    match text.char_indices().nth(max) {
        Some((at, _)) => format!("{}…", &text[..at]),
        None => text.to_string(),
    }
}

struct Request {
    method: String,
    target: String,
    headers: HashMap<String, String>,
}

impl Request {
    fn parse(head: &[u8]) -> Option<Request> {
        let text = std::str::from_utf8(head).ok()?;
        let mut lines = text.split("\r\n");
        let mut first = lines.next()?.split(' ');
        let method = first.next()?.to_string();
        let target = first.next()?.to_string();
        if !target.starts_with('/') {
            return None;
        }
        let headers = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
            .collect();
        Some(Request {
            method,
            target,
            headers,
        })
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    fn path(&self) -> &str {
        self.target.split(['?', '#']).next().unwrap_or("/")
    }
}

/// Reads up to the blank line that ends the request head. Returns the head
/// (with that blank line) and whatever of the body arrived with it.
fn read_head(stream: &mut TcpStream) -> io::Result<Option<(Vec<u8>, Vec<u8>)>> {
    let mut buffer = Vec::with_capacity(2048);
    let mut chunk = [0u8; 2048];
    loop {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let rest = buffer.split_off(end + 4);
            return Ok(Some((buffer, rest)));
        }
        if buffer.len() > MAX_HEAD {
            return Ok(None);
        }
    }
}

/// Request headers the backend never gets from the page: the connection's
/// options (it is always closed after one request) and a control token.
const DROPPED_HEADERS: [&str; 3] = ["connection", "keep-alive", "x-control-token"];

/// The request head as the backend gets it. The connection closes after this
/// one request: only a connection's first head is read here, so one kept
/// alive would carry the next request (a control among them) past this
/// check. `token` is added as `X-Control-Token`.
fn backend_head(head: &[u8], token: Option<&str>) -> Vec<u8> {
    rewrite_request_head(head, token, None)
}

fn rewrite_request_head(
    head: &[u8],
    token: Option<&str>,
    accept_encoding: Option<&str>,
) -> Vec<u8> {
    let text = String::from_utf8_lossy(head);
    let mut lines = text.split("\r\n").filter(|line| !line.is_empty());
    let mut out = String::with_capacity(head.len() + 128);
    if let Some(request_line) = lines.next() {
        out.push_str(request_line);
        out.push_str("\r\n");
    }
    for line in lines {
        let name = line.split(':').next().unwrap_or_default().trim();
        if DROPPED_HEADERS
            .iter()
            .any(|dropped| name.eq_ignore_ascii_case(dropped))
            || (accept_encoding.is_some() && name.eq_ignore_ascii_case("accept-encoding"))
        {
            continue;
        }
        out.push_str(line);
        out.push_str("\r\n");
    }
    out.push_str("Connection: close\r\n");
    if let Some(encoding) = accept_encoding {
        out.push_str("Accept-Encoding: ");
        out.push_str(encoding);
        out.push_str("\r\n");
    }
    if let Some(token) = token {
        out.push_str("X-Control-Token: ");
        out.push_str(token);
        out.push_str("\r\n");
    }
    out.push_str("\r\n");
    out.into_bytes()
}

/// Streams an `/events` response from `backend` to `client`, decompressing
/// `Content-Encoding: zstd` on the fly so the webview receives plain SSE.
fn stream_events_response(backend: &mut TcpStream, client: &mut TcpStream) -> io::Result<()> {
    let Some((resp_head, resp_rest)) = read_head(backend)? else {
        return Ok(());
    };
    if !response_is_zstd(&resp_head) {
        client.write_all(&resp_head)?;
        client.write_all(&resp_rest)?;
        client.flush()?;
        io::copy(backend, client)?;
        return Ok(());
    }
    client.write_all(&strip_zstd_headers(&resp_head))?;
    client.flush()?;
    let mut decoder = zstd::stream::read::Decoder::new(io::Cursor::new(resp_rest).chain(backend))?;
    let mut chunk = [0u8; 8192];
    loop {
        let read = decoder.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        client.write_all(&chunk[..read])?;
        client.flush()?;
    }
    Ok(())
}

fn response_is_zstd(head: &[u8]) -> bool {
    String::from_utf8_lossy(head).split("\r\n").skip(1).any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.trim().eq_ignore_ascii_case("content-encoding")
                && value.trim().eq_ignore_ascii_case("zstd")
        })
    })
}

fn strip_zstd_headers(head: &[u8]) -> Vec<u8> {
    let text = String::from_utf8_lossy(head);
    let mut lines = text.split("\r\n").filter(|line| !line.is_empty());
    let mut out = String::with_capacity(head.len());
    if let Some(status_line) = lines.next() {
        out.push_str(status_line);
        out.push_str("\r\n");
    }
    for line in lines {
        let name = line.split(':').next().unwrap_or_default().trim();
        if name.eq_ignore_ascii_case("content-encoding")
            || name.eq_ignore_ascii_case("content-length")
        {
            continue;
        }
        out.push_str(line);
        out.push_str("\r\n");
    }
    out.push_str("\r\n");
    out.into_bytes()
}

/// The token a control from this app's own pages carries to the backend.
///
/// A backend on a loopback address with no fixed token makes a new one at
/// every start and puts it in its own page, for its own page's controls; the
/// app reads it from there, as that page does. Whoever can load that page
/// through the tunnel can read the token anyway, so the app holding it gives
/// nothing away, and nothing has to be handed out or kept. A fixed token
/// (`MONTE_CONTROL_TOKEN`), for a backend started with one, comes first.
pub struct ControlToken {
    fixed: Option<String>,
    /// The page's token as last read: `None` until read, `Some(None)` when
    /// the page had none (a fixed-token or read-only backend).
    page: Mutex<Option<(u64, SocketAddr, Option<String>)>>,
}

impl ControlToken {
    pub fn new(fixed: Option<String>) -> Self {
        Self {
            fixed,
            page: Mutex::new(None),
        }
    }

    /// The token in the backend's page: as last read, or read now when
    /// `again` or never read.
    fn page(&self, addr: SocketAddr, generation: u64, again: bool) -> Option<String> {
        let mut page = self.page.lock().unwrap();
        if !again {
            if let Some((epoch, target, token)) = page.as_ref() {
                if *epoch == generation && *target == addr {
                    return token.clone();
                }
            }
        }
        let token = read_page_token(addr);
        *page = Some((generation, addr, token.clone()));
        token
    }
}

/// The token the backend at `addr` puts in its page, if any. The page is asked
/// for as loopback (`Host: 127.0.0.1`): the backend puts its token only in a
/// page served to a loopback host, which the far end of the tunnel is.
fn read_page_token(addr: SocketAddr) -> Option<String> {
    let page = exchange(
        addr,
        b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/html\r\nConnection: close\r\n\r\n",
        b"",
    )
    .ok()?;
    if status_code(&page) != Some(200) {
        return None;
    }
    page_control_token(&String::from_utf8_lossy(&page))
}

/// The token in a backend page's `<meta name="live-viewer-control-token">`.
fn page_control_token(html: &str) -> Option<String> {
    let at = html.find("name=\"live-viewer-control-token\"")?;
    let start = html[..at].rfind('<')?;
    let end = at + html[at..].find('>')?;
    let tag = &html[start..end];
    let content = tag.find("content=\"")? + "content=\"".len();
    let token = &tag[content..content + tag[content..].find('"')?];
    (!token.is_empty() && valid_token(token)).then(|| token.to_string())
}

/// One request to the backend and its whole answer (it closes after one).
fn exchange(addr: SocketAddr, head: &[u8], body: &[u8]) -> io::Result<Vec<u8>> {
    let mut backend = TcpStream::connect_timeout(&addr, Duration::from_secs(3))?;
    backend.set_read_timeout(Some(Duration::from_secs(15)))?;
    backend.write_all(head)?;
    backend.write_all(body)?;
    let mut answer = Vec::new();
    backend.take(MAX_ANSWER).read_to_end(&mut answer)?;
    Ok(answer)
}

/// The status code of a raw HTTP answer.
fn status_code(answer: &[u8]) -> Option<u16> {
    let line = answer.split(|byte| *byte == b'\r').next()?;
    std::str::from_utf8(line)
        .ok()?
        .split(' ')
        .nth(1)?
        .parse()
        .ok()
}

/// `MONTE_CONTROL_TOKEN`: the token a backend started with a fixed control
/// token wants on every control. It never puts that token in its page, so the
/// app adds it here, to controls from its own pages only. `None` when unset,
/// or when it could not be sent as a header (it is then left out, and the
/// token in the backend's page, if any, is used).
pub fn control_token_from_env() -> Option<String> {
    let value = std::env::var("MONTE_CONTROL_TOKEN").ok()?;
    let token = value.trim();
    if token.is_empty() {
        return None;
    }
    if !valid_token(token) {
        eprintln!("monte: MONTE_CONTROL_TOKEN left out: it must be printable ASCII");
        return None;
    }
    Some(token.to_string())
}

/// Printable ASCII, so it can go in a header as it is, and no longer than any
/// real token.
fn valid_token(token: &str) -> bool {
    token.len() <= 1024 && token.bytes().all(|byte| (0x20..0x7f).contains(&byte))
}

fn respond(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
    extra: &str,
) -> io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n{extra}Connection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    stream.flush()
}

fn parse_form(body: &str) -> HashMap<String, String> {
    body.split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(key, value)| (percent_decode(key), percent_decode(value)))
        .collect()
}

fn percent_decode(value: &str) -> String {
    let hex = |byte: u8| (byte as char).to_digit(16).map(|digit| digit as u8);
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => match (hex(bytes[index + 1]), hex(bytes[index + 2]))
            {
                (Some(high), Some(low)) => {
                    out.push(high << 4 | low);
                    index += 3;
                }
                _ => {
                    out.push(b'%');
                    index += 1;
                }
            },
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn form_values_are_decoded() {
        let form = parse_form("host=ops%40viewer-1&port=8787&x=a+b");
        assert_eq!(form["host"], "ops@viewer-1");
        assert_eq!(form["port"], "8787");
        assert_eq!(form["x"], "a b");
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("%4"), "%4");
    }

    #[test]
    fn only_console_routes_open_windows() {
        assert!(valid_hash("#/strategy/Strategy%3Aa?tab=log"));
        assert!(valid_hash("#/markets?markets=KURU2.MONUSDC"));
        assert!(!valid_hash("http://elsewhere/"));
        assert!(!valid_hash("#/x\"><script>"));
        assert!(!valid_hash("#/x');alert(1)//"));
        assert!(!valid_hash("#/a b"));
    }

    #[test]
    fn the_page_is_marked_as_running_in_the_app() {
        let html = mark_desktop(b"<!doctype html><html><head><title>x</title></head></html>", (3, 10));
        assert!(
            String::from_utf8(html)
                .unwrap()
                .contains("<head><meta name=\"monte-desktop\"")
        );
        assert_eq!(clip("abcdef", 3), "abc…");
    }

    #[test]
    fn the_request_line_and_headers_are_read() {
        let request = Request::parse(
            b"GET /events?instruments=a HTTP/1.1\r\nHost: 127.0.0.1:1\r\nOrigin: x\r\n\r\n",
        )
        .unwrap();
        assert_eq!(request.method, "GET");
        assert_eq!(request.path(), "/events");
        assert_eq!(request.header("host"), Some("127.0.0.1:1"));
        assert!(Request::parse(b"GET http://elsewhere/ HTTP/1.1\r\n\r\n").is_none());
    }

    const CONTROL_HEAD: &[u8] = b"POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1:1\r\nOrigin: http://127.0.0.1:1\r\nConnection: keep-alive\r\nKeep-Alive: timeout=5\r\nx-control-token: from-the-page\r\nContent-Length: 2\r\n\r\n";

    #[test]
    fn the_backend_gets_one_request_per_connection_and_only_our_token() {
        let head = String::from_utf8(backend_head(CONTROL_HEAD, Some("abc123"))).unwrap();
        assert_eq!(
            head,
            "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1:1\r\nOrigin: http://127.0.0.1:1\r\nContent-Length: 2\r\nConnection: close\r\nX-Control-Token: abc123\r\n\r\n"
        );
        let head = String::from_utf8(backend_head(CONTROL_HEAD, None)).unwrap();
        assert!(!head.to_ascii_lowercase().contains("x-control-token"));
        assert!(head.ends_with("Content-Length: 2\r\nConnection: close\r\n\r\n"));
        // Still a request the head reader takes as it was.
        let request = Request::parse(head.as_bytes()).unwrap();
        assert_eq!(request.path(), "/strategy-control");
        assert_eq!(request.header("origin"), Some("http://127.0.0.1:1"));
    }

    #[test]
    fn the_token_is_read_from_the_backend_page() {
        let page = r#"<!doctype html><head><meta charset="utf-8"><meta name="live-viewer-control-token" content="4f2a9c0d"><title>x</title>"#;
        assert_eq!(page_control_token(page).as_deref(), Some("4f2a9c0d"));
        assert_eq!(page_control_token("<html><head></head></html>"), None);
        assert_eq!(
            page_control_token(r#"<meta name="live-viewer-control-token" content="">"#),
            None
        );
        assert_eq!(
            page_control_token(r#"<meta name="live-viewer-control-token" content="a&#10;b">"#)
                .as_deref(),
            Some("a&#10;b")
        );
        assert_eq!(status_code(b"HTTP/1.1 403 Forbidden\r\n\r\n"), Some(403));
        assert_eq!(status_code(b"garbage"), None);
    }

    #[test]
    fn a_token_that_cannot_be_a_header_is_left_out() {
        assert!(valid_token("0f3a9c"));
        assert!(valid_token("a b~!"));
        assert!(!valid_token("abc\r\nX-Other: 1"));
        assert!(!valid_token("abc\n"));
        assert!(!valid_token("clé"));
        assert!(!valid_token(&"a".repeat(1025)));
    }

    #[test]
    fn events_request_asks_for_zstd_and_strips_zstd_response_header() {
        let req = b"GET /events?instruments= HTTP/1.1\r\nHost: 127.0.0.1:18790\r\nAccept-Encoding: gzip, deflate\r\n\r\n";
        let rewritten =
            String::from_utf8(rewrite_request_head(req, None, Some("zstd, gzip"))).unwrap();
        assert!(rewritten.contains("Accept-Encoding: zstd, gzip\r\n"));
        assert!(!rewritten.contains("Accept-Encoding: gzip, deflate"));

        let zstd_resp = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Encoding: zstd\r\nVary: Accept-Encoding\r\n\r\n";
        assert!(response_is_zstd(zstd_resp));
        let stripped = String::from_utf8(strip_zstd_headers(zstd_resp)).unwrap();
        assert!(!stripped.to_ascii_lowercase().contains("content-encoding"));
        assert!(stripped.contains("Content-Type: text/event-stream\r\n"));
        assert!(!response_is_zstd(
            b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\n\r\n"
        ));
    }

    #[test]
    fn zstd_sse_streams_flushed_events_without_waiting_for_eof() {
        use std::sync::mpsc;

        let backend_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let backend_addr = backend_listener.local_addr().unwrap();
        let client_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client_addr = client_listener.local_addr().unwrap();

        let (send_second_tx, send_second_rx) = mpsc::channel::<()>();

        let backend_thread = thread::spawn(move || {
            let (mut stream, _) = backend_listener.accept().unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Encoding: zstd\r\n\r\n",
                )
                .unwrap();
            let mut encoder = zstd::stream::write::Encoder::new(stream, 3).unwrap();
            encoder.window_log(23).unwrap();
            encoder.write_all(b"event: snapshot\ndata: {\"v\":1}\n\n").unwrap();
            encoder.flush().unwrap();
            // Keep the stream open until the client confirms event 1 arrived.
            send_second_rx.recv().unwrap();
            encoder.write_all(b"event: snapshot\ndata: {\"v\":2}\n\n").unwrap();
            encoder.flush().unwrap();
            encoder.finish().unwrap();
        });

        let proxy_thread = thread::spawn(move || {
            let mut backend = TcpStream::connect(backend_addr).unwrap();
            let (mut client, _) = client_listener.accept().unwrap();
            stream_events_response(&mut backend, &mut client).unwrap();
        });

        let mut client = TcpStream::connect(client_addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let (head, mut received) = read_head(&mut client).unwrap().unwrap();
        let head_str = String::from_utf8(head).unwrap();
        assert!(head_str.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(!head_str.to_ascii_lowercase().contains("content-encoding"));

        let mut buf = [0u8; 256];
        while !String::from_utf8_lossy(&received).contains("{\"v\":1}\n\n") {
            let n = client.read(&mut buf).unwrap();
            assert!(n > 0, "stream closed before first event arrived");
            received.extend_from_slice(&buf[..n]);
        }
        // Event 1 arrived while the backend stream is still open! Now trigger event 2.
        send_second_tx.send(()).unwrap();
        while !String::from_utf8_lossy(&received).contains("{\"v\":2}\n\n") {
            let n = client.read(&mut buf).unwrap();
            assert!(n > 0, "stream closed before second event arrived");
            received.extend_from_slice(&buf[..n]);
        }

        backend_thread.join().unwrap();
        proxy_thread.join().unwrap();
    }
}
