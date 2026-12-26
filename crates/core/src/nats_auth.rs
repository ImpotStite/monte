//! NATS URLs and credentials for clients connecting to a Core NATS broker.
//!
//! A URL names its credentials the standard way: `nats://user:pass@host:port`
//! for a user and password, `nats://token@host:port` for a token. They go to
//! the server only in `CONNECT`, once per connection, so authenticating costs
//! nothing per message.
//!
//! One strict parser, [`parse_nats_url`], serves connecting and printing
//! alike, so what a client connects with and what a log shows can never
//! disagree about where the credentials end. Credentials must be
//! percent-encoded; a URL it cannot parse is refused, and is only ever
//! printed fully redacted.
//!
//! An address handed to a client keeps its credentials (`user:pass@host:port`),
//! so it is a secret: print or log one only through [`redact_nats_url`].

use serde::Deserialize;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};

/// The credentials a client sends in `CONNECT`.
#[derive(Clone, PartialEq, Eq)]
pub enum NatsAuth {
    UserPassword { user: String, password: String },
    Token(String),
}

impl std::fmt::Debug for NatsAuth {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UserPassword { user, .. } => write!(formatter, "UserPassword({user}, ***)"),
            Self::Token(_) => formatter.write_str("Token(***)"),
        }
    }
}

/// A NATS URL or address, split by [`parse_nats_url`]. Borrows the input.
/// Its `Debug` prints [`Self::redacted`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct NatsUrl<'a> {
    /// The scheme as written, without `://`, if there was one.
    pub scheme: Option<&'a str>,
    /// Still percent-encoded.
    userinfo: Option<&'a str>,
    /// `host` or `host:port`.
    pub host: &'a str,
    /// The path, from the first `/`; there is no query or fragment.
    pub rest: &'a str,
}

impl std::fmt::Debug for NatsUrl<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "NatsUrl({})", self.redacted())
    }
}

impl NatsUrl<'_> {
    /// The address a client connects to: `host:port`, with the credentials
    /// still on it (`user:pass@host:port`) for its `CONNECT`.
    pub fn address(&self) -> String {
        match self.userinfo {
            Some(userinfo) => format!("{userinfo}@{}", self.host),
            None => self.host.to_owned(),
        }
    }

    pub fn auth(&self) -> Result<Option<NatsAuth>, String> {
        let Some(userinfo) = self.userinfo else {
            return Ok(None);
        };
        Ok(Some(match userinfo.split_once(':') {
            Some((user, password)) => NatsAuth::UserPassword {
                user: percent_decode(user)?,
                password: percent_decode(password)?,
            },
            None => NatsAuth::Token(percent_decode(userinfo)?),
        }))
    }

    /// The URL as written with any password or token replaced by `***`.
    pub fn redacted(&self) -> String {
        let mut out = String::new();
        if let Some(scheme) = self.scheme {
            out.push_str(scheme);
            out.push_str("://");
        }
        match self.userinfo.map(|userinfo| userinfo.split_once(':')) {
            Some(Some((user, _))) => {
                out.push_str(user);
                out.push_str(":***@");
            }
            Some(None) => out.push_str("***@"),
            None => {}
        }
        out.push_str(self.host);
        out.push_str(self.rest);
        out
    }
}

/// Parse a NATS URL (`nats://` or `tcp://`, in any case) or a bare address,
/// strictly. Every other scheme is refused, `tls://` included: the built-in
/// client does not speak TLS. The authority ends at the first `/`, `?`, or
/// `#`, so an `@` in a path or query is not credentials. Credentials must be
/// percent-encoded: whitespace, `/`, `?`, `#`, `@`, or a second `:` in them
/// is an error. No error quotes the input.
pub fn parse_nats_url(value: &str) -> Result<NatsUrl<'_>, String> {
    let value = value.trim();
    if value.is_empty() {
        return Err("NATS address is empty".to_owned());
    }
    let (scheme, rest) = match value.split_once("://") {
        Some((scheme, rest)) => {
            if !(scheme.eq_ignore_ascii_case("nats") || scheme.eq_ignore_ascii_case("tcp")) {
                return Err(format!(
                    "unsupported NATS URL scheme {}://: use nats:// (the built-in client \
                     speaks neither TLS nor websockets)",
                    printable_scheme(scheme)
                ));
            }
            (Some(scheme), rest)
        }
        None => (None, value),
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    let (userinfo, host) = match authority.rsplit_once('@') {
        Some((userinfo, host)) => (Some(userinfo), host),
        None => (None, authority),
    };
    let encode_hint = "percent-encode reserved characters in the NATS URL's user, password, \
                       or token (space %20, / %2F, ? %3F, # %23, @ %40, : %3A)";
    // A NATS URL has no use for a query or fragment, and an `@` after the
    // authority is what an unencoded `/`, `?`, or `#` in a password leaves
    // behind, so all three are refused rather than guessed at.
    if tail.contains(['?', '#']) || tail.contains('@') {
        return Err(format!(
            "NATS URL has a query, a fragment, or an @ after the host: a NATS URL takes \
             none, so if this is in the credentials, {encode_hint}"
        ));
    }
    if let Some(userinfo) = userinfo {
        if userinfo.is_empty() {
            return Err("NATS URL has an @ but no credentials before it".to_owned());
        }
        let bad = userinfo
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '/' | '?' | '#' | '@'))
            || userinfo.matches(':').count() > 1;
        if bad {
            return Err(format!(
                "NATS URL credentials are not encoded: {encode_hint}"
            ));
        }
        if host.is_empty() {
            return Err("NATS URL has credentials but no host:port after them".to_owned());
        }
    }
    check_host(host)?;
    let url = NatsUrl {
        scheme,
        userinfo,
        host,
        rest: tail,
    };
    url.auth()?;
    Ok(url)
}

fn check_host(host: &str) -> Result<(), String> {
    if host.is_empty() {
        return Err("NATS address must include host:port".to_owned());
    }
    if host.chars().any(|c| c.is_whitespace() || c == '@') {
        return Err("NATS address has an invalid host".to_owned());
    }
    // `[v6]:port`, `host:port`, or a bare host.
    let port = match host.strip_prefix('[') {
        Some(bracketed) => match bracketed.split_once(']') {
            Some((_, "")) => None,
            Some((_, after)) => Some(
                after
                    .strip_prefix(':')
                    .ok_or_else(|| "NATS address has an invalid host".to_owned())?,
            ),
            None => return Err("NATS address has an invalid host".to_owned()),
        },
        None => host.split_once(':').map(|(_, port)| port),
    };
    // A port must be a real one, 1 to 65535. Short of that, `user:pass`
    // written without its `@host` would read as a host and port, and its
    // password would be printed as the port.
    if let Some(port) = port
        && (!port.chars().all(|c| c.is_ascii_digit())
            || !port.parse::<u16>().is_ok_and(|port| port != 0))
    {
        return Err("NATS address has an invalid port".to_owned());
    }
    Ok(())
}

/// The scheme, if it looks like one, for an error; never anything longer.
fn printable_scheme(scheme: &str) -> &str {
    let looks_like_one = !scheme.is_empty()
        && scheme.len() <= 16
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    if looks_like_one { scheme } else { "***" }
}

/// Split an address into its credentials, if any, and `host:port`, with the
/// same parser a URL goes through.
pub fn split_nats_addr(addr: &str) -> Result<(Option<NatsAuth>, &str), String> {
    let url = parse_nats_url(addr)?;
    Ok((url.auth()?, url.host))
}

/// `value` with any password or token replaced by `***`, for printing a NATS
/// URL or address. It is parsed exactly as for connecting; one that does not
/// parse is printed with everything but its scheme and host hidden.
pub fn redact_nats_url(value: &str) -> String {
    match parse_nats_url(value) {
        Ok(url) => url.redacted(),
        Err(_) => redact_unparsed(value),
    }
}

/// Something printable for a URL the parser refused, giving nothing of what
/// could be a secret: the scheme if it looks like one, and the host if the
/// authority plainly ends with one after an `@`.
fn redact_unparsed(value: &str) -> String {
    let value = value.trim();
    let (scheme, rest) = match value.split_once("://") {
        Some((scheme, rest)) => (format!("{}://", printable_scheme(scheme)), rest),
        None => (String::new(), value),
    };
    // The host is looked for only in the authority, before any `/`, `?`,
    // or `#`: past that is where an unencoded password's tail would be.
    let authority = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    let host = authority
        .rsplit_once('@')
        .map(|(_, after)| after)
        .filter(|after| {
            !after.is_empty()
                && after
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']'))
        });
    match host {
        Some(host) => format!("{scheme}***@{host}"),
        None => format!("{scheme}***"),
    }
}

/// The `CONNECT` line, without its terminator, carrying `auth` if any.
pub fn connect_line(client_name: &str, auth: Option<&NatsAuth>) -> String {
    let mut line = format!(
        r#"CONNECT {{"verbose":false,"pedantic":false,"name":{}"#,
        json_string(client_name)
    );
    match auth {
        Some(NatsAuth::UserPassword { user, password }) => {
            let _ = write!(
                line,
                r#","user":{},"pass":{}"#,
                json_string(user),
                json_string(password)
            );
        }
        Some(NatsAuth::Token(token)) => {
            let _ = write!(line, r#","auth_token":{}"#, json_string(token));
        }
        None => {}
    }
    line.push('}');
    line
}

/// What a client needs from the server's `INFO` line before `CONNECT`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ServerInfo {
    /// The client waits for the server's answer to `CONNECT` when set. It
    /// never refuses on it: a server with a `no_auth_user` advertises it
    /// and still accepts a client without credentials.
    pub auth_required: bool,
}

/// Read the server's `INFO` line. A server that requires TLS is refused
/// before `CONNECT`, so credentials never go to it in cleartext.
pub fn read_server_info(info_line: &str) -> Result<ServerInfo, String> {
    #[derive(Deserialize)]
    struct Info {
        #[serde(default)]
        auth_required: bool,
        #[serde(default)]
        tls_required: bool,
    }
    let Some(json) = info_line.trim_end().strip_prefix("INFO ") else {
        return Err(format!(
            "expected NATS INFO line, received {}",
            info_line.trim_end()
        ));
    };
    let Ok(info) = serde_json::from_str::<Info>(json) else {
        // An INFO this cannot read still lets the client try; the server
        // decides.
        return Ok(ServerInfo::default());
    };
    if info.tls_required {
        return Err(
            "NATS server requires TLS, which the built-in client does not speak, so \
                    it did not send CONNECT (or any credentials): TLS is only for NATS \
                    traffic leaving the host, so connect to a server on this host or \
                    through an SSH tunnel to one (docs/operations/nats-server.md)"
                .to_owned(),
        );
    }
    Ok(ServerInfo {
        auth_required: info.auth_required,
    })
}

/// After `CONNECT` and a `PING`, wait for the server's `PONG`, answering its
/// pings: a server that refuses the client answers `-ERR` instead and closes
/// the connection. Runs once per connection, never per message; the caller
/// bounds it with a read timeout.
pub fn await_connect_accepted<R: Read>(
    reader: &mut BufReader<R>,
    writer: &mut impl Write,
) -> Result<(), String> {
    loop {
        let mut line = String::new();
        let bytes = reader
            .read_line(&mut line)
            .map_err(|error| format!("NATS server did not answer CONNECT: {error}"))?;
        if bytes == 0 {
            return Err("NATS server closed the connection after CONNECT".to_owned());
        }
        let line = line.trim_end_matches(['\r', '\n']);
        if line.starts_with("-ERR") {
            return Err(server_error_message(line));
        }
        if line == "PING" {
            writer
                .write_all(b"PONG\r\n")
                .and_then(|()| writer.flush())
                .map_err(|error| format!("failed to answer NATS PING: {error}"))?;
        }
        if line == "PONG" {
            return Ok(());
        }
    }
}

/// The error for a server's `-ERR` line, saying what to fix for the ones a
/// misconfigured identity gets.
pub fn server_error_message(line: &str) -> String {
    let lower = line.to_ascii_lowercase();
    if lower.contains("authorization violation") {
        format!(
            "NATS server rejected this client's authentication ({line}): the server \
             requires credentials, so set or check the user and password \
             (nats://user:pass@host:port) or token (nats://token@host:port) in the NATS URL"
        )
    } else if lower.contains("permissions violation") {
        format!(
            "NATS server denied a subject to this client's identity ({line}): check its \
             publish and subscribe permissions in the server config"
        )
    } else {
        format!("NATS server error: {line}")
    }
}

fn percent_decode(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let byte = bytes
                .get(index + 1..index + 3)
                .filter(|hex| hex.iter().all(u8::is_ascii_hexdigit))
                .and_then(|hex| u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok())
                .ok_or_else(|| "invalid percent-encoding in NATS credentials".to_owned())?;
            decoded.push(byte);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| "NATS credentials are not UTF-8".to_owned())
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).expect("a string always serializes")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(user: &str, password: &str) -> Option<NatsAuth> {
        Some(NatsAuth::UserPassword {
            user: user.to_owned(),
            password: password.to_owned(),
        })
    }

    #[test]
    fn splits_credentials_from_every_address_form() {
        assert_eq!(
            split_nats_addr("127.0.0.1:4222").unwrap(),
            (None, "127.0.0.1:4222")
        );
        assert_eq!(
            split_nats_addr("nats://127.0.0.1:4222/x").unwrap(),
            (None, "127.0.0.1:4222")
        );
        assert_eq!(
            split_nats_addr("NATS://bot:s3cret@127.0.0.1:4222").unwrap(),
            (user("bot", "s3cret"), "127.0.0.1:4222")
        );
        assert_eq!(
            split_nats_addr("tcp://bot:s3cret@[::1]:4222").unwrap(),
            (user("bot", "s3cret"), "[::1]:4222")
        );
        assert_eq!(
            split_nats_addr(" bot:s3cret@localhost:4222").unwrap(),
            (user("bot", "s3cret"), "localhost:4222")
        );
        assert_eq!(
            split_nats_addr("nats://t0ken@host:4222/").unwrap(),
            (Some(NatsAuth::Token("t0ken".to_owned())), "host:4222")
        );
        // Reserved characters arrive percent-encoded.
        assert_eq!(
            split_nats_addr("nats://bot:p%40s%20s%3Aw%2F%3F%23d@host:4222").unwrap(),
            (user("bot", "p@s s:w/?#d"), "host:4222")
        );
        // A NATS URL takes no query or fragment, and no `@` past the host.
        assert!(split_nats_addr("nats://127.0.0.1:4222/?name=a").is_err());
        assert!(split_nats_addr("nats://127.0.0.1:4222/#a").is_err());
        assert!(split_nats_addr("nats://127.0.0.1:4222/a@b").is_err());
        assert!(split_nats_addr("nats://bot:pass@").is_err());
        assert!(split_nats_addr("nats://bot:%zz@host:4222").is_err());
        assert!(split_nats_addr("nats://host:42x2").is_err());
        assert!(split_nats_addr("").is_err());
    }

    /// Every malformed or unsupported URL is refused, and nothing printed
    /// about it, the error or the redacted URL, carries its secret.
    #[test]
    fn malformed_urls_are_refused_and_never_print_their_secret() {
        for (url, secret) in [
            ("nats://viewer:p w@h:4222", "p w"),
            ("TLS://bot:pw@h", "pw"),
            ("wss://bot:pw@h", "pw"),
            ("http://bot:pw@h:80", "pw"),
            ("nats://bot:a://b@h", "a://b"),
            ("nats://u:pa/ss@h", "pa/ss"),
            ("nats://u:pa?ss@h", "pa?ss"),
            ("nats://u:pa#ss@h", "pa#ss"),
            ("nats://u:p@ss@h", "p@ss"),
            ("nats://u:pa:ss@h", "pa:ss"),
            ("nats://u:%+5@h", "%+5"),
            ("nats://tok#en@127.0.0.1:4222", "tok#"),
            ("nats://tok#en@127.0.0.1:4222", "#en"),
            ("nats://tok#en@127.0.0.1:4222", "tok@"),
            ("nats://u:12?ss@h:4222", "12?"),
            ("nats://u:12?ss@h:4222", "?ss"),
            ("nats://u:12?ss@h:4222", ":12"),
            // `user:pass` with its `@host` left off reads as a host and a
            // port that is not one.
            ("nats://viewer:482913", "482913"),
            ("viewer:482913", "482913"),
            ("nats://viewer:0", "viewer:0"),
            ("nats://@127.0.0.1:4222", "nats://@"),
        ] {
            let error = parse_nats_url(url).expect_err(url);
            assert!(!error.contains(secret), "{url}: {error}");
            let redacted = redact_nats_url(url);
            assert!(!redacted.contains(secret), "{url}: {redacted}");
            assert!(redacted.contains("***"), "{url}: {redacted}");
        }
        // The scheme check comes first, so its error is the one a TLS URL
        // gets, whatever else is wrong with it.
        let error = parse_nats_url("TLS://bot:pw@h").unwrap_err();
        assert!(
            error.contains("unsupported NATS URL scheme TLS://"),
            "{error}"
        );
        assert_eq!(redact_nats_url("wss://bot:pw@h"), "wss://***@h");
        // Only the authority can give the host: what follows a `/` may be
        // a password's tail.
        assert_eq!(redact_nats_url("nats://u:pa/ss@h"), "nats://***");
        let error = parse_nats_url("nats://u:pa/ss@h").unwrap_err();
        assert!(error.contains("percent-encode"), "{error}");
    }

    #[test]
    fn redaction_hides_passwords_and_tokens_only() {
        assert_eq!(
            redact_nats_url("nats://bot:s3cret@127.0.0.1:4222"),
            "nats://bot:***@127.0.0.1:4222"
        );
        assert_eq!(
            redact_nats_url("nats://t0ken@127.0.0.1:4222/x"),
            "nats://***@127.0.0.1:4222/x"
        );
        assert_eq!(
            redact_nats_url(" bot:s3cret@127.0.0.1:4222"),
            "bot:***@127.0.0.1:4222"
        );
        assert_eq!(
            redact_nats_url("nats://127.0.0.1:4222/?name=a@b"),
            "nats://***"
        );
        let url = parse_nats_url("nats://bot:s3cret@127.0.0.1:4222").unwrap();
        assert_eq!(format!("{url:?}"), "NatsUrl(nats://bot:***@127.0.0.1:4222)");
        assert_eq!(
            redact_nats_url("nats://bot:p%40ss@host:1"),
            "nats://bot:***@host:1"
        );
        assert!(!format!("{:?}", user("bot", "s3cret")).contains("s3cret"));
        assert!(!format!("{:?}", NatsAuth::Token("t0ken".to_owned())).contains("t0ken"));
    }

    /// `%` must be followed by two hex digits; `from_str_radix` alone also
    /// takes a sign.
    #[test]
    fn percent_escapes_need_two_hex_digits() {
        assert!(split_nats_addr("nats://bot:%+5@host:4222").is_err());
        assert!(split_nats_addr("nats://bot:%-5@host:4222").is_err());
        assert!(split_nats_addr("nats://bot:%4@host:4222").is_err());
        assert_eq!(
            split_nats_addr("nats://bot:%2f%2F@host:4222").unwrap(),
            (user("bot", "//"), "host:4222")
        );
    }

    #[test]
    fn connect_line_carries_only_the_given_credentials() {
        assert_eq!(
            connect_line("monte-live-bot", None),
            r#"CONNECT {"verbose":false,"pedantic":false,"name":"monte-live-bot"}"#
        );
        assert_eq!(
            connect_line("c", user("bot", "a\"b").as_ref()),
            r#"CONNECT {"verbose":false,"pedantic":false,"name":"c","user":"bot","pass":"a\"b"}"#
        );
        assert_eq!(
            connect_line("c", Some(&NatsAuth::Token("t".to_owned()))),
            r#"CONNECT {"verbose":false,"pedantic":false,"name":"c","auth_token":"t"}"#
        );
    }

    #[test]
    fn info_says_whether_the_server_requires_auth_and_refuses_tls() {
        let auth = r#"INFO {"server_id":"x","auth_required":true}"#;
        assert_eq!(
            read_server_info(auth),
            Ok(ServerInfo {
                auth_required: true
            })
        );
        assert_eq!(read_server_info("INFO {}"), Ok(ServerInfo::default()));
        assert_eq!(read_server_info("INFO not json"), Ok(ServerInfo::default()));
        assert!(read_server_info("-ERR 'x'").is_err());
        let tls =
            read_server_info(r#"INFO {"tls_required":true,"auth_required":true}"#).unwrap_err();
        assert!(tls.contains("requires TLS"), "{tls}");
        assert!(tls.contains("nats-server.md"), "{tls}");
    }

    #[test]
    fn server_errors_name_what_to_fix() {
        let auth = server_error_message("-ERR 'Authorization Violation'");
        assert!(auth.contains("requires credentials"), "{auth}");
        let denied = "-ERR 'Permissions Violation for Publish to \"md.x\"'";
        assert!(server_error_message(denied).contains("permissions"));
        assert!(server_error_message(denied).contains("md.x"));
        // Only an authorization violation is about the credentials.
        assert_eq!(
            server_error_message("-ERR 'Authentication Timeout'"),
            "NATS server error: -ERR 'Authentication Timeout'"
        );
        assert_eq!(
            server_error_message("-ERR 'Stale Connection'"),
            "NATS server error: -ERR 'Stale Connection'"
        );
    }
}
