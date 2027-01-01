//! Reads of Sui objects and their dynamic fields, pinned to a checkpoint.
//!
//! A structure that spans many objects, such as a map whose nodes are dynamic
//! fields, is only meaningful if every part is read as of the same
//! Sui checkpoint. Otherwise the read is torn: a node read after a later
//! transaction no longer fits the nodes read before it.
//!
//! # Why GraphQL and not gRPC
//!
//! The gRPC v2 API this crate reads checkpoints from cannot pin such a read.
//! `GetObject` takes an exact version, but a dynamic field's version at a
//! checkpoint is not known in advance: a field object keeps the version of
//! the last transaction that wrote it, which is any version up to its root
//! object's. `ListDynamicFields` answers from the node's live state only. A
//! gRPC walk would therefore read live state, re-read the root's version
//! afterwards and retry on a change, which never settles on a market written
//! several times a second, and which still would not say which checkpoint
//! the state belongs to: a public endpoint balances requests over nodes at
//! different heights.
//!
//! Sui's GraphQL service takes the checkpoint as an argument instead
//! (`object(address:, atCheckpoint:)` and `address(address:, atCheckpoint:)`)
//! and resolves every nested read under it as of that checkpoint. Every
//! request [`ObjectReader`] sends names the checkpoint explicitly, so a walk
//! of any depth and any number of requests reads one state, and a retried or
//! repeated request returns the same bytes. A checkpoint the service has not
//! indexed yet is waited for and then an error, and one it has pruned is an
//! error: neither is answered from a different state.
//!
//! Dynamic fields are read by name (`multiGetDynamicFields`), never listed.
//! The service can list an object's dynamic fields only for its most recent
//! checkpoints (about an hour on mainnet), while a lookup by name works for
//! any checkpoint it retains, and a lookup has no cursor to go stale.
//!
//! # What the caller should still check
//!
//! Each field comes back with the version of its field object. No object
//! under a root can have a version above the root's at the same checkpoint,
//! since writing a child takes the root mutably and gives both the same
//! version. A caller that walks a tree should check that bound
//! ([`PinnedField::version`], [`PinnedObject::version`]) and whatever the
//! structure itself promises, such as an element count, and treat a failure
//! as a torn read.

use std::fmt;
use std::time::Duration;

use crate::sui::chain::retry::{Backoff, retry_with};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value, json};

/// Sui's public mainnet GraphQL service.
pub const MAINNET_GRAPHQL: &str = "https://graphql.mainnet.sui.io/graphql";

/// An object ID, or the ID inside a `UID` that owns dynamic fields.
pub type ObjectId = [u8; 32];

/// The service rejects a request body over 5000 bytes. Field names are sent
/// in chunks that leave room for the query text around them.
const MAX_NAME_BYTES_PER_REQUEST: usize = 3_000;
/// Default TCP/TLS connect timeout for Sui GraphQL requests.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default end-to-end request timeout for Sui GraphQL requests.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub enum ObjectError {
    /// The request could not be sent, or its body could not be read, after
    /// every retry.
    Transport(String),
    /// The service kept answering with this HTTP status.
    Status(u16),
    /// The service refused the query, for example because the checkpoint is
    /// not indexed yet or is no longer retained.
    Query(String),
    /// The response lacks a field the query asked for.
    Malformed(&'static str),
}

impl fmt::Display for ObjectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(reason) => write!(f, "Sui GraphQL request failed: {reason}"),
            Self::Status(status) => write!(f, "Sui GraphQL answered HTTP {status}"),
            Self::Query(errors) => write!(f, "Sui GraphQL refused the query: {errors}"),
            Self::Malformed(field) => write!(f, "Sui GraphQL response is missing {field}"),
        }
    }
}

impl std::error::Error for ObjectError {}

/// A Move object as of one checkpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinnedObject {
    pub id: ObjectId,
    /// The object's version at the checkpoint.
    pub version: u64,
    /// The full Move type, such as `0x2::coin::Coin<0x2::sui::SUI>`.
    pub type_repr: String,
    /// The Move struct's BCS bytes.
    pub contents: Vec<u8>,
}

/// A dynamic field's value as of one checkpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinnedField {
    /// The version of the field object: the last write to this field at or
    /// before the checkpoint.
    pub version: u64,
    /// The value's full Move type.
    pub value_type: String,
    /// The value's BCS bytes, without the field object's ID and name.
    pub value: Vec<u8>,
}

/// A dynamic field's name: its Move type and BCS bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldName {
    pub type_repr: String,
    pub bcs: Vec<u8>,
}

impl FieldName {
    pub fn new(type_repr: impl Into<String>, bcs: impl Into<Vec<u8>>) -> Self {
        Self {
            type_repr: type_repr.into(),
            bcs: bcs.into(),
        }
    }

    /// A `u64` name.
    pub fn u64(value: u64) -> Self {
        Self::new("u64", value.to_le_bytes())
    }

    fn to_json(&self) -> Value {
        json!({ "type": self.type_repr, "bcs": BASE64.encode(&self.bcs) })
    }

    /// The bytes this name adds to a request body.
    fn request_bytes(&self) -> usize {
        self.type_repr.len() + self.bcs.len().div_ceil(3) * 4 + 24
    }
}

const LATEST_QUERY: &str = "{ checkpoint { sequenceNumber } }";

const OBJECT_QUERY: &str = "query($id: SuiAddress!, $at: UInt53!) { \
    object(address: $id, atCheckpoint: $at) { \
    address version asMoveObject { contents { type { repr } bcs } } } }";

const FIELDS_QUERY: &str = "query($id: SuiAddress!, $at: UInt53!, $keys: [DynamicFieldName!]!) { \
    address(address: $id, atCheckpoint: $at) { multiGetDynamicFields(keys: $keys) { \
    version value { ... on MoveValue { type { repr } bcs } } } } }";

const OBJECT_FIELDS_QUERY: &str = "query($id: SuiAddress!, $at: UInt53!, $keys: [DynamicFieldName!]!) { \
    address(address: $id, atCheckpoint: $at) { multiGetDynamicObjectFields(keys: $keys) { \
    value { ... on MoveObject { address version contents { type { repr } bcs } } } } } }";

/// Reads objects and dynamic fields as of a named checkpoint, over GraphQL.
///
/// Read-only. A clone shares the connection pool. One call is one request in
/// flight at a time; a throttled or failed request is retried with
/// exponential backoff.
#[derive(Clone)]
pub struct ObjectReader {
    http: reqwest::Client,
    url: String,
    max_attempts: u32,
}

impl ObjectReader {
    /// A reader over a Sui GraphQL endpoint, such as [`MAINNET_GRAPHQL`],
    /// configured with bounded connect ([`DEFAULT_CONNECT_TIMEOUT`]) and
    /// request ([`DEFAULT_REQUEST_TIMEOUT`]) timeouts.
    pub fn new(url: impl Into<String>) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
            .timeout(DEFAULT_REQUEST_TIMEOUT)
            .build()
            .expect("building Sui GraphQL HTTP client");
        Self::with_client(url, http)
    }

    /// A reader using a caller-supplied [`reqwest::Client`] (for custom
    /// timeouts or connection pools).
    pub fn with_client(url: impl Into<String>, http: reqwest::Client) -> Self {
        Self {
            http,
            url: url.into(),
            max_attempts: Backoff::default().attempts,
        }
    }

    #[cfg(test)]
    fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    /// One query, retried while the service throttles, is unreachable, or
    /// has not indexed the checkpoint yet.
    async fn query(&self, query: &str, variables: Value) -> Result<Value, ObjectError> {
        let body = json!({ "query": query, "variables": variables });
        let backoff = Backoff {
            attempts: self.max_attempts,
            ..Backoff::default()
        };
        retry_with(
            backoff,
            || async {
                let response = self
                    .http
                    .post(&self.url)
                    .json(&body)
                    .send()
                    .await
                    .map_err(|err| ObjectError::Transport(err.to_string()))?;
                let status = response.status();
                if status.is_success() {
                    response
                        .json::<Value>()
                        .await
                        .map_err(|err| ObjectError::Transport(err.to_string()))
                        .and_then(data_of)
                } else {
                    Err(ObjectError::Status(status.as_u16()))
                }
            },
            |err| match err {
                ObjectError::Transport(_) => true,
                ObjectError::Status(code) => *code == 429 || *code >= 500,
                ObjectError::Query(errors) => not_yet_indexed(errors),
                _ => false,
            },
            |_, _| {},
        )
        .await
    }

    /// The newest checkpoint this service can answer for. It trails the full
    /// node's newest checkpoint by the time indexing takes.
    pub async fn latest_checkpoint(&self) -> Result<u64, ObjectError> {
        let data = self.query(LATEST_QUERY, Value::Null).await?;
        data["checkpoint"]["sequenceNumber"]
            .as_u64()
            .ok_or(ObjectError::Malformed("checkpoint.sequenceNumber"))
    }

    /// A Move object as of `checkpoint`; `None` if it did not exist then.
    pub async fn object_at(
        &self,
        id: &ObjectId,
        checkpoint: u64,
    ) -> Result<Option<PinnedObject>, ObjectError> {
        let variables = json!({ "id": hex_id(id), "at": checkpoint });
        let data = self.query(OBJECT_QUERY, variables).await?;
        match &data["object"] {
            Value::Null => Ok(None),
            object => parse_object(object, &object["asMoveObject"]["contents"]).map(Some),
        }
    }

    /// The values of `parent`'s dynamic fields with these names, as of
    /// `checkpoint`, in the order asked; `None` for a name with no field.
    ///
    /// `parent` is an object ID or the ID of a `UID` nested in an object.
    pub async fn dynamic_fields_at(
        &self,
        parent: &ObjectId,
        names: &[FieldName],
        checkpoint: u64,
    ) -> Result<Vec<Option<PinnedField>>, ObjectError> {
        self.multi_get(
            FIELDS_QUERY,
            "multiGetDynamicFields",
            parent,
            names,
            checkpoint,
            parse_field,
        )
        .await
    }

    /// The objects held in `parent`'s dynamic object fields with these names,
    /// as of `checkpoint`, in the order asked; `None` for a name with no
    /// field.
    pub async fn dynamic_object_fields_at(
        &self,
        parent: &ObjectId,
        names: &[FieldName],
        checkpoint: u64,
    ) -> Result<Vec<Option<PinnedObject>>, ObjectError> {
        self.multi_get(
            OBJECT_FIELDS_QUERY,
            "multiGetDynamicObjectFields",
            parent,
            names,
            checkpoint,
            |field| {
                let object = &field["value"];
                parse_object(object, &object["contents"])
            },
        )
        .await
    }

    /// Paginates live objects matching `type_filter`, returning each object's ID
    /// and decoded JSON contents. Used at startup to resolve oracle
    /// `PriceFeedStorage` shared objects by `storage_id` without hardcoding
    /// object IDs in config.
    pub async fn objects_by_type_json(
        &self,
        type_filter: &str,
    ) -> Result<Vec<(ObjectId, Value)>, ObjectError> {
        const QUERY: &str = r#"query($type: String!, $after: String) {
            objects(filter: { type: $type }, first: 50, after: $after) {
                pageInfo { hasNextPage endCursor }
                nodes { address asMoveObject { contents { json } } }
            }
        }"#;
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        for _ in 0..64 {
            let variables = json!({ "type": type_filter, "after": after });
            let data = self.query(QUERY, variables).await?;
            let conn = &data["objects"];
            let Some(nodes) = conn["nodes"].as_array() else {
                return Err(ObjectError::Malformed("objects.nodes"));
            };
            for node in nodes {
                let id = node["address"]
                    .as_str()
                    .and_then(parse_id)
                    .ok_or(ObjectError::Malformed("objects.nodes[].address"))?;
                let contents = node["asMoveObject"]["contents"]["json"].clone();
                if !contents.is_null() {
                    out.push((id, contents));
                }
            }
            if !conn["pageInfo"]["hasNextPage"].as_bool().unwrap_or(false) {
                break;
            }
            after = conn["pageInfo"]["endCursor"].as_str().map(str::to_owned);
            if after.is_none() {
                break;
            }
        }
        Ok(out)
    }

    async fn multi_get<T>(
        &self,
        query: &str,
        field: &'static str,
        parent: &ObjectId,
        names: &[FieldName],
        checkpoint: u64,
        parse: impl Fn(&Value) -> Result<T, ObjectError>,
    ) -> Result<Vec<Option<T>>, ObjectError> {
        let mut found = Vec::with_capacity(names.len());
        for chunk in request_chunks(names) {
            let keys: Vec<Value> = chunk.iter().map(FieldName::to_json).collect();
            let variables = json!({ "id": hex_id(parent), "at": checkpoint, "keys": keys });
            let data = self.query(query, variables).await?;
            let Some(values) = data["address"][field].as_array() else {
                return Err(ObjectError::Malformed(field));
            };
            // A short answer would silently shift every later name.
            if values.len() != chunk.len() {
                return Err(ObjectError::Malformed("one answer per field name"));
            }
            for value in values {
                found.push(match value {
                    Value::Null => None,
                    value => Some(parse(value)?),
                });
            }
        }
        Ok(found)
    }
}

/// Splits names into runs that each fit one request body.
fn request_chunks(names: &[FieldName]) -> Vec<&[FieldName]> {
    let mut chunks = Vec::new();
    let (mut start, mut bytes) = (0, 0);
    for (index, name) in names.iter().enumerate() {
        let size = name.request_bytes();
        if index > start && bytes + size > MAX_NAME_BYTES_PER_REQUEST {
            chunks.push(&names[start..index]);
            (start, bytes) = (index, 0);
        }
        bytes += size;
    }
    if start < names.len() {
        chunks.push(&names[start..]);
    }
    chunks
}

/// Whether the service refused a query because the checkpoint is ahead of
/// what it has indexed. The service runs behind the chain, and its replicas
/// behind one another, so a checkpoint one answer named can be ahead of the
/// replica that takes the next request.
fn not_yet_indexed(errors: &str) -> bool {
    errors.contains("in the future")
}

/// The `data` of a GraphQL response, or its errors. A response with errors
/// is refused whole: its partial data would read as absent objects.
fn data_of(mut response: Value) -> Result<Value, ObjectError> {
    if let Some(errors) = response.get("errors").filter(|errors| !errors.is_null()) {
        return Err(ObjectError::Query(errors.to_string()));
    }
    match response.get_mut("data").map(Value::take) {
        Some(data) if !data.is_null() => Ok(data),
        _ => Err(ObjectError::Malformed("data")),
    }
}

fn parse_object(object: &Value, contents: &Value) -> Result<PinnedObject, ObjectError> {
    Ok(PinnedObject {
        id: object["address"]
            .as_str()
            .and_then(parse_id)
            .ok_or(ObjectError::Malformed("an object address"))?,
        version: object["version"]
            .as_u64()
            .ok_or(ObjectError::Malformed("an object version"))?,
        type_repr: type_repr(contents)?,
        contents: bcs(contents)?,
    })
}

fn parse_field(field: &Value) -> Result<PinnedField, ObjectError> {
    let value = &field["value"];
    Ok(PinnedField {
        version: field["version"]
            .as_u64()
            .ok_or(ObjectError::Malformed("a dynamic field version"))?,
        value_type: type_repr(value)?,
        value: bcs(value)?,
    })
}

fn type_repr(value: &Value) -> Result<String, ObjectError> {
    value["type"]["repr"]
        .as_str()
        .map(str::to_owned)
        .ok_or(ObjectError::Malformed("a Move type"))
}

fn bcs(value: &Value) -> Result<Vec<u8>, ObjectError> {
    value["bcs"]
        .as_str()
        .and_then(|text| BASE64.decode(text).ok())
        .ok_or(ObjectError::Malformed("BCS bytes"))
}

fn hex_id(id: &ObjectId) -> String {
    use fmt::Write;
    let mut text = String::with_capacity(66);
    text.push_str("0x");
    for byte in id {
        write!(text, "{byte:02x}").expect("writing to a String");
    }
    text
}

fn parse_id(text: &str) -> Option<ObjectId> {
    let digits = text.strip_prefix("0x")?;
    if digits.len() != 64 || !digits.is_ascii() {
        return None;
    }
    let mut id = [0u8; 32];
    for (byte, pair) in id.iter_mut().zip(digits.as_bytes().chunks_exact(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A mainnet answer to `FIELDS_QUERY` for two `u64` names, the second of
    /// which has no field, captured at checkpoint 353955120.
    const FIELDS_RESPONSE: &str = r#"{"data":{"address":{"multiGetDynamicFields":[
        {"version":1135821015,"value":{"type":{"repr":
        "0xf453864f39b7c6122551f665d4fe961b8625853cf89bcae55be4b3b99e848126::ordered_map::Branch"},
        "bcs":"BGKhHAQAAAAAgJ6WjUsrAABvX88AAAAAAIChOzcTTgAAvVLPAAAAAABAHAVnSE4AAKdGzwAAAAAAQHlZzIZOAAAFHmAAAAAAAIDoYwAAAAAAgLUJAAAAAACAtAkAAAAAAICyCQAAAAAAgA=="}},
        null]}}}"#;

    #[test]
    fn parses_fields_and_keeps_absent_ones_in_place() {
        let data = data_of(serde_json::from_str(FIELDS_RESPONSE).unwrap()).unwrap();
        let values = data["address"]["multiGetDynamicFields"].as_array().unwrap();
        let field = parse_field(&values[0]).unwrap();
        assert_eq!(field.version, 1_135_821_015);
        assert!(field.value_type.ends_with("::ordered_map::Branch"));
        // A vector of four u128 keys, then a vector of five u64 children.
        assert_eq!(field.value.len(), 1 + 4 * 16 + 1 + 5 * 8);
        assert_eq!(field.value[0], 4);
        assert_eq!(field.value[65], 5);
        assert!(values[1].is_null());
    }

    #[test]
    fn a_response_with_errors_is_refused_whole() {
        let response = json!({
            "data": { "object": null },
            "errors": [{ "message": "Checkpoint 999999999 in the future" }],
        });
        match data_of(response) {
            // The message mainnet gives for a checkpoint ahead of its index.
            Err(ObjectError::Query(errors)) => assert!(not_yet_indexed(&errors)),
            other => panic!("expected a query error, got {other:?}"),
        }
        assert!(!not_yet_indexed(r#"[{"message":"Unknown field"}]"#));
        assert!(matches!(
            data_of(json!({ "data": null })),
            Err(ObjectError::Malformed("data"))
        ));
    }

    #[test]
    fn parses_an_object_and_rejects_one_without_bytes() {
        let id = "0x484bfc998009bc0b023434f44a8f2ac43e79c28367512702579c2a8542f2b2f6";
        let contents = json!({ "type": { "repr": "0x2::m::T" }, "bcs": "AAEC" });
        let object = json!({ "address": id, "version": 7 });
        let parsed = parse_object(&object, &contents).unwrap();
        assert_eq!(hex_id(&parsed.id), id);
        assert_eq!(parsed.version, 7);
        assert_eq!(parsed.type_repr, "0x2::m::T");
        assert_eq!(parsed.contents, [0, 1, 2]);
        assert!(matches!(
            parse_object(&object, &json!({ "type": { "repr": "0x2::m::T" } })),
            Err(ObjectError::Malformed("BCS bytes"))
        ));
    }

    #[test]
    fn object_ids_round_trip_and_reject_other_text() {
        let mut id = [0u8; 32];
        id[0] = 0x05;
        id[31] = 0xc1;
        assert_eq!(parse_id(&hex_id(&id)), Some(id));
        assert_eq!(parse_id("0x05"), None);
        assert_eq!(parse_id(&"0".repeat(66)), None);
        assert_eq!(parse_id(&format!("0x{}", "g".repeat(64))), None);
    }

    #[test]
    fn names_are_chunked_to_fit_a_request_without_reordering() {
        let names: Vec<FieldName> = (0..300).map(FieldName::u64).collect();
        let chunks = request_chunks(&names);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            let bytes: usize = chunk.iter().map(FieldName::request_bytes).sum();
            assert!(bytes <= MAX_NAME_BYTES_PER_REQUEST);
            // The estimate covers the name as it is sent.
            for name in *chunk {
                assert!(name.to_json().to_string().len() <= name.request_bytes());
            }
        }
        let rejoined: Vec<FieldName> = chunks.concat();
        assert_eq!(rejoined, names);
        assert!(request_chunks(&[]).is_empty());
        // A name over the budget still goes out, alone.
        let long = FieldName::new("x".repeat(MAX_NAME_BYTES_PER_REQUEST + 1), [0u8]);
        assert_eq!(request_chunks(&[long.clone(), long]).len(), 2);
    }

    #[test]
    fn a_u64_name_is_its_little_endian_bytes() {
        let name = FieldName::u64(2483);
        assert_eq!(name.type_repr, "u64");
        assert_eq!(BASE64.encode(&name.bcs), "swkAAAAAAAA=");
    }

    #[tokio::test]
    async fn object_reader_enforces_http_timeout_on_stalled_server() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            // Accept connection and intentionally never reply so the client times out.
            if let Ok((_socket, _)) = listener.accept() {
                std::thread::sleep(Duration::from_secs(2));
            }
        });

        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(100))
            .timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        let reader =
            ObjectReader::with_client(format!("http://{addr}/graphql"), http).with_max_attempts(1);
        let started = std::time::Instant::now();
        let err = reader.latest_checkpoint().await.unwrap_err();
        assert!(
            matches!(err, ObjectError::Transport(_)),
            "expected transport timeout error, got {err:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "timeout took too long: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn object_reader_new_constructs_with_default_timeouts() {
        let reader = ObjectReader::new(MAINNET_GRAPHQL);
        assert_eq!(reader.url, MAINNET_GRAPHQL);
        assert_eq!(reader.max_attempts, Backoff::default().attempts);
    }
}
