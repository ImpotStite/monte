//! Hyperliquid actions as the exchange hashes them: MessagePack, with each
//! map's keys in the order the exchange's own types declare them.
//!
//! The signature covers the MessagePack bytes, so a key out of order still
//! parses as JSON but fails verification on the exchange. [`Wire`] keeps
//! keys in the order they are written, and serializes to JSON in that same
//! order, so the request body and the signed bytes cannot disagree. (Our
//! `serde_json` sorts the keys of a `Value` map, so actions are never built
//! as one.)

use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};

/// One MessagePack value with ordered maps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Wire {
    #[allow(dead_code)]
    Nil,
    Bool(bool),
    UInt(u64),
    Str(String),
    StaticStr(&'static str),
    Array(Vec<Wire>),
    Map(Vec<(&'static str, Wire)>),
}

impl Wire {
    pub(crate) fn str(value: impl Into<String>) -> Self {
        Self::Str(value.into())
    }

    /// The MessagePack encoding, as Python's `msgpack.packb` writes it: each
    /// integer, string, array, and map in its shortest form.
    #[cfg(test)]
    pub(crate) fn msgpack(&self) -> Vec<u8> {
        let mut output = Vec::new();
        self.write_msgpack(&mut output);
        output
    }

    pub(crate) fn write_msgpack(&self, output: &mut Vec<u8>) {
        match self {
            Self::Nil => output.push(0xc0),
            Self::Bool(false) => output.push(0xc2),
            Self::Bool(true) => output.push(0xc3),
            Self::UInt(value) => write_uint(*value, output),
            Self::Str(text) => write_str(text, output),
            Self::StaticStr(text) => write_str(text, output),
            Self::Array(items) => {
                write_length(items.len(), 0x90, 0xdc, output);
                for item in items {
                    item.write_msgpack(output);
                }
            }
            Self::Map(entries) => {
                write_length(entries.len(), 0x80, 0xde, output);
                for (key, value) in entries {
                    write_str(key, output);
                    value.write_msgpack(output);
                }
            }
        }
    }

    /// Write JSON text directly into `out`, keys in order.
    pub(crate) fn write_json(&self, out: &mut String) {
        use std::fmt::Write as _;

        match self {
            Self::Nil => out.push_str("null"),
            Self::Bool(false) => out.push_str("false"),
            Self::Bool(true) => out.push_str("true"),
            Self::UInt(value) => {
                let _ = write!(out, "{value}");
            }
            Self::Str(text) => write_json_str(text, out),
            Self::StaticStr(text) => write_json_str(text, out),
            Self::Array(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    item.write_json(out);
                }
                out.push(']');
            }
            Self::Map(entries) => {
                out.push('{');
                for (index, (key, value)) in entries.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    write_json_str(key, out);
                    out.push(':');
                    value.write_json(out);
                }
                out.push('}');
            }
        }
    }

    /// The JSON text, keys in order.
    #[cfg(test)]
    pub(crate) fn to_json(&self) -> String {
        let mut out = String::with_capacity(256);
        self.write_json(&mut out);
        out
    }
}

fn write_json_str(text: &str, out: &mut String) {
    if text.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\') {
        out.push('"');
        out.push_str(text);
        out.push('"');
    } else {
        out.push_str(&serde_json::to_string(text).expect("str serializes"));
    }
}

fn write_uint(value: u64, output: &mut Vec<u8>) {
    if value <= 0x7f {
        output.push(value as u8);
    } else if let Ok(value) = u8::try_from(value) {
        output.extend([0xcc, value]);
    } else if let Ok(value) = u16::try_from(value) {
        output.push(0xcd);
        output.extend(value.to_be_bytes());
    } else if let Ok(value) = u32::try_from(value) {
        output.push(0xce);
        output.extend(value.to_be_bytes());
    } else {
        output.push(0xcf);
        output.extend(value.to_be_bytes());
    }
}

fn write_str(text: &str, output: &mut Vec<u8>) {
    let length = text.len();
    if length <= 31 {
        output.push(0xa0 | length as u8);
    } else if let Ok(length) = u8::try_from(length) {
        output.extend([0xd9, length]);
    } else if let Ok(length) = u16::try_from(length) {
        output.push(0xda);
        output.extend(length.to_be_bytes());
    } else {
        output.push(0xdb);
        output.extend((length as u32).to_be_bytes());
    }
    output.extend(text.as_bytes());
}

/// An array or map header: `fix` holds up to 15 entries, then the 16- and
/// 32-bit forms follow `wide`.
fn write_length(length: usize, fix: u8, wide: u8, output: &mut Vec<u8>) {
    if length <= 15 {
        output.push(fix | length as u8);
    } else if let Ok(length) = u16::try_from(length) {
        output.push(wide);
        output.extend(length.to_be_bytes());
    } else {
        output.push(wide + 1);
        output.extend((length as u32).to_be_bytes());
    }
}

impl Serialize for Wire {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Nil => serializer.serialize_none(),
            Self::Bool(value) => serializer.serialize_bool(*value),
            Self::UInt(value) => serializer.serialize_u64(*value),
            Self::Str(text) => serializer.serialize_str(text),
            Self::StaticStr(text) => serializer.serialize_str(text),
            Self::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(item)?;
                }
                seq.end()
            }
            Self::Map(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries {
                    map.serialize_entry(key, value)?;
                }
                map.end()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_strings_and_containers_take_their_shortest_form() {
        let cases: [(Wire, &str); 12] = [
            (Wire::UInt(0x7f), "7f"),
            (Wire::UInt(0x80), "cc80"),
            (Wire::UInt(0x1234), "cd1234"),
            (Wire::UInt(0x1234_5678), "ce12345678"),
            (Wire::UInt(612_653_028_548), "cf0000008ea4f754c4"),
            (Wire::str(""), "a0"),
            (Wire::str("a".repeat(31)), &format!("bf{}", "61".repeat(31))),
            (
                Wire::str("a".repeat(32)),
                &format!("d920{}", "61".repeat(32)),
            ),
            (
                Wire::str("a".repeat(256)),
                &format!("da0100{}", "61".repeat(256)),
            ),
            (
                Wire::Array(vec![Wire::Nil; 16]),
                &format!("dc0010{}", "c0".repeat(16)),
            ),
            (
                Wire::Array(vec![Wire::Bool(true), Wire::Bool(false)]),
                "92c3c2",
            ),
            (Wire::Map(vec![("k", Wire::Nil)]), "81a16bc0"),
        ];
        for (value, expected) in cases {
            assert_eq!(hex::encode(value.msgpack()), expected, "{value:?}");
        }
    }

    #[test]
    fn json_keeps_the_keys_in_order() {
        let value = Wire::Map(vec![
            ("type", Wire::str("order")),
            ("b", Wire::Bool(true)),
            ("a", Wire::UInt(3)),
            ("x", Wire::Nil),
        ]);
        assert_eq!(
            value.to_json(),
            r#"{"type":"order","b":true,"a":3,"x":null}"#
        );
    }
}
