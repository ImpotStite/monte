//! Decode segments straight into typed rows.
//!
//! `apache_avro::Reader` decodes every record into a generic `Value` tree,
//! allocating each field's name afresh per record, and `from_value` then walks
//! that tree a second time. Replay reads millions of records, so this decodes
//! each record's bytes directly through serde, guided by the file's writer
//! schema: a row type names the fields it reads and every other field is
//! skipped in place.
//!
//! Mapping, matching `apache_avro::from_value` so a row type reads the same
//! either way:
//! - a record is a map keyed by field name, so a struct reads by name and a
//!   field the writer left out reads as `None` if it is an `Option`,
//! - an Avro enum is its symbol, so a unit-variant enum reads by name,
//! - a union of `null` and one branch is an `Option`, and any other union read
//!   as a serde enum picks the variant at the union's index,
//! - decimals, bytes and fixed are bytes.
use anyhow::{Context, Result, anyhow, ensure};
use apache_avro::{
    Codec,
    schema::{Name, Namespace, Schema},
};
use num_bigint::BigInt;
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Error as _, IntoDeserializer, Visitor,
    value::StrDeserializer,
};
use std::{
    collections::HashMap,
    fmt,
    path::Path,
    str::FromStr,
    sync::{Arc, Mutex, OnceLock},
};

mod block_cache;

const MAGIC: &[u8; 4] = b"Obj\x01";
const SYNC_LEN: usize = 16;

/// Decode every record in `path`, in file order, as a `T` and hand it to
/// `consume`.
///
/// Window membership is the caller's decision, made from each record's own
/// timestamp. Archives are not guaranteed to be sorted -- live recordings
/// interleave streams keyed by exchange event time -- so a reader must never
/// infer a record's window from its position in the file.
pub(crate) fn read_rows<T: DeserializeOwned>(
    path: &Path,
    mut consume: impl FnMut(T) -> Result<()>,
) -> Result<()> {
    read_rows_while(path, |row| consume(row).map(|()| true))
}

/// Like [`read_rows`], but stop at the first row `consume` returns `false`
/// for, leaving the rest of the file unread.
pub(crate) fn read_rows_while<T: DeserializeOwned>(
    path: &Path,
    consume: impl FnMut(T) -> Result<bool>,
) -> Result<()> {
    read_rows_while_with(path, |_| None::<()>, |_, _, _| unreachable!(), consume)
}

/// Decode every record in `path`, in file order, using a schema-compiled direct
/// decoder when `compile` recognizes the file's schema, or falling back to
/// `serde` [`DeserializeOwned`] otherwise.
pub(crate) fn read_rows_with<P, T: DeserializeOwned>(
    path: &Path,
    compile: impl FnOnce(&CompiledSchema) -> Option<P>,
    decode: impl FnMut(&P, &CompiledSchema, &mut &[u8]) -> DecodeResult<T>,
    mut consume: impl FnMut(T) -> Result<()>,
) -> Result<()> {
    read_rows_while_with(path, compile, decode, |row| consume(row).map(|()| true))
}

/// Like [`read_rows_with`], but stop as soon as the caller has its seed snapshot.
pub(crate) fn read_rows_while_with<P, T: DeserializeOwned>(
    path: &Path,
    compile: impl FnOnce(&CompiledSchema) -> Option<P>,
    mut decode: impl FnMut(&P, &CompiledSchema, &mut &[u8]) -> DecodeResult<T>,
    mut consume: impl FnMut(T) -> Result<bool>,
) -> Result<()> {
    let bytes =
        std::fs::read(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut input = bytes.as_slice();
    let header =
        Header::read(&mut input).with_context(|| format!("failed to read {}", path.display()))?;
    let fast_plan = compile(&header.schema);
    let mut block = Vec::new();
    while !input.is_empty() {
        let (count, borrowed) = header
            .next_block(&mut input, &mut block)
            .with_context(|| format!("failed to decode {}", path.display()))?;
        let mut records = borrowed.unwrap_or(block.as_slice());
        if let Some(plan) = &fast_plan {
            for _ in 0..count {
                let row = decode(plan, &header.schema, &mut records)
                    .with_context(|| format!("failed to decode {}", path.display()))?;
                if !consume(row)? {
                    return Ok(());
                }
            }
        } else {
            for _ in 0..count {
                let row = T::deserialize(Decoder {
                    plan: &header.schema.plan,
                    node: header.schema.root,
                    input: &mut records,
                })
                .with_context(|| format!("failed to decode {}", path.display()))?;
                if !consume(row)? {
                    return Ok(());
                }
            }
        }
        ensure!(
            records.is_empty(),
            "failed to decode {}: block has trailing bytes",
            path.display()
        );
    }
    Ok(())
}

pub(crate) struct CompiledSchema {
    pub(crate) plan: Vec<Node>,
    pub(crate) root: usize,
}

fn compiled_schema(schema_bytes: &[u8]) -> Result<Arc<CompiledSchema>> {
    static CACHE: OnceLock<Mutex<HashMap<Vec<u8>, Arc<CompiledSchema>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(existing) = cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(schema_bytes)
        .cloned()
    {
        return Ok(existing);
    }
    let schema = Schema::parse_str(std::str::from_utf8(schema_bytes)?)?;
    let mut compiler = Compiler::new(&schema)?;
    let root = compiler.compile(&schema, &None)?;
    let compiled = Arc::new(CompiledSchema {
        plan: compiler.plan,
        root,
    });
    let mut guard = cache.lock().unwrap_or_else(|e| e.into_inner());
    Ok(guard
        .entry(schema_bytes.to_vec())
        .or_insert_with(|| Arc::clone(&compiled))
        .clone())
}

const MAX_HEADER_BYTES: u64 = 16 * 1024 * 1024;

/// Locate the sync marker with the bounded metadata scanner, then give the
/// exact header to replay's parser, including every metadata key and codec.
pub(crate) fn validate_record_header(path: &Path) -> Result<()> {
    use std::io::{BufReader, Read, Seek};

    let mut reader = BufReader::new(std::fs::File::open(path)?).take(MAX_HEADER_BYTES);
    scan_header_metadata(&mut reader, "")?;
    let len = (MAX_HEADER_BYTES - reader.limit()) as usize;
    let mut reader = reader.into_inner();
    reader.rewind()?;
    let mut bytes = vec![0; len];
    reader.read_exact(&mut bytes)?;
    let header = Header::read(&mut bytes.as_slice())?;
    ensure!(
        matches!(header.schema.plan[header.schema.root], Node::Record(_)),
        "expected an Avro record schema"
    );
    Ok(())
}

/// Every record in `path` as a `T`.
pub(crate) fn read_all<T: DeserializeOwned>(path: &Path) -> Result<Vec<T>> {
    let mut rows = Vec::new();
    read_rows(path, |row| {
        rows.push(row);
        Ok(())
    })?;
    Ok(rows)
}

/// Read a single metadata value from an Avro object container file header
/// without reading the body or parsing/validating `avro.schema`.
///
/// Validates the OCF magic, complete metadata map, presence of `avro.schema`,
/// and the 16-byte sync marker so empty or half-written segments return `Err`,
/// matching `apache_avro::Reader::new`'s readability check.
pub(crate) fn read_header_metadata(path: &Path, target_key: &str) -> Result<Option<Vec<u8>>> {
    use std::io::{BufReader, Read};

    let file =
        std::fs::File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = BufReader::with_capacity(8 * 1024, file.take(MAX_HEADER_BYTES));
    scan_header_metadata(reader, target_key)
}

fn scan_header_metadata(
    mut reader: impl std::io::BufRead,
    target_key: &str,
) -> Result<Option<Vec<u8>>> {
    use std::io::{BufRead, Read};

    fn read_varint<R: Read>(reader: &mut R) -> Result<i64> {
        let mut raw = 0u64;
        let mut shift = 0u32;
        loop {
            let mut byte = [0u8; 1];
            reader.read_exact(&mut byte)?;
            let b = byte[0];
            raw |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(((raw >> 1) as i64) ^ -((raw & 1) as i64));
            }
            shift += 7;
            ensure!(shift < 64, "Avro varint overflow");
        }
    }

    fn read_len<R: Read>(reader: &mut R) -> Result<usize> {
        let n = read_varint(reader)?;
        usize::try_from(n).map_err(|_| anyhow!("negative Avro length {n}"))
    }

    fn skip_exact<R: BufRead>(reader: &mut R, mut remaining: usize) -> Result<()> {
        while remaining > 0 {
            let buf = reader.fill_buf()?;
            ensure!(!buf.is_empty(), "unexpected EOF in Avro header");
            let n = remaining.min(buf.len());
            reader.consume(n);
            remaining -= n;
        }
        Ok(())
    }

    fn read_exact_vec<R: BufRead>(reader: &mut R, len: usize) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(len.min(8 * 1024));
        let mut remaining = len;
        while remaining > 0 {
            let buf = reader.fill_buf()?;
            ensure!(!buf.is_empty(), "unexpected EOF in Avro header");
            let n = remaining.min(buf.len());
            out.extend_from_slice(&buf[..n]);
            reader.consume(n);
            remaining -= n;
        }
        Ok(out)
    }

    let mut magic = [0u8; 4];
    reader.read_exact(&mut magic)?;
    ensure!(&magic == MAGIC, "not an Avro object container file");

    let target = target_key.as_bytes();
    let mut key_buf = Vec::new();
    let mut has_schema = false;
    let mut found = None;
    loop {
        let raw_count = read_varint(&mut reader)?;
        if raw_count == 0 {
            break;
        }
        let count = if raw_count < 0 {
            let _block_bytes = read_len(&mut reader)?;
            usize::try_from(
                raw_count
                    .checked_neg()
                    .ok_or_else(|| anyhow!("Avro block count overflow"))?,
            )?
        } else {
            usize::try_from(raw_count)?
        };
        for _ in 0..count {
            let key_len = read_len(&mut reader)?;
            if key_len != b"avro.schema".len() && key_len != target.len() {
                skip_exact(&mut reader, key_len)?;
                let val_len = read_len(&mut reader)?;
                skip_exact(&mut reader, val_len)?;
                continue;
            }
            key_buf.resize(key_len, 0);
            reader.read_exact(&mut key_buf)?;
            let val_len = read_len(&mut reader)?;
            if key_buf.as_slice() == b"avro.schema" {
                has_schema = true;
            }
            if key_buf.as_slice() == target {
                found = Some(read_exact_vec(&mut reader, val_len)?);
            } else {
                skip_exact(&mut reader, val_len)?;
            }
        }
    }
    ensure!(has_schema, "Avro header missing avro.schema");
    let mut sync = [0u8; SYNC_LEN];
    reader.read_exact(&mut sync)?;
    Ok(found)
}

struct Header {
    schema: Arc<CompiledSchema>,
    codec: Codec,
    sync: [u8; SYNC_LEN],
    cache: Option<std::path::PathBuf>,
}

impl Header {
    fn read(input: &mut &[u8]) -> Result<Self> {
        ensure!(
            take(input, MAGIC.len())? == MAGIC,
            "not an Avro object container file"
        );
        let mut schema_bytes: Option<&[u8]> = None;
        let mut codec = Codec::Null;
        loop {
            let count = block_len(input)?;
            if count == 0 {
                break;
            }
            for _ in 0..count {
                let key = std::str::from_utf8(read_bytes(input)?)?;
                let value = read_bytes(input)?;
                match key {
                    "avro.schema" => schema_bytes = Some(value),
                    "avro.codec" => {
                        let name = std::str::from_utf8(value)?;
                        codec = Codec::from_str(name)
                            .map_err(|_| anyhow!("unsupported Avro codec {name}"))?;
                    }
                    _ => {}
                }
            }
        }
        let schema_bytes = schema_bytes.context("Avro header has no schema")?;
        let sync = take(input, SYNC_LEN)?.try_into()?;
        let schema = compiled_schema(schema_bytes)?;
        Ok(Self {
            schema,
            cache: matches!(codec, Codec::Zstandard(_))
                .then(block_cache::directory)
                .flatten(),
            codec,
            sync,
        })
    }

    /// Read the next block and return how many records it holds. For
    /// uncompressed blocks, returns `Some(raw)` borrowed directly from `input`;
    /// for compressed blocks, decompresses into `block` and returns `None`.
    fn next_block<'a>(
        &self,
        input: &mut &'a [u8],
        block: &mut Vec<u8>,
    ) -> Result<(u64, Option<&'a [u8]>)> {
        let count = u64::try_from(read_long(input)?).context("negative block count")?;
        let len = usize::try_from(read_long(input)?).context("negative block size")?;
        let raw = take(input, len)?;
        ensure!(
            take(input, SYNC_LEN)? == self.sync,
            "block sync marker mismatch"
        );
        match self.codec {
            Codec::Null => Ok((count, Some(raw))),
            Codec::Zstandard(_) => {
                match &self.cache {
                    Some(directory) => block_cache::decompress(directory, raw, block),
                    None => decompress_zstd_block(raw, block),
                }
                .context("failed to decompress zstd Avro block")?;
                Ok((count, None))
            }
            _ => {
                block.clear();
                block.extend_from_slice(raw);
                self.codec.decompress(block)?;
                Ok((count, None))
            }
        }
    }
}

fn decompress_zstd_block(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
    use std::cell::RefCell;
    use zstd::stream::raw::{Decoder as ZstdDecoder, InBuffer, Operation, OutBuffer};

    thread_local! {
        static ZSTD_DECODER: RefCell<Option<ZstdDecoder<'static>>> = const { RefCell::new(None) };
    }

    out.clear();
    if raw.is_empty() {
        return Ok(());
    }
    ZSTD_DECODER.with(|cell| -> Result<()> {
        let mut guard = cell.borrow_mut();
        let decoder = match guard.as_mut() {
            Some(dec) => {
                dec.reinit()?;
                dec
            }
            None => guard.insert(ZstdDecoder::new()?),
        };
        let mut in_buf = InBuffer::around(raw);
        loop {
            if out.capacity() - out.len() < 4096 {
                out.reserve(64 * 1024);
            }
            let prev_in = in_buf.pos;
            let prev_out = out.len();
            let mut out_buf = OutBuffer::around_pos(&mut *out, prev_out);
            let remaining_hint = decoder.run(&mut in_buf, &mut out_buf)?;
            let made_progress = in_buf.pos > prev_in || out.len() > prev_out;
            if remaining_hint == 0 {
                if in_buf.pos >= raw.len() {
                    return Ok(());
                }
                decoder.reinit()?;
                continue;
            }
            if !made_progress {
                if in_buf.pos >= raw.len() {
                    anyhow::bail!("truncated zstd Avro block");
                }
                anyhow::bail!("zstd decoder made no progress");
            }
        }
    })
}

/// A writer schema compiled to what decoding needs: named references resolved
/// and logical types reduced to the encoding they ride on.
pub(crate) enum Node {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Fixed(usize),
    Array(usize),
    Map(usize),
    Union(Vec<usize>),
    Record(Vec<(String, usize)>),
    Enum(Vec<String>),
}

struct Compiler<'s> {
    plan: Vec<Node>,
    named: HashMap<Name, &'s Schema>,
    compiled: HashMap<Name, usize>,
}

impl<'s> Compiler<'s> {
    fn new(schema: &'s Schema) -> Result<Self> {
        let resolved = apache_avro::schema::ResolvedSchema::try_from(schema)?;
        Ok(Self {
            plan: Vec::new(),
            named: resolved.get_names().clone(),
            compiled: HashMap::new(),
        })
    }

    fn push(&mut self, node: Node) -> usize {
        self.plan.push(node);
        self.plan.len() - 1
    }

    fn compile(&mut self, schema: &'s Schema, namespace: &Namespace) -> Result<usize> {
        let node = match schema {
            Schema::Null => Node::Null,
            Schema::Boolean => Node::Boolean,
            Schema::Int | Schema::Date | Schema::TimeMillis => Node::Int,
            Schema::Long
            | Schema::TimeMicros
            | Schema::TimestampMillis
            | Schema::TimestampMicros
            | Schema::TimestampNanos
            | Schema::LocalTimestampMillis
            | Schema::LocalTimestampMicros
            | Schema::LocalTimestampNanos => Node::Long,
            Schema::Float => Node::Float,
            Schema::Double => Node::Double,
            Schema::Bytes | Schema::BigDecimal => Node::Bytes,
            Schema::String | Schema::Uuid => Node::String,
            Schema::Duration => Node::Fixed(12),
            Schema::Decimal(decimal) => return self.compile(&decimal.inner, namespace),
            Schema::Array(array) => Node::Array(self.compile(&array.items, namespace)?),
            Schema::Map(map) => Node::Map(self.compile(&map.types, namespace)?),
            Schema::Union(union) => Node::Union(
                union
                    .variants()
                    .iter()
                    .map(|variant| self.compile(variant, namespace))
                    .collect::<Result<_>>()?,
            ),
            Schema::Fixed(fixed) => Node::Fixed(fixed.size),
            Schema::Enum(schema) => Node::Enum(schema.symbols.clone()),
            Schema::Record(record) => {
                let name = record.name.fully_qualified_name(namespace);
                // Reserve the slot first so a recursive reference finds it.
                let id = self.push(Node::Null);
                self.compiled.insert(name.clone(), id);
                let fields = record
                    .fields
                    .iter()
                    .map(|field| {
                        Ok((
                            field.name.clone(),
                            self.compile(&field.schema, &name.namespace)?,
                        ))
                    })
                    .collect::<Result<_>>()?;
                self.plan[id] = Node::Record(fields);
                return Ok(id);
            }
            Schema::Ref { name } => {
                let name = name.fully_qualified_name(namespace);
                if let Some(&id) = self.compiled.get(&name) {
                    return Ok(id);
                }
                let schema = *self
                    .named
                    .get(&name)
                    .with_context(|| format!("unresolved Avro reference {name}"))?;
                let id = self.compile(schema, &name.namespace)?;
                self.compiled.insert(name, id);
                return Ok(id);
            }
        };
        Ok(self.push(node))
    }
}

#[derive(Debug)]
pub(crate) struct DecodeError(String);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DecodeError {}

impl de::Error for DecodeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

impl From<anyhow::Error> for DecodeError {
    fn from(error: anyhow::Error) -> Self {
        Self(format!("{error:#}"))
    }
}

pub(crate) type DecodeResult<T> = std::result::Result<T, DecodeError>;

impl DecodeError {
    #[cold]
    pub(crate) fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

#[cold]
fn unexpected_eof() -> DecodeError {
    DecodeError("unexpected end of Avro data".to_string())
}

#[cold]
fn varint_too_long() -> DecodeError {
    DecodeError("Avro varint is longer than ten bytes".to_string())
}

#[cold]
fn negative_len() -> DecodeError {
    DecodeError("negative Avro length".to_string())
}

#[cold]
fn block_count_overflow() -> DecodeError {
    DecodeError("Avro block count overflows".to_string())
}

#[cold]
pub(crate) fn union_index_out_of_range(index: i64) -> DecodeError {
    DecodeError(format!("Avro union index {index} out of range"))
}

#[cold]
pub(crate) fn enum_index_out_of_range(index: i64) -> DecodeError {
    DecodeError(format!("Avro enum index {index} out of range"))
}

#[inline(always)]
pub(crate) fn take<'de>(input: &mut &'de [u8], len: usize) -> DecodeResult<&'de [u8]> {
    if input.len() < len {
        return Err(unexpected_eof());
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}

#[inline(always)]
pub(crate) fn read_bool(input: &mut &[u8]) -> DecodeResult<bool> {
    match take(input, 1)?[0] {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(DecodeError(format!("invalid Avro boolean {other}"))),
    }
}

#[inline(always)]
pub(crate) fn read_double(input: &mut &[u8]) -> DecodeResult<f64> {
    let bytes: [u8; 8] = take(input, 8)?.try_into().expect("8 bytes");
    Ok(f64::from_le_bytes(bytes))
}

#[inline(always)]
pub(crate) fn read_long(input: &mut &[u8]) -> DecodeResult<i64> {
    let (&first, rest) = input.split_first().ok_or_else(unexpected_eof)?;
    if first & 0x80 == 0 {
        *input = rest;
        return Ok(((first >> 1) as i64) ^ -((first & 1) as i64));
    }
    read_long_multibyte(input, first, rest)
}

fn read_long_multibyte<'a>(
    input: &mut &'a [u8],
    first: u8,
    mut rest: &'a [u8],
) -> DecodeResult<i64> {
    let mut value = u64::from(first & 0x7f);
    let mut shift = 7u32;
    while shift < 64 {
        let (&byte, tail) = rest.split_first().ok_or_else(unexpected_eof)?;
        rest = tail;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            *input = rest;
            return Ok((value >> 1) as i64 ^ -((value & 1) as i64));
        }
        shift += 7;
    }
    Err(varint_too_long())
}

#[inline(always)]
pub(crate) fn skip_varint(input: &mut &[u8]) -> DecodeResult<()> {
    let (&first, mut rest) = input.split_first().ok_or_else(unexpected_eof)?;
    if first & 0x80 == 0 {
        *input = rest;
        return Ok(());
    }
    for _ in 0..9 {
        let (&byte, tail) = rest.split_first().ok_or_else(unexpected_eof)?;
        rest = tail;
        if byte & 0x80 == 0 {
            *input = rest;
            return Ok(());
        }
    }
    Err(varint_too_long())
}

#[inline(always)]
pub(crate) fn read_len(input: &mut &[u8]) -> DecodeResult<usize> {
    usize::try_from(read_long(input)?).map_err(|_| negative_len())
}

#[inline(always)]
pub(crate) fn read_bytes<'de>(input: &mut &'de [u8]) -> DecodeResult<&'de [u8]> {
    let len = read_len(input)?;
    take(input, len)
}

#[inline(always)]
pub(crate) fn read_str<'de>(input: &mut &'de [u8]) -> DecodeResult<&'de str> {
    let bytes = read_bytes(input)?;
    std::str::from_utf8(bytes).map_err(|e| DecodeError(format!("invalid UTF-8 in Avro string: {e}")))
}

/// The item count of the next array or map block; a negative count is
/// followed by the block's byte size, which decoding does not need.
#[inline]
pub(crate) fn block_len(input: &mut &[u8]) -> DecodeResult<usize> {
    let count = read_long(input)?;
    if count < 0 {
        read_long(input)?;
    }
    usize::try_from(count.unsigned_abs()).map_err(|_| block_count_overflow())
}

/// Pre-compiled skip instruction for an unused record field, avoiding recursive
/// `skip_node` dispatch for primitives and nullable primitives.
#[derive(Clone, Copy)]
pub(crate) enum SkipOp {
    Null,
    Fixed(usize),
    Varint,
    Bytes,
    NullableVarint { null_idx: i64 },
    NullableFixed { null_idx: i64, size: usize },
    NullableBytes { null_idx: i64 },
    Complex(usize),
}

pub(crate) fn compile_skip(plan: &[Node], node: usize) -> SkipOp {
    match &plan[node] {
        Node::Null => SkipOp::Null,
        Node::Boolean => SkipOp::Fixed(1),
        Node::Float => SkipOp::Fixed(4),
        Node::Double => SkipOp::Fixed(8),
        Node::Fixed(n) => SkipOp::Fixed(*n),
        Node::Int | Node::Long | Node::Enum(_) => SkipOp::Varint,
        Node::Bytes | Node::String => SkipOp::Bytes,
        Node::Union(branches) if branches.len() == 2 => {
            let (null_idx, other) = if matches!(plan[branches[0]], Node::Null) {
                (0i64, branches[1])
            } else if matches!(plan[branches[1]], Node::Null) {
                (1i64, branches[0])
            } else {
                return SkipOp::Complex(node);
            };
            match &plan[other] {
                Node::Boolean => SkipOp::NullableFixed { null_idx, size: 1 },
                Node::Float => SkipOp::NullableFixed { null_idx, size: 4 },
                Node::Double => SkipOp::NullableFixed { null_idx, size: 8 },
                Node::Fixed(n) => SkipOp::NullableFixed {
                    null_idx,
                    size: *n,
                },
                Node::Int | Node::Long | Node::Enum(_) => SkipOp::NullableVarint { null_idx },
                Node::Bytes | Node::String => SkipOp::NullableBytes { null_idx },
                _ => SkipOp::Complex(node),
            }
        }
        _ => SkipOp::Complex(node),
    }
}

#[inline(always)]
pub(crate) fn skip_op(op: SkipOp, plan: &[Node], input: &mut &[u8]) -> DecodeResult<()> {
    match op {
        SkipOp::Null => Ok(()),
        SkipOp::Fixed(n) => {
            take(input, n)?;
            Ok(())
        }
        SkipOp::Varint => skip_varint(input),
        SkipOp::Bytes => {
            let len = read_len(input)?;
            take(input, len)?;
            Ok(())
        }
        SkipOp::NullableVarint { null_idx } => {
            let idx = read_long(input)?;
            if idx == null_idx {
                Ok(())
            } else if idx == 1 - null_idx {
                skip_varint(input)
            } else {
                Err(union_index_out_of_range(idx))
            }
        }
        SkipOp::NullableFixed { null_idx, size } => {
            let idx = read_long(input)?;
            if idx == null_idx {
                Ok(())
            } else if idx == 1 - null_idx {
                take(input, size)?;
                Ok(())
            } else {
                Err(union_index_out_of_range(idx))
            }
        }
        SkipOp::NullableBytes { null_idx } => {
            let idx = read_long(input)?;
            if idx == null_idx {
                Ok(())
            } else if idx == 1 - null_idx {
                let len = read_len(input)?;
                take(input, len)?;
                Ok(())
            } else {
                Err(union_index_out_of_range(idx))
            }
        }
        SkipOp::Complex(node) => skip_node(plan, node, input),
    }
}

#[inline]
fn union_branch(plan: &[Node], node: usize, input: &mut &[u8]) -> DecodeResult<usize> {
    let Node::Union(branches) = &plan[node] else {
        return Ok(node);
    };
    let index = read_long(input)?;
    usize::try_from(index)
        .ok()
        .and_then(|idx| branches.get(idx).copied())
        .ok_or_else(|| union_index_out_of_range(index))
}

pub(crate) fn skip_node(plan: &[Node], node: usize, input: &mut &[u8]) -> DecodeResult<()> {
    match &plan[node] {
        Node::Null => Ok(()),
        Node::Boolean => {
            take(input, 1)?;
            Ok(())
        }
        Node::Int | Node::Long | Node::Enum(_) => skip_varint(input),
        Node::Float => {
            take(input, 4)?;
            Ok(())
        }
        Node::Double => {
            take(input, 8)?;
            Ok(())
        }
        Node::Bytes | Node::String => {
            let len = read_len(input)?;
            take(input, len)?;
            Ok(())
        }
        Node::Fixed(size) => {
            take(input, *size)?;
            Ok(())
        }
        Node::Union(_) => {
            let branch = union_branch(plan, node, input)?;
            skip_node(plan, branch, input)
        }
        Node::Record(fields) => {
            for &(_, field_node) in fields {
                skip_node(plan, field_node, input)?;
            }
            Ok(())
        }
        Node::Array(item) => loop {
            let count = read_long(input)?;
            if count == 0 {
                return Ok(());
            }
            if count < 0 {
                let byte_size = read_len(input)?;
                take(input, byte_size)?;
            } else {
                for _ in 0..count {
                    skip_node(plan, *item, input)?;
                }
            }
        },
        Node::Map(value) => loop {
            let count = read_long(input)?;
            if count == 0 {
                return Ok(());
            }
            if count < 0 {
                let byte_size = read_len(input)?;
                take(input, byte_size)?;
            } else {
                for _ in 0..count {
                    let key_len = read_len(input)?;
                    take(input, key_len)?;
                    skip_node(plan, *value, input)?;
                }
            }
        },
    }
}

struct Decoder<'a, 'de> {
    plan: &'a [Node],
    node: usize,
    input: &'a mut &'de [u8],
}

impl<'a, 'de> Decoder<'a, 'de> {
    fn at<'b>(&'b mut self, node: usize) -> Decoder<'b, 'de> {
        Decoder {
            plan: self.plan,
            node,
            input: &mut *self.input,
        }
    }
}

impl<'de> de::Deserializer<'de> for Decoder<'_, 'de> {
    type Error = DecodeError;

    fn deserialize_any<V: Visitor<'de>>(mut self, visitor: V) -> DecodeResult<V::Value> {
        let input = &mut *self.input;
        match &self.plan[self.node] {
            Node::Null => visitor.visit_unit(),
            Node::Boolean => match take(input, 1)?[0] {
                0 => visitor.visit_bool(false),
                1 => visitor.visit_bool(true),
                other => Err(DecodeError::custom(format!("invalid Avro boolean {other}"))),
            },
            Node::Int => {
                let value = read_long(input)?;
                visitor.visit_i32(i32::try_from(value).map_err(DecodeError::custom)?)
            }
            Node::Long => visitor.visit_i64(read_long(input)?),
            Node::Float => visitor.visit_f32(f32::from_le_bytes(
                take(input, 4)?.try_into().expect("4 bytes"),
            )),
            Node::Double => visitor.visit_f64(f64::from_le_bytes(
                take(input, 8)?.try_into().expect("8 bytes"),
            )),
            Node::Bytes => visitor.visit_borrowed_bytes(read_bytes(input)?),
            Node::String => visitor.visit_borrowed_str(
                std::str::from_utf8(read_bytes(input)?).map_err(DecodeError::custom)?,
            ),
            Node::Fixed(size) => visitor.visit_borrowed_bytes(take(input, *size)?),
            Node::Enum(symbols) => visitor.visit_str(symbol(symbols, input)?),
            Node::Array(items) => {
                let mut items = Blocks::new(self.plan, *items, input)?;
                let value = visitor.visit_seq(&mut items)?;
                items.finish(value)
            }
            Node::Map(values) => {
                let mut entries = Blocks::new(self.plan, *values, input)?;
                let value = visitor.visit_map(&mut entries)?;
                entries.finish(value)
            }
            Node::Record(fields) => visitor.visit_map(Fields {
                plan: self.plan,
                fields: fields.iter(),
                value: 0,
                input,
            }),
            Node::Union(_) => {
                let branch = union_branch(self.plan, self.node, self.input)?;
                self.at(branch).deserialize_any(visitor)
            }
        }
    }

    fn deserialize_option<V: Visitor<'de>>(mut self, visitor: V) -> DecodeResult<V::Value> {
        let branch = union_branch(self.plan, self.node, self.input)?;
        match self.plan[branch] {
            Node::Null => visitor.visit_none(),
            _ => visitor.visit_some(self.at(branch)),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> DecodeResult<V::Value> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        mut self,
        _name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> DecodeResult<V::Value> {
        match &self.plan[self.node] {
            Node::Enum(symbols) => {
                visitor.visit_enum(symbol(symbols, self.input)?.into_deserializer())
            }
            Node::String => visitor.visit_enum(
                std::str::from_utf8(read_bytes(self.input)?)
                    .map_err(DecodeError::custom)?
                    .into_deserializer(),
            ),
            Node::Union(branches) => {
                let index = read_long(self.input)?;
                let (variant, branch) = usize::try_from(index)
                    .ok()
                    .and_then(|index| Some((*variants.get(index)?, *branches.get(index)?)))
                    .ok_or_else(|| {
                        DecodeError(format!(
                            "Avro union index {index} has no variant among {variants:?}"
                        ))
                    })?;
                visitor.visit_enum(Variant {
                    name: variant,
                    content: self.at(branch),
                })
            }
            _ => Err(DecodeError::custom("expected an Avro enum or union")),
        }
    }

    #[inline]
    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> DecodeResult<V::Value> {
        skip_node(self.plan, self.node, self.input)?;
        visitor.visit_unit()
    }

    #[inline]
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> DecodeResult<V::Value> {
        if matches!(self.plan[self.node], Node::Long) {
            return visitor.visit_i64(read_long(self.input)?);
        }
        self.deserialize_any(visitor)
    }

    #[inline]
    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> DecodeResult<V::Value> {
        if matches!(self.plan[self.node], Node::Double) {
            return visitor.visit_f64(f64::from_le_bytes(
                take(self.input, 8)?.try_into().expect("8 bytes"),
            ));
        }
        self.deserialize_any(visitor)
    }

    #[inline]
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> DecodeResult<V::Value> {
        match &self.plan[self.node] {
            Node::Bytes => visitor.visit_borrowed_bytes(read_bytes(self.input)?),
            Node::Fixed(size) => visitor.visit_borrowed_bytes(take(self.input, *size)?),
            _ => self.deserialize_any(visitor),
        }
    }

    #[inline]
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> DecodeResult<V::Value> {
        match &self.plan[self.node] {
            Node::String => visitor.visit_borrowed_str(
                std::str::from_utf8(read_bytes(self.input)?).map_err(DecodeError::custom)?,
            ),
            Node::Enum(symbols) => visitor.visit_str(symbol(symbols, self.input)?),
            _ => self.deserialize_any(visitor),
        }
    }

    #[inline]
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> DecodeResult<V::Value> {
        self.deserialize_str(visitor)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i128 u8 u16 u32 u64 u128 f32 char
        byte_buf unit unit_struct seq tuple tuple_struct map struct
        identifier
    }
}

#[inline]
fn symbol<'s>(symbols: &'s [String], input: &mut &[u8]) -> DecodeResult<&'s str> {
    let index = read_long(input)?;
    usize::try_from(index)
        .ok()
        .and_then(|idx| symbols.get(idx))
        .map(String::as_str)
        .ok_or_else(|| enum_index_out_of_range(index))
}

/// A record's fields, in writer order, keyed by name.
struct Fields<'a, 'de> {
    plan: &'a [Node],
    fields: std::slice::Iter<'a, (String, usize)>,
    value: usize,
    input: &'a mut &'de [u8],
}

impl<'de> de::MapAccess<'de> for Fields<'_, 'de> {
    type Error = DecodeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> DecodeResult<Option<K::Value>> {
        let Some((name, node)) = self.fields.next() else {
            return Ok(None);
        };
        self.value = *node;
        let name: StrDeserializer<'_, DecodeError> = name.as_str().into_deserializer();
        seed.deserialize(name).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> DecodeResult<V::Value> {
        seed.deserialize(Decoder {
            plan: self.plan,
            node: self.value,
            input: &mut *self.input,
        })
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.fields.len())
    }
}

/// An array's items or a map's entries, read block by block.
struct Blocks<'a, 'de> {
    plan: &'a [Node],
    node: usize,
    remaining: usize,
    done: bool,
    input: &'a mut &'de [u8],
}

impl<'a, 'de> Blocks<'a, 'de> {
    #[inline]
    fn new(plan: &'a [Node], node: usize, input: &'a mut &'de [u8]) -> DecodeResult<Self> {
        let remaining = block_len(input)?;
        Ok(Self {
            plan,
            node,
            remaining,
            done: remaining == 0,
            input,
        })
    }

    /// Whether another item follows, reading the next block's count once the
    /// current block runs out. A zero count ends the array or map.
    #[inline]
    fn has_next(&mut self) -> DecodeResult<bool> {
        if self.done {
            return Ok(false);
        }
        if self.remaining == 0 {
            self.remaining = block_len(self.input)?;
            if self.remaining == 0 {
                self.done = true;
                return Ok(false);
            }
        }
        self.remaining -= 1;
        Ok(true)
    }

    /// The bytes after an array or map are only in place once every item has
    /// been read, so a visitor that stops early is an error.
    fn finish<T>(&self, value: T) -> DecodeResult<T> {
        if self.done {
            Ok(value)
        } else {
            Err(DecodeError::custom(
                "Avro array or map was not read to its end",
            ))
        }
    }

    fn decoder(&mut self) -> Decoder<'_, 'de> {
        Decoder {
            plan: self.plan,
            node: self.node,
            input: &mut *self.input,
        }
    }
}

impl<'de> de::SeqAccess<'de> for Blocks<'_, 'de> {
    type Error = DecodeError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> DecodeResult<Option<T::Value>> {
        if !self.has_next()? {
            return Ok(None);
        }
        seed.deserialize(self.decoder()).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.remaining)
    }
}

impl<'de> de::MapAccess<'de> for Blocks<'_, 'de> {
    type Error = DecodeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> DecodeResult<Option<K::Value>> {
        if !self.has_next()? {
            return Ok(None);
        }
        let key = std::str::from_utf8(read_bytes(self.input)?).map_err(DecodeError::custom)?;
        let key: de::value::BorrowedStrDeserializer<'de, DecodeError> =
            de::value::BorrowedStrDeserializer::new(key);
        seed.deserialize(key).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> DecodeResult<V::Value> {
        seed.deserialize(self.decoder())
    }
}

/// The variant a union's index names, holding that branch's content.
struct Variant<'a, 'de> {
    name: &'static str,
    content: Decoder<'a, 'de>,
}

impl<'a, 'de> de::EnumAccess<'de> for Variant<'a, 'de> {
    type Error = DecodeError;
    type Variant = Decoder<'a, 'de>;

    fn variant_seed<S: DeserializeSeed<'de>>(
        self,
        seed: S,
    ) -> DecodeResult<(S::Value, Self::Variant)> {
        let name: StrDeserializer<'_, DecodeError> = self.name.into_deserializer();
        Ok((seed.deserialize(name)?, self.content))
    }
}

impl<'de> de::VariantAccess<'de> for Decoder<'_, 'de> {
    type Error = DecodeError;

    fn unit_variant(self) -> DecodeResult<()> {
        de::Deserialize::deserialize(self).map(|_: de::IgnoredAny| ())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> DecodeResult<T::Value> {
        seed.deserialize(self)
    }

    fn tuple_variant<V: Visitor<'de>>(self, _len: usize, visitor: V) -> DecodeResult<V::Value> {
        de::Deserializer::deserialize_any(self, visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> DecodeResult<V::Value> {
        de::Deserializer::deserialize_any(self, visitor)
    }
}

/// Avro bytes, fixed or decimal, as written. Short values -- hashes,
/// addresses, decimals -- are held inline, so a row a reader decodes and then
/// drops, such as one outside the requested window, costs no allocation.
#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Clone)]
pub(crate) struct RawBytes(Stored);

#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Clone)]
enum Stored {
    Inline { len: u8, buf: [u8; INLINE_BYTES] },
    Heap(Vec<u8>),
}

const INLINE_BYTES: usize = 40;

impl RawBytes {
    fn new(bytes: &[u8]) -> Self {
        Self(match u8::try_from(bytes.len()) {
            Ok(len) if bytes.len() <= INLINE_BYTES => {
                let mut buf = [0; INLINE_BYTES];
                buf[..bytes.len()].copy_from_slice(bytes);
                Stored::Inline { len, buf }
            }
            _ => Stored::Heap(bytes.to_vec()),
        })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        match &self.0 {
            Stored::Inline { len, buf } => &buf[..usize::from(*len)],
            Stored::Heap(bytes) => bytes,
        }
    }
}

impl<'de> de::Deserialize<'de> for RawBytes {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BytesVisitor;
        impl Visitor<'_> for BytesVisitor {
            type Value = RawBytes;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("Avro bytes")
            }
            fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<RawBytes, E> {
                Ok(RawBytes::new(bytes))
            }
        }
        deserializer.deserialize_bytes(BytesVisitor)
    }
}

/// An Avro decimal's unscaled value: its two's-complement bytes, converted
/// only when read.
#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(serde::Deserialize)]
#[serde(transparent)]
pub(crate) struct UnscaledDecimal(RawBytes);

impl UnscaledDecimal {
    pub(crate) fn from_bytes(bytes: &[u8]) -> Self {
        Self(RawBytes::new(bytes))
    }

    pub(crate) fn value(&self) -> BigInt {
        BigInt::from_signed_bytes_be(self.0.as_slice())
    }

    /// The value when it fits an `i64`, which most do. Converting it from
    /// there gives exactly what the `BigInt` route gives.
    fn small(&self) -> Option<i64> {
        let bytes = self.0.as_slice();
        if bytes.len() > 8 {
            return None;
        }
        let fill = if bytes.first().is_some_and(|byte| byte & 0x80 != 0) {
            0xff
        } else {
            0
        };
        let mut buf = [fill; 8];
        buf[8 - bytes.len()..].copy_from_slice(bytes);
        Some(i64::from_be_bytes(buf))
    }

    /// The value with `scale` decimal places, as replay prices and sizes it.
    pub(crate) fn scaled(&self, scale: i32) -> Result<f64> {
        match self.small() {
            Some(value) => Ok(value as f64 / 10_f64.powi(scale)),
            None => crate::replay::scaled_decimal_to_f64(&self.value(), scale),
        }
    }

    /// The unscaled value in base 10, as raw amounts are carried.
    pub(crate) fn to_decimal_string(&self) -> String {
        match self.small() {
            Some(value) => value.to_string(),
            None => self.value().to_str_radix(10),
        }
    }
}

#[cfg(test)]
impl From<BigInt> for UnscaledDecimal {
    fn from(value: BigInt) -> Self {
        Self(RawBytes::new(&value.to_signed_bytes_be()))
    }
}

/// Avro bytes or fixed, read as `0x`-prefixed hex when asked.
#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(serde::Deserialize)]
#[serde(transparent)]
pub(crate) struct Hex(RawBytes);

impl Hex {
    pub(crate) fn from_bytes(bytes: &[u8]) -> Self {
        Self(RawBytes::new(bytes))
    }

    /// The bytes as `hex_data` writes them.
    pub(crate) fn to_hex(&self) -> String {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let bytes = self.0.as_slice();
        let mut out = vec![0u8; 2 + 2 * bytes.len()];
        out[0] = b'0';
        out[1] = b'x';
        for (slot, &byte) in out[2..].chunks_exact_mut(2).zip(bytes) {
            slot[0] = DIGITS[usize::from(byte >> 4)];
            slot[1] = DIGITS[usize::from(byte & 0x0f)];
        }
        // SAFETY: `out` contains only ASCII '0', 'x', and lowercase hex digits.
        unsafe { String::from_utf8_unchecked(out) }
    }
}

#[cfg(test)]
#[path = "avro_decode_tests.rs"]
mod tests;
