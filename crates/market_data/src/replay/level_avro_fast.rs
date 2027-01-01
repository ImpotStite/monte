//! Schema-compiled direct Avro decoders for `level_archive` and `binance`.
//!
//! Each file's writer schema is compiled once into a flat list of field ops
//! (with pre-resolved enum symbol tables and skip ops). Rows are then decoded
//! directly from the decompressed Avro block bytes without going through
//! `serde` `deserialize_any`, string field-name matching in `visit_map`, or
//! heap-allocating temporary strings for trade IDs/hashes. Any unrecognized
//! schema layout returns `None` from `compile` and falls back to `serde`.

use super::ArchivedSide;
use super::binance::{
    ArchivedLevel as BinanceLevel, ArchivedLevelChange as BinanceLevelChange,
    ArchivedPayload as BinancePayload, ArchivedRecord as BinanceRecord,
};
use super::level_archive::{
    ArchivedHex40, ArchivedLevel, ArchivedLevelChange, ArchivedPayload, ArchivedRecord,
    ArchivedTradeType, ArchivedUuidU128,
};
use crate::avro_decode::{
    CompiledSchema, DecodeError, DecodeResult, Node, SkipOp, block_len, compile_skip,
    enum_index_out_of_range, read_bool, read_double, read_long, read_str, skip_op,
    union_index_out_of_range,
};

#[derive(Clone, Copy)]
enum NullableKind {
    Direct,
    Union { null_idx: i64 },
}

fn compile_nullable(
    plan: &[Node],
    node: usize,
    check: impl Fn(&Node) -> bool,
) -> Option<NullableKind> {
    if check(&plan[node]) {
        return Some(NullableKind::Direct);
    }
    if let Node::Union(branches) = &plan[node]
        && branches.len() == 2
    {
        if matches!(plan[branches[0]], Node::Null) && check(&plan[branches[1]]) {
            return Some(NullableKind::Union { null_idx: 0 });
        }
        if matches!(plan[branches[1]], Node::Null) && check(&plan[branches[0]]) {
            return Some(NullableKind::Union { null_idx: 1 });
        }
    }
    None
}

#[inline(always)]
fn read_nullable<T>(
    kind: NullableKind,
    input: &mut &[u8],
    read: impl FnOnce(&mut &[u8]) -> DecodeResult<T>,
) -> DecodeResult<Option<T>> {
    match kind {
        NullableKind::Direct => Ok(Some(read(input)?)),
        NullableKind::Union { null_idx } => {
            let idx = read_long(input)?;
            if idx == null_idx {
                Ok(None)
            } else if idx == 1 - null_idx {
                Ok(Some(read(input)?))
            } else {
                Err(union_index_out_of_range(idx))
            }
        }
    }
}

#[derive(Clone)]
struct SideMap(Vec<Option<ArchivedSide>>);

impl SideMap {
    fn compile(plan: &[Node], node: usize) -> Option<Self> {
        let Node::Enum(symbols) = &plan[node] else {
            return None;
        };
        let mapped = symbols
            .iter()
            .map(|s| match s.as_str() {
                "Buy" => Some(ArchivedSide::Buy),
                "Sell" => Some(ArchivedSide::Sell),
                _ => None,
            })
            .collect();
        Some(Self(mapped))
    }

    #[inline(always)]
    fn decode(&self, input: &mut &[u8]) -> DecodeResult<ArchivedSide> {
        let idx = read_long(input)?;
        let Some(entry) = usize::try_from(idx).ok().and_then(|i| self.0.get(i)) else {
            return Err(enum_index_out_of_range(idx));
        };
        entry.ok_or_else(|| DecodeError::new(format!("unsupported side enum index {idx}")))
    }
}

enum LevelFieldOp {
    Price,
    Size,
    Skip(SkipOp),
}

enum LevelPlan {
    DirectPriceSize,
    Fields(Vec<LevelFieldOp>),
}

impl LevelPlan {
    fn compile(plan: &[Node], array_node: usize) -> Option<Self> {
        let Node::Array(item_node) = &plan[array_node] else {
            return None;
        };
        let Node::Record(fields) = &plan[*item_node] else {
            return None;
        };
        if fields.len() == 2
            && fields[0].0 == "price"
            && matches!(plan[fields[0].1], Node::Double)
            && fields[1].0 == "size"
            && matches!(plan[fields[1].1], Node::Double)
        {
            return Some(Self::DirectPriceSize);
        }
        let mut has_price = false;
        let mut has_size = false;
        let mut ops = Vec::with_capacity(fields.len());
        for (name, field_node) in fields {
            match name.as_str() {
                "price" => {
                    if !matches!(plan[*field_node], Node::Double) {
                        return None;
                    }
                    has_price = true;
                    ops.push(LevelFieldOp::Price);
                }
                "size" => {
                    if !matches!(plan[*field_node], Node::Double) {
                        return None;
                    }
                    has_size = true;
                    ops.push(LevelFieldOp::Size);
                }
                _ => ops.push(LevelFieldOp::Skip(compile_skip(plan, *field_node))),
            }
        }
        (has_price && has_size).then_some(Self::Fields(ops))
    }

    #[inline]
    fn decode_vec<L>(
        &self,
        plan: &[Node],
        input: &mut &[u8],
        mut make: impl FnMut(f64, f64) -> L,
    ) -> DecodeResult<Vec<L>> {
        let mut out = Vec::new();
        loop {
            let count = block_len(input)?;
            if count == 0 {
                return Ok(out);
            }
            out.reserve(count.min(input.len() / 16));
            match self {
                Self::DirectPriceSize => {
                    for _ in 0..count {
                        let price = read_double(input)?;
                        let size = read_double(input)?;
                        out.push(make(price, size));
                    }
                }
                Self::Fields(ops) => {
                    for _ in 0..count {
                        let mut price = 0.0;
                        let mut size = 0.0;
                        for op in ops {
                            match op {
                                LevelFieldOp::Price => price = read_double(input)?,
                                LevelFieldOp::Size => size = read_double(input)?,
                                LevelFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                            }
                        }
                        out.push(make(price, size));
                    }
                }
            }
        }
    }
}

enum LevelChangeFieldOp {
    Side(SideMap),
    Price,
    Size,
    Skip(SkipOp),
}

enum LevelChangePlan {
    DirectSidePriceSize(SideMap),
    Fields(Vec<LevelChangeFieldOp>),
}

impl LevelChangePlan {
    fn compile(plan: &[Node], array_node: usize) -> Option<Self> {
        let Node::Array(item_node) = &plan[array_node] else {
            return None;
        };
        let Node::Record(fields) = &plan[*item_node] else {
            return None;
        };
        if fields.len() == 3
            && fields[0].0 == "side"
            && fields[1].0 == "price"
            && matches!(plan[fields[1].1], Node::Double)
            && fields[2].0 == "size"
            && matches!(plan[fields[2].1], Node::Double)
            && let Some(side_map) = SideMap::compile(plan, fields[0].1)
        {
            return Some(Self::DirectSidePriceSize(side_map));
        }
        let mut has_side = false;
        let mut has_price = false;
        let mut has_size = false;
        let mut ops = Vec::with_capacity(fields.len());
        for (name, field_node) in fields {
            match name.as_str() {
                "side" => {
                    has_side = true;
                    ops.push(LevelChangeFieldOp::Side(SideMap::compile(
                        plan,
                        *field_node,
                    )?));
                }
                "price" => {
                    if !matches!(plan[*field_node], Node::Double) {
                        return None;
                    }
                    has_price = true;
                    ops.push(LevelChangeFieldOp::Price);
                }
                "size" => {
                    if !matches!(plan[*field_node], Node::Double) {
                        return None;
                    }
                    has_size = true;
                    ops.push(LevelChangeFieldOp::Size);
                }
                _ => ops.push(LevelChangeFieldOp::Skip(compile_skip(plan, *field_node))),
            }
        }
        (has_side && has_price && has_size).then_some(Self::Fields(ops))
    }

    #[inline]
    fn decode_vec<C>(
        &self,
        plan: &[Node],
        input: &mut &[u8],
        mut make: impl FnMut(ArchivedSide, f64, f64) -> C,
    ) -> DecodeResult<Vec<C>> {
        let mut out = Vec::new();
        loop {
            let count = block_len(input)?;
            if count == 0 {
                return Ok(out);
            }
            out.reserve(count.min(input.len() / 17));
            match self {
                Self::DirectSidePriceSize(side_map) => {
                    for _ in 0..count {
                        let side = side_map.decode(input)?;
                        let price = read_double(input)?;
                        let size = read_double(input)?;
                        out.push(make(side, price, size));
                    }
                }
                Self::Fields(ops) => {
                    for _ in 0..count {
                        let mut side = ArchivedSide::Buy;
                        let mut price = 0.0;
                        let mut size = 0.0;
                        for op in ops {
                            match op {
                                LevelChangeFieldOp::Side(map) => side = map.decode(input)?,
                                LevelChangeFieldOp::Price => price = read_double(input)?,
                                LevelChangeFieldOp::Size => size = read_double(input)?,
                                LevelChangeFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                            }
                        }
                        out.push(make(side, price, size));
                    }
                }
            }
        }
    }
}

enum SnapshotFieldOp {
    Bids(LevelPlan),
    Asks(LevelPlan),
    Skip(SkipOp),
}

fn compile_snapshot_fields(plan: &[Node], node: usize) -> Option<Vec<SnapshotFieldOp>> {
    let Node::Record(fields) = &plan[node] else {
        return None;
    };
    let mut has_bids = false;
    let mut has_asks = false;
    let mut ops = Vec::with_capacity(fields.len());
    for (name, field_node) in fields {
        match name.as_str() {
            "bids" => {
                has_bids = true;
                ops.push(SnapshotFieldOp::Bids(LevelPlan::compile(
                    plan,
                    *field_node,
                )?));
            }
            "asks" => {
                has_asks = true;
                ops.push(SnapshotFieldOp::Asks(LevelPlan::compile(
                    plan,
                    *field_node,
                )?));
            }
            _ => ops.push(SnapshotFieldOp::Skip(compile_skip(plan, *field_node))),
        }
    }
    (has_bids && has_asks).then_some(ops)
}

enum L2FieldOp {
    Changes(LevelChangePlan),
    Skip(SkipOp),
}

fn compile_l2_fields(plan: &[Node], node: usize) -> Option<Vec<L2FieldOp>> {
    let Node::Record(fields) = &plan[node] else {
        return None;
    };
    let mut has_changes = false;
    let mut ops = Vec::with_capacity(fields.len());
    for (name, field_node) in fields {
        match name.as_str() {
            "changes" => {
                has_changes = true;
                ops.push(L2FieldOp::Changes(LevelChangePlan::compile(
                    plan,
                    *field_node,
                )?));
            }
            _ => ops.push(L2FieldOp::Skip(compile_skip(plan, *field_node))),
        }
    }
    has_changes.then_some(ops)
}

fn is_int_or_long(node: &Node) -> bool {
    matches!(node, Node::Int | Node::Long)
}

// ---------------------------------------------------------------------------
// level_archive direct decoder
// ---------------------------------------------------------------------------

enum LevelRootFieldOp {
    BookMode(NullableKind),
    SourceChannel(NullableKind),
    PreviousFinalUpdateId(NullableKind),
    SnapshotKind,
    ReceivedTimestampNs,
    TimestampNs,
    SourceSequence(NullableKind),
    Payload,
    Skip(SkipOp),
}

enum LevelTradeFieldOp {
    Side(SideMap),
    Price,
    Size,
    TradeId(NullableKind),
    GumTransaction,
    Buyer,
    Seller,
    BatchTradeId(NullableKind),
    Maker,
    Taker,
    MakerFee,
    TakerFee,
    ReasonCode,
    BatchStart,
    TradeType(NullableKind),
    TakerOrderId(NullableKind),
    MakerOrderId(NullableKind),
    BlockTrade(NullableKind),
    Rpi(NullableKind),
    Count(NullableKind),
    TxHash(NullableKind),
    IsMakerAsk(NullableKind),
    AskAccountId(NullableKind),
    BidAccountId(NullableKind),
    AskOrderId(NullableKind),
    BidOrderId(NullableKind),
    Skip(SkipOp),
}

pub(super) struct LevelArchivePlan {
    root_fields: Vec<LevelRootFieldOp>,
    snapshot_fields: Vec<SnapshotFieldOp>,
    l2_fields: Vec<L2FieldOp>,
    trade_fields: Vec<LevelTradeFieldOp>,
}

impl LevelArchivePlan {
    pub(super) fn compile(schema: &CompiledSchema) -> Option<Self> {
        let plan = &schema.plan;
        let Node::Record(fields) = &plan[schema.root] else {
            return None;
        };
        let mut has_recv = false;
        let mut has_ts = false;
        let mut payload_node = None;
        let mut root_fields = Vec::with_capacity(fields.len());
        let raw_depths = fields.iter().any(|(name, _)| name == "bookMode");
        for (name, field_node) in fields {
            match name.as_str() {
                "receivedTimestampNs" => {
                    if !is_int_or_long(&plan[*field_node]) {
                        return None;
                    }
                    has_recv = true;
                    root_fields.push(LevelRootFieldOp::ReceivedTimestampNs);
                }
                "timestampNs" => {
                    if !is_int_or_long(&plan[*field_node]) {
                        return None;
                    }
                    has_ts = true;
                    root_fields.push(LevelRootFieldOp::TimestampNs);
                }
                "bookMode" => root_fields.push(LevelRootFieldOp::BookMode(compile_nullable(
                    plan,
                    *field_node,
                    |n| matches!(n, Node::String),
                )?)),
                "sourceChannel" if raw_depths => root_fields.push(LevelRootFieldOp::SourceChannel(
                    compile_nullable(plan, *field_node, |n| matches!(n, Node::String))?,
                )),
                "previousFinalUpdateId" if raw_depths => {
                    root_fields.push(LevelRootFieldOp::PreviousFinalUpdateId(compile_nullable(
                        plan,
                        *field_node,
                        is_int_or_long,
                    )?))
                }
                "snapshotKind" if is_int_or_long(&plan[*field_node]) => {
                    root_fields.push(LevelRootFieldOp::SnapshotKind);
                }
                "sourceSequence" => root_fields.push(LevelRootFieldOp::SourceSequence(
                    compile_nullable(plan, *field_node, is_int_or_long)?,
                )),
                "payload" => {
                    payload_node = Some(*field_node);
                    root_fields.push(LevelRootFieldOp::Payload);
                }
                _ => root_fields.push(LevelRootFieldOp::Skip(compile_skip(plan, *field_node))),
            }
        }
        if !has_recv || !has_ts {
            return None;
        }
        let Node::Union(branches) = &plan[payload_node?] else {
            return None;
        };
        if branches.len() != 3 {
            return None;
        }
        let snapshot_fields = compile_snapshot_fields(plan, branches[0])?;
        let l2_fields = compile_l2_fields(plan, branches[1])?;
        let trade_fields = compile_level_trade_fields(plan, branches[2])?;
        Some(Self {
            root_fields,
            snapshot_fields,
            l2_fields,
            trade_fields,
        })
    }

    pub(super) fn decode(
        &self,
        schema: &CompiledSchema,
        input: &mut &[u8],
    ) -> DecodeResult<ArchivedRecord> {
        let plan = &schema.plan;
        let mut received_timestamp_ns = 0i64;
        let mut timestamp_ns = 0i64;
        let mut book_mode = None;
        let mut source_channel = None;
        let mut previous_final_update_id = None;
        let mut snapshot_kind = 0;
        let mut source_sequence = None;
        let mut payload = None;
        for op in &self.root_fields {
            match op {
                LevelRootFieldOp::ReceivedTimestampNs => received_timestamp_ns = read_long(input)?,
                LevelRootFieldOp::BookMode(k) => {
                    book_mode = read_nullable(*k, input, |i| {
                        serde::Deserialize::deserialize(serde::de::value::StrDeserializer::new(
                            read_str(i)?,
                        ))
                    })?
                }
                LevelRootFieldOp::SourceChannel(k) => {
                    source_channel = read_nullable(*k, input, |i| {
                        Ok(crate::bitget::book::BookChannel::parse(read_str(i)?)?)
                    })?
                }
                LevelRootFieldOp::PreviousFinalUpdateId(k) => {
                    previous_final_update_id = read_nullable(*k, input, read_long)?
                }
                LevelRootFieldOp::SnapshotKind => snapshot_kind = read_long(input)?,
                LevelRootFieldOp::TimestampNs => timestamp_ns = read_long(input)?,
                LevelRootFieldOp::SourceSequence(kind) => {
                    source_sequence = read_nullable(*kind, input, read_long)?;
                }
                LevelRootFieldOp::Payload => payload = Some(self.decode_payload(plan, input)?),
                LevelRootFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
            }
        }
        Ok(ArchivedRecord {
            book_mode,
            source_channel,
            previous_final_update_id,
            snapshot_kind,
            received_timestamp_ns,
            timestamp_ns,
            source_sequence,
            payload: payload.expect("compiled schema has payload field"),
        })
    }

    #[inline]
    fn decode_payload(&self, plan: &[Node], input: &mut &[u8]) -> DecodeResult<ArchivedPayload> {
        match read_long(input)? {
            0 => {
                let mut bids = Vec::new();
                let mut asks = Vec::new();
                for op in &self.snapshot_fields {
                    match op {
                        SnapshotFieldOp::Bids(level_plan) => {
                            bids = level_plan.decode_vec(plan, input, |price, size| {
                                ArchivedLevel { price, size }
                            })?;
                        }
                        SnapshotFieldOp::Asks(level_plan) => {
                            asks = level_plan.decode_vec(plan, input, |price, size| {
                                ArchivedLevel { price, size }
                            })?;
                        }
                        SnapshotFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                    }
                }
                Ok(ArchivedPayload::Snapshot { bids, asks })
            }
            1 => {
                let mut changes = Vec::new();
                for op in &self.l2_fields {
                    match op {
                        L2FieldOp::Changes(change_plan) => {
                            changes =
                                change_plan.decode_vec(plan, input, |side, price, size| {
                                    ArchivedLevelChange { side, price, size }
                                })?;
                        }
                        L2FieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                    }
                }
                Ok(ArchivedPayload::L2Update { changes })
            }
            2 => {
                let mut side = ArchivedSide::Buy;
                let mut price = 0.0;
                let mut size = 0.0;
                let mut trade_id = None;
                let mut buyer = None;
                let mut seller = None;
                let mut maker = None;
                let mut taker = None;
                let mut maker_fee = None;
                let mut taker_fee = None;
                let mut reason_code = None;
                let mut trade_id_core_seq = None;
                let mut batch_start = false;
                let mut trade_type = None;
                let mut taker_order_id = None;
                let mut maker_order_id = None;
                let mut block_trade = None;
                let mut rpi = None;
                let mut count = None;
                let mut tx_hash = None;
                let mut is_maker_ask = None;
                let mut ask_account_id = None;
                let mut bid_account_id = None;
                let mut ask_order_id = None;
                let mut bid_order_id = None;
                for op in &self.trade_fields {
                    match op {
                        LevelTradeFieldOp::Side(map) => side = map.decode(input)?,
                        LevelTradeFieldOp::Price => price = read_double(input)?,
                        LevelTradeFieldOp::Size => size = read_double(input)?,
                        LevelTradeFieldOp::BatchStart => batch_start = read_bool(input)?,
                        LevelTradeFieldOp::BatchTradeId(kind) => {
                            trade_id = read_nullable(*kind, input, |i| {
                                Ok(crate::trade_order::TradeText::from_str_inline(read_str(i)?))
                            })?;
                        }
                        LevelTradeFieldOp::TradeId(kind) => {
                            trade_id_core_seq = read_nullable(*kind, input, |i| {
                                Ok(crate::atlas::parse_trade_core_seq(read_str(i)?))
                            })?
                            .flatten();
                        }
                        LevelTradeFieldOp::GumTransaction => {
                            trade_id = Some(crate::trade_order::TradeText::from_str_inline(
                                read_str(input)?,
                            ));
                        }
                        LevelTradeFieldOp::Buyer => buyer = Some(read_str(input)?.into()),
                        LevelTradeFieldOp::Seller => seller = Some(read_str(input)?.into()),
                        LevelTradeFieldOp::Maker => maker = Some(read_str(input)?.into()),
                        LevelTradeFieldOp::Taker => taker = Some(read_str(input)?.into()),
                        LevelTradeFieldOp::MakerFee => maker_fee = Some(read_double(input)?),
                        LevelTradeFieldOp::TakerFee => taker_fee = Some(read_double(input)?),
                        LevelTradeFieldOp::ReasonCode => reason_code = Some(read_long(input)?),
                        LevelTradeFieldOp::TradeType(kind) => {
                            trade_type = read_nullable(*kind, input, |i| {
                                Ok(ArchivedTradeType::from_str_inline(read_str(i)?))
                            })?;
                        }
                        LevelTradeFieldOp::TakerOrderId(kind) => {
                            taker_order_id = read_nullable(*kind, input, |i| {
                                Ok(ArchivedUuidU128::from_str_inline(read_str(i)?))
                            })?;
                        }
                        LevelTradeFieldOp::MakerOrderId(kind) => {
                            maker_order_id = read_nullable(*kind, input, |i| {
                                Ok(ArchivedUuidU128::from_str_inline(read_str(i)?))
                            })?;
                        }
                        LevelTradeFieldOp::BlockTrade(kind) => {
                            block_trade = read_nullable(*kind, input, read_bool)?;
                        }
                        LevelTradeFieldOp::Rpi(kind) => {
                            rpi = read_nullable(*kind, input, read_bool)?;
                        }
                        LevelTradeFieldOp::Count(kind) => {
                            count = read_nullable(*kind, input, read_long)?;
                        }
                        LevelTradeFieldOp::TxHash(kind) => {
                            tx_hash = read_nullable(*kind, input, |i| {
                                Ok(ArchivedHex40::from_str_inline(read_str(i)?))
                            })?;
                        }
                        LevelTradeFieldOp::IsMakerAsk(kind) => {
                            is_maker_ask = read_nullable(*kind, input, read_bool)?;
                        }
                        LevelTradeFieldOp::AskAccountId(kind) => {
                            ask_account_id = read_nullable(*kind, input, read_long)?;
                        }
                        LevelTradeFieldOp::BidAccountId(kind) => {
                            bid_account_id = read_nullable(*kind, input, read_long)?;
                        }
                        LevelTradeFieldOp::AskOrderId(kind) => {
                            ask_order_id = read_nullable(*kind, input, read_long)?;
                        }
                        LevelTradeFieldOp::BidOrderId(kind) => {
                            bid_order_id = read_nullable(*kind, input, read_long)?;
                        }
                        LevelTradeFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                    }
                }
                Ok(ArchivedPayload::Trade {
                    side,
                    price,
                    size,
                    trade_id,
                    trade_id_core_seq,
                    buyer,
                    seller,
                    maker,
                    taker,
                    maker_fee,
                    taker_fee,
                    reason_code,
                    batch_start,
                    trade_type,
                    taker_order_id,
                    maker_order_id,
                    block_trade,
                    rpi,
                    count,
                    tx_hash,
                    is_maker_ask,
                    ask_account_id,
                    bid_account_id,
                    ask_order_id,
                    bid_order_id,
                })
            }
            other => Err(union_index_out_of_range(other)),
        }
    }
}

fn compile_level_trade_fields(plan: &[Node], node: usize) -> Option<Vec<LevelTradeFieldOp>> {
    let Node::Record(fields) = &plan[node] else {
        return None;
    };
    let mut has_side = false;
    let mut has_price = false;
    let mut has_size = false;
    // Only Gum needs the full transaction string. Other level archives
    // continue parsing ATLAS sequence IDs in place without allocating.
    let gum = ["buyer", "seller"].iter().all(|key| {
        fields
            .iter()
            .any(|(name, node)| name == *key && matches!(plan[*node], Node::String))
    });
    let bulk = ["maker", "taker"].iter().all(|key| {
        fields
            .iter()
            .any(|(name, node)| name == *key && matches!(plan[*node], Node::String))
    });
    let mut ops = Vec::with_capacity(fields.len());
    for (name, field_node) in fields {
        match name.as_str() {
            "side" => {
                has_side = true;
                ops.push(LevelTradeFieldOp::Side(SideMap::compile(
                    plan,
                    *field_node,
                )?));
            }
            "price" => {
                if !matches!(plan[*field_node], Node::Double) {
                    return None;
                }
                has_price = true;
                ops.push(LevelTradeFieldOp::Price);
            }
            "size" => {
                if !matches!(plan[*field_node], Node::Double) {
                    return None;
                }
                has_size = true;
                ops.push(LevelTradeFieldOp::Size);
            }
            "batchStart" if matches!(plan[*field_node], Node::Boolean) => {
                ops.push(LevelTradeFieldOp::BatchStart)
            }
            "tradeId" if gum && matches!(plan[*field_node], Node::String) => {
                ops.push(LevelTradeFieldOp::GumTransaction)
            }
            "buyer" if gum => ops.push(LevelTradeFieldOp::Buyer),
            "seller" if gum => ops.push(LevelTradeFieldOp::Seller),
            "tradeId" if fields.iter().any(|(name, _)| name == "batchStart") => ops.push(
                LevelTradeFieldOp::BatchTradeId(compile_nullable(plan, *field_node, |n| {
                    matches!(n, Node::String)
                })?),
            ),
            "maker" if bulk => ops.push(LevelTradeFieldOp::Maker),
            "taker" if bulk => ops.push(LevelTradeFieldOp::Taker),
            "makerFee" if bulk && matches!(plan[*field_node], Node::Double) => {
                ops.push(LevelTradeFieldOp::MakerFee)
            }
            "takerFee" if bulk && matches!(plan[*field_node], Node::Double) => {
                ops.push(LevelTradeFieldOp::TakerFee)
            }
            "reasonCode" if bulk && is_int_or_long(&plan[*field_node]) => {
                ops.push(LevelTradeFieldOp::ReasonCode)
            }
            "tradeId" => ops.push(LevelTradeFieldOp::TradeId(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::String),
            )?)),
            "tradeType" => ops.push(LevelTradeFieldOp::TradeType(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::String),
            )?)),
            "takerOrderId" => ops.push(LevelTradeFieldOp::TakerOrderId(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::String),
            )?)),
            "makerOrderId" => ops.push(LevelTradeFieldOp::MakerOrderId(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::String),
            )?)),
            "blockTrade" | "isBlockTrade" => ops.push(LevelTradeFieldOp::BlockTrade(
                compile_nullable(plan, *field_node, |n| matches!(n, Node::Boolean))?,
            )),
            "rpi" => ops.push(LevelTradeFieldOp::Rpi(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::Boolean),
            )?)),
            "count" => ops.push(LevelTradeFieldOp::Count(compile_nullable(
                plan,
                *field_node,
                is_int_or_long,
            )?)),
            "txHash" => ops.push(LevelTradeFieldOp::TxHash(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::String),
            )?)),
            "isMakerAsk" => ops.push(LevelTradeFieldOp::IsMakerAsk(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::Boolean),
            )?)),
            "askAccountId" => ops.push(LevelTradeFieldOp::AskAccountId(compile_nullable(
                plan,
                *field_node,
                is_int_or_long,
            )?)),
            "bidAccountId" => ops.push(LevelTradeFieldOp::BidAccountId(compile_nullable(
                plan,
                *field_node,
                is_int_or_long,
            )?)),
            "askOrderId" => ops.push(LevelTradeFieldOp::AskOrderId(compile_nullable(
                plan,
                *field_node,
                is_int_or_long,
            )?)),
            "bidOrderId" => ops.push(LevelTradeFieldOp::BidOrderId(compile_nullable(
                plan,
                *field_node,
                is_int_or_long,
            )?)),
            _ => ops.push(LevelTradeFieldOp::Skip(compile_skip(plan, *field_node))),
        }
    }
    (has_side && has_price && has_size).then_some(ops)
}

// ---------------------------------------------------------------------------
// binance direct decoder
// ---------------------------------------------------------------------------

enum BinanceRootFieldOp {
    ReceivedTimestampNs,
    TimestampNs,
    SourceSequence(NullableKind),
    PreviousFinalUpdateId(NullableKind),
    FastDepth(NullableKind),
    Payload,
    Skip(SkipOp),
}

enum BinanceTradeFieldOp {
    Side(SideMap),
    Price,
    Size,
    BuyerIsMaker(NullableKind),
    TradeType(NullableKind),
    Skip(SkipOp),
}

enum BinanceBboFieldOp {
    BidPrice,
    BidSize,
    AskPrice,
    AskSize,
    Skip(SkipOp),
}

pub(super) struct BinancePlan {
    root_fields: Vec<BinanceRootFieldOp>,
    snapshot_fields: Vec<SnapshotFieldOp>,
    l2_fields: Vec<L2FieldOp>,
    trade_fields: Vec<BinanceTradeFieldOp>,
    bbo_fields: Option<Vec<BinanceBboFieldOp>>,
}

impl BinancePlan {
    pub(super) fn compile(schema: &CompiledSchema) -> Option<Self> {
        let plan = &schema.plan;
        let Node::Record(fields) = &plan[schema.root] else {
            return None;
        };
        let mut has_recv = false;
        let mut has_ts = false;
        let mut payload_node = None;
        let mut root_fields = Vec::with_capacity(fields.len());
        for (name, field_node) in fields {
            match name.as_str() {
                "receivedTimestampNs" => {
                    if !is_int_or_long(&plan[*field_node]) {
                        return None;
                    }
                    has_recv = true;
                    root_fields.push(BinanceRootFieldOp::ReceivedTimestampNs);
                }
                "timestampNs" => {
                    if !is_int_or_long(&plan[*field_node]) {
                        return None;
                    }
                    has_ts = true;
                    root_fields.push(BinanceRootFieldOp::TimestampNs);
                }
                "sourceSequence" => root_fields.push(BinanceRootFieldOp::SourceSequence(
                    compile_nullable(plan, *field_node, is_int_or_long)?,
                )),
                "previousFinalUpdateId" => {
                    root_fields.push(BinanceRootFieldOp::PreviousFinalUpdateId(compile_nullable(
                        plan,
                        *field_node,
                        is_int_or_long,
                    )?))
                }
                "fastDepth" => root_fields.push(BinanceRootFieldOp::FastDepth(compile_nullable(
                    plan,
                    *field_node,
                    |n| matches!(n, Node::Boolean),
                )?)),
                "payload" => {
                    payload_node = Some(*field_node);
                    root_fields.push(BinanceRootFieldOp::Payload);
                }
                _ => root_fields.push(BinanceRootFieldOp::Skip(compile_skip(plan, *field_node))),
            }
        }
        if !has_recv || !has_ts {
            return None;
        }
        let Node::Union(branches) = &plan[payload_node?] else {
            return None;
        };
        if branches.len() != 3 && branches.len() != 4 {
            return None;
        }
        let snapshot_fields = compile_snapshot_fields(plan, branches[0])?;
        let l2_fields = compile_l2_fields(plan, branches[1])?;
        let trade_fields = compile_binance_trade_fields(plan, branches[2])?;
        let bbo_fields = if branches.len() == 4 {
            Some(compile_binance_bbo_fields(plan, branches[3])?)
        } else {
            None
        };
        Some(Self {
            root_fields,
            snapshot_fields,
            l2_fields,
            trade_fields,
            bbo_fields,
        })
    }

    pub(super) fn decode(
        &self,
        schema: &CompiledSchema,
        input: &mut &[u8],
    ) -> DecodeResult<BinanceRecord> {
        let plan = &schema.plan;
        let mut received_timestamp_ns = 0i64;
        let mut timestamp_ns = 0i64;
        let mut source_sequence = None;
        let mut previous_final_update_id = None;
        let mut fast_depth = None;
        let mut payload = None;
        for op in &self.root_fields {
            match op {
                BinanceRootFieldOp::ReceivedTimestampNs => {
                    received_timestamp_ns = read_long(input)?
                }
                BinanceRootFieldOp::TimestampNs => timestamp_ns = read_long(input)?,
                BinanceRootFieldOp::SourceSequence(kind) => {
                    source_sequence = read_nullable(*kind, input, read_long)?;
                }
                BinanceRootFieldOp::PreviousFinalUpdateId(kind) => {
                    previous_final_update_id = read_nullable(*kind, input, read_long)?;
                }
                BinanceRootFieldOp::FastDepth(kind) => {
                    fast_depth = read_nullable(*kind, input, read_bool)?;
                }
                BinanceRootFieldOp::Payload => payload = Some(self.decode_payload(plan, input)?),
                BinanceRootFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
            }
        }
        Ok(BinanceRecord {
            received_timestamp_ns,
            timestamp_ns,
            source_sequence,
            previous_final_update_id,
            fast_depth,
            payload: payload.expect("compiled schema has payload field"),
        })
    }

    #[inline]
    fn decode_payload(&self, plan: &[Node], input: &mut &[u8]) -> DecodeResult<BinancePayload> {
        match read_long(input)? {
            0 => {
                let mut bids = Vec::new();
                let mut asks = Vec::new();
                for op in &self.snapshot_fields {
                    match op {
                        SnapshotFieldOp::Bids(level_plan) => {
                            bids = level_plan.decode_vec(plan, input, |price, size| {
                                BinanceLevel { price, size }
                            })?;
                        }
                        SnapshotFieldOp::Asks(level_plan) => {
                            asks = level_plan.decode_vec(plan, input, |price, size| {
                                BinanceLevel { price, size }
                            })?;
                        }
                        SnapshotFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                    }
                }
                Ok(BinancePayload::Snapshot { bids, asks })
            }
            1 => {
                let mut changes = Vec::new();
                for op in &self.l2_fields {
                    match op {
                        L2FieldOp::Changes(change_plan) => {
                            changes =
                                change_plan.decode_vec(plan, input, |side, price, size| {
                                    BinanceLevelChange { side, price, size }
                                })?;
                        }
                        L2FieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                    }
                }
                Ok(BinancePayload::L2Update { changes })
            }
            2 => {
                let mut side = ArchivedSide::Buy;
                let mut price = 0.0;
                let mut size = 0.0;
                let mut buyer_is_maker = None;
                let mut trade_type = None;
                for op in &self.trade_fields {
                    match op {
                        BinanceTradeFieldOp::Side(map) => side = map.decode(input)?,
                        BinanceTradeFieldOp::Price => price = read_double(input)?,
                        BinanceTradeFieldOp::Size => size = read_double(input)?,
                        BinanceTradeFieldOp::BuyerIsMaker(kind) => {
                            buyer_is_maker = read_nullable(*kind, input, read_bool)?;
                        }
                        BinanceTradeFieldOp::TradeType(kind) => {
                            trade_type = read_nullable(*kind, input, |i| {
                                Ok(ArchivedTradeType::from_str_inline(read_str(i)?))
                            })?;
                        }
                        BinanceTradeFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                    }
                }
                Ok(BinancePayload::Trade {
                    side,
                    price,
                    size,
                    buyer_is_maker,
                    trade_type,
                })
            }
            3 => {
                let Some(bbo_fields) = &self.bbo_fields else {
                    return Err(union_index_out_of_range(3));
                };
                let mut bid_price = 0.0;
                let mut bid_size = 0.0;
                let mut ask_price = 0.0;
                let mut ask_size = 0.0;
                for op in bbo_fields {
                    match op {
                        BinanceBboFieldOp::BidPrice => bid_price = read_double(input)?,
                        BinanceBboFieldOp::BidSize => bid_size = read_double(input)?,
                        BinanceBboFieldOp::AskPrice => ask_price = read_double(input)?,
                        BinanceBboFieldOp::AskSize => ask_size = read_double(input)?,
                        BinanceBboFieldOp::Skip(skip) => skip_op(*skip, plan, input)?,
                    }
                }
                Ok(BinancePayload::Bbo {
                    bid_price,
                    bid_size,
                    ask_price,
                    ask_size,
                })
            }
            other => Err(union_index_out_of_range(other)),
        }
    }
}

fn compile_binance_trade_fields(plan: &[Node], node: usize) -> Option<Vec<BinanceTradeFieldOp>> {
    let Node::Record(fields) = &plan[node] else {
        return None;
    };
    let mut has_side = false;
    let mut has_price = false;
    let mut has_size = false;
    let mut ops = Vec::with_capacity(fields.len());
    for (name, field_node) in fields {
        match name.as_str() {
            "side" => {
                has_side = true;
                ops.push(BinanceTradeFieldOp::Side(SideMap::compile(
                    plan,
                    *field_node,
                )?));
            }
            "price" => {
                if !matches!(plan[*field_node], Node::Double) {
                    return None;
                }
                has_price = true;
                ops.push(BinanceTradeFieldOp::Price);
            }
            "size" => {
                if !matches!(plan[*field_node], Node::Double) {
                    return None;
                }
                has_size = true;
                ops.push(BinanceTradeFieldOp::Size);
            }
            "buyerIsMaker" => ops.push(BinanceTradeFieldOp::BuyerIsMaker(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::Boolean),
            )?)),
            "tradeType" => ops.push(BinanceTradeFieldOp::TradeType(compile_nullable(
                plan,
                *field_node,
                |n| matches!(n, Node::String),
            )?)),
            _ => ops.push(BinanceTradeFieldOp::Skip(compile_skip(plan, *field_node))),
        }
    }
    (has_side && has_price && has_size).then_some(ops)
}

fn compile_binance_bbo_fields(plan: &[Node], node: usize) -> Option<Vec<BinanceBboFieldOp>> {
    let Node::Record(fields) = &plan[node] else {
        return None;
    };
    let mut has_bp = false;
    let mut has_bs = false;
    let mut has_ap = false;
    let mut has_as = false;
    let mut ops = Vec::with_capacity(fields.len());
    for (name, field_node) in fields {
        match name.as_str() {
            "bidPrice" => {
                if !matches!(plan[*field_node], Node::Double) {
                    return None;
                }
                has_bp = true;
                ops.push(BinanceBboFieldOp::BidPrice);
            }
            "bidSize" => {
                if !matches!(plan[*field_node], Node::Double) {
                    return None;
                }
                has_bs = true;
                ops.push(BinanceBboFieldOp::BidSize);
            }
            "askPrice" => {
                if !matches!(plan[*field_node], Node::Double) {
                    return None;
                }
                has_ap = true;
                ops.push(BinanceBboFieldOp::AskPrice);
            }
            "askSize" => {
                if !matches!(plan[*field_node], Node::Double) {
                    return None;
                }
                has_as = true;
                ops.push(BinanceBboFieldOp::AskSize);
            }
            _ => ops.push(BinanceBboFieldOp::Skip(compile_skip(plan, *field_node))),
        }
    }
    (has_bp && has_bs && has_ap && has_as).then_some(ops)
}
