//! A market's full book read from its on-chain order book object.
//!
//! A book rebuilt from events alone misses every order posted before it
//! started. This module reads the venue snapshot those events build on: every
//! order resting in one market as of one Sui checkpoint, so a book seeded
//! with it and fed the events of the checkpoints after it is complete.
//!
//! # Where the orders live
//!
//! A market is its `clearing_house::ClearingHouse` object, whose last field
//! is an `orderbook::Orderbook { id, counter, best_ask_price, best_bid_price
//! }`. Under that `id`, two dynamic object fields named `keys::AsksMapKey`
//! and `keys::BidsMapKey` each hold an `ordered_map::Map<orderbook::Order>`
//! object: a B+ tree keyed by order ID.
//!
//! The map object is a header (`size`, `root`, `first`, and the tree's fan-out
//! limits). Its nodes are dynamic fields of the map, named by a `u64` node
//! ID:
//!
//! - `Branch { keys: vector<u128>, kids: vector<u64> }`: `kids[i]` holds the
//!   order IDs up to and including `keys[i]`, and the last kid the rest.
//! - `Leaf { keys_vals: vector<Pair { key: u128, val: Order }>, next: u64 }`:
//!   orders in ascending ID, and the ID of the leaf after it, 0 at the end.
//!
//! `root` names a leaf while the map fits in one, and `first` names the leaf
//! with the smallest order ID. An order ID sorts by priority on either side
//! (`events::order_side`), so walking a map in key order yields its orders
//! best first.
//!
//! The layouts were read from the published packages on mainnet. Every
//! decoder consumes its whole payload and fails on leftover bytes.
//!
//! # One state, checked
//!
//! Every read names the same checkpoint (`monte_venues::sui::chain::objects`), so the
//! header, both maps, and every node are one state. The walk then checks what
//! the structure itself promises, and refuses the seed otherwise:
//!
//! - no map or node has a version above the clearing house's;
//! - each map yields exactly `size` orders, in strictly ascending ID, within
//!   the bounds its branches state, all on the map's side;
//! - the leaves chain in walk order from `first` to a `next` of 0;
//! - the best price on each side equals the order book's own
//!   `best_ask_price` and `best_bid_price`;
//! - no order ID carries a counter above the last one the order book issued
//!   (`Orderbook::counter`).
//!
//! An order past its expiration time stays in the map until a transaction
//! removes it, and is part of the seed like any other.

use std::collections::{HashMap, HashSet};
use std::fmt;

use monte_core::Side;
use monte_venues::sui::chain::objects::{
    FieldName, ObjectError, ObjectId, ObjectReader, PinnedObject,
};

use super::book::PerpsBook;
use super::events::{MarketId, order_counter, order_price_raw, order_side};
use crate::sui_bcs::{DecodeError, Reader};

const CLEARING_HOUSE_TYPE_PREFIX: &str = "0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7::clearing_house::ClearingHouse<";
const ASKS_MAP_KEY_TYPE: &str =
    "0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7::keys::AsksMapKey";
const BIDS_MAP_KEY_TYPE: &str =
    "0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7::keys::BidsMapKey";
/// `AsksMapKey` and `BidsMapKey` are `{ dummy_field: bool }`, always false.
const MAP_KEY_BCS: [u8; 1] = [0];
const MAP_TYPE: &str = "0xf453864f39b7c6122551f665d4fe961b8625853cf89bcae55be4b3b99e848126::ordered_map::Map<0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7::orderbook::Order>";
const BRANCH_TYPE: &str =
    "0xf453864f39b7c6122551f665d4fe961b8625853cf89bcae55be4b3b99e848126::ordered_map::Branch";
const LEAF_TYPE: &str = "0xf453864f39b7c6122551f665d4fe961b8625853cf89bcae55be4b3b99e848126::ordered_map::Leaf<0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7::orderbook::Order>";

/// How many times a seed is read before an inconsistent one is an error.
const READ_ATTEMPTS: u32 = 3;
/// Cap pre-allocation from untrusted GraphQL `MapHeader::size` values.
const MAX_INITIAL_ORDERS_CAPACITY: usize = 1_000_000;

#[derive(Debug)]
pub enum SeedError {
    Read(ObjectError),
    /// An object or node the walk needs does not exist at the checkpoint.
    Missing(String),
    /// An object is not of the type whose layout this module decodes.
    UnexpectedType {
        what: &'static str,
        found: String,
    },
    Decode {
        what: &'static str,
        source: DecodeError,
    },
    /// The parts read do not form one book: a torn read, or a structure this
    /// module does not understand.
    Inconsistent(String),
}

impl fmt::Display for SeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(err) => write!(f, "{err}"),
            Self::Missing(what) => write!(f, "{what} does not exist at the checkpoint"),
            Self::UnexpectedType { what, found } => {
                write!(f, "{what} has unexpected type {found}")
            }
            Self::Decode { what, source } => write!(f, "decoding {what}: {source}"),
            Self::Inconsistent(reason) => write!(f, "inconsistent order book read: {reason}"),
        }
    }
}

impl std::error::Error for SeedError {}

impl From<ObjectError> for SeedError {
    fn from(err: ObjectError) -> Self {
        Self::Read(err)
    }
}

fn decoding(what: &'static str) -> impl Fn(DecodeError) -> SeedError {
    move |source| SeedError::Decode { what, source }
}

fn inconsistent<T>(reason: String) -> Result<T, SeedError> {
    Err(SeedError::Inconsistent(reason))
}

/// The integrator an order was placed through, and its fee rate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntegratorInfo {
    pub integrator_id: u32,
    pub integrator_fee: u32,
}

/// One resting order as the chain holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedOrder {
    pub order_id: u128,
    pub account_id: u64,
    /// The size still resting, raw.
    pub size: u64,
    pub reduce_only: bool,
    pub expiration_timestamp_ms: Option<u64>,
    pub integrator_info: Option<IntegratorInfo>,
    pub client_order_id: Option<u64>,
}

/// The `orderbook::Orderbook` inside a clearing house.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderbookHeader {
    /// The ID that owns the two maps as dynamic object fields.
    pub id: ObjectId,
    /// The last counter issued to an order ID.
    pub counter: u64,
    pub best_ask_price: Option<u64>,
    pub best_bid_price: Option<u64>,
}

/// An `ordered_map::Map` object: the header of one side's tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MapHeader {
    pub id: ObjectId,
    /// How many orders the map holds.
    pub size: u64,
    /// The node the walk starts from: a leaf while the map fits in one.
    pub root: u64,
    /// The leaf with the smallest order ID.
    pub first: u64,
}

/// One node of a map's tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Node {
    Branch { keys: Vec<u128>, kids: Vec<u64> },
    Leaf { orders: Vec<SeedOrder>, next: u64 },
}

/// The fixed-width fields of a clearing house between its ID and its order
/// book, which a seed does not use: `version`, `paused`, `market_params`
/// (`CoreParams`, `FeesParams`, `TwapParams`, `LimitsParams`), and
/// `market_state`.
#[derive(Clone, Copy)]
enum Skipped {
    U8,
    U16,
    U32,
    U64,
    U256,
    OptionU256,
}

const CLEARING_HOUSE_BEFORE_ORDERBOOK: &[(Skipped, usize)] = &[
    // version, paused
    (Skipped::U64, 1),
    (Skipped::U8, 1),
    // CoreParams: storage IDs, source IDs, tolerances, lot and tick size,
    // scaling factor, haircut, margin ratios
    (Skipped::U32, 2),
    (Skipped::U16, 2),
    (Skipped::U64, 4),
    (Skipped::U256, 4),
    // FeesParams, ending in the optional priority taker fee
    (Skipped::U256, 4),
    (Skipped::OptionU256, 1),
    // TwapParams
    (Skipped::U64, 6),
    // LimitsParams
    (Skipped::U256, 1),
    (Skipped::U64, 1),
    (Skipped::U256, 7),
    // MarketState
    (Skipped::U256, 2),
    (Skipped::U64, 1),
    (Skipped::U256, 1),
    (Skipped::U64, 1),
    (Skipped::U256, 1),
    (Skipped::U64, 1),
    (Skipped::U256, 2),
];

fn skip(reader: &mut Reader<'_>, field: Skipped) -> Result<(), DecodeError> {
    match field {
        Skipped::U8 => reader.u8().map(drop),
        Skipped::U16 => {
            reader.u8()?;
            reader.u8().map(drop)
        }
        Skipped::U32 => reader.u32().map(drop),
        Skipped::U64 => reader.u64().map(drop),
        Skipped::U256 => reader.bytes32().map(drop),
        Skipped::OptionU256 => reader.option(Reader::bytes32).map(drop),
    }
}

/// Decodes a `clearing_house::ClearingHouse`'s contents into its object ID
/// and its order book header.
pub fn decode_clearing_house(contents: &[u8]) -> Result<(ObjectId, OrderbookHeader), DecodeError> {
    let mut reader = Reader::new(contents);
    let id = reader.bytes32()?;
    for (field, count) in CLEARING_HOUSE_BEFORE_ORDERBOOK {
        for _ in 0..*count {
            skip(&mut reader, *field)?;
        }
    }
    let orderbook = OrderbookHeader {
        id: reader.bytes32()?,
        counter: reader.u64()?,
        best_ask_price: reader.option(Reader::u64)?,
        best_bid_price: reader.option(Reader::u64)?,
    };
    reader.finish()?;
    Ok((id, orderbook))
}

/// Decodes an `ordered_map::Map` object's contents.
pub fn decode_map(contents: &[u8]) -> Result<MapHeader, DecodeError> {
    let mut reader = Reader::new(contents);
    let header = MapHeader {
        id: reader.bytes32()?,
        size: reader.u64()?,
        // `counter`, the next node ID, comes between `size` and `root`.
        root: {
            reader.u64()?;
            reader.u64()?
        },
        first: reader.u64()?,
    };
    // branch_min, branches_merge_max, branch_max, leaf_min, leaves_merge_max,
    // leaf_max
    for _ in 0..6 {
        reader.u64()?;
    }
    reader.finish()?;
    Ok(header)
}

/// Decodes an `ordered_map::Branch`.
pub fn decode_branch(value: &[u8]) -> Result<Node, DecodeError> {
    let mut reader = Reader::new(value);
    let node = Node::Branch {
        keys: reader.vector(Reader::u128)?,
        kids: reader.vector(Reader::u64)?,
    };
    reader.finish()?;
    Ok(node)
}

fn seed_order(reader: &mut Reader<'_>) -> Result<SeedOrder, DecodeError> {
    Ok(SeedOrder {
        order_id: reader.u128()?,
        account_id: reader.u64()?,
        size: reader.u64()?,
        reduce_only: reader.bool()?,
        expiration_timestamp_ms: reader.option(Reader::u64)?,
        integrator_info: reader.option(|reader| {
            Ok(IntegratorInfo {
                integrator_id: reader.u32()?,
                integrator_fee: reader.u32()?,
            })
        })?,
        client_order_id: reader.option(Reader::u64)?,
    })
}

/// Decodes an `ordered_map::Leaf<orderbook::Order>`.
pub fn decode_leaf(value: &[u8]) -> Result<Node, DecodeError> {
    let mut reader = Reader::new(value);
    let node = Node::Leaf {
        orders: reader.vector(seed_order)?,
        next: reader.u64()?,
    };
    reader.finish()?;
    Ok(node)
}

fn side_name(side: Side) -> &'static str {
    match side {
        Side::Buy => "bids",
        Side::Sell => "asks",
    }
}

/// One map's tree, collected node by node and then read out in order.
///
/// The walk is driven from outside so that it does no I/O: ask [`wanted`]
/// which nodes are still needed, read them, hand each to [`supply`], and
/// repeat until nothing is wanted. Supplying a node again replaces it, so a
/// repeated read changes nothing.
///
/// [`wanted`]: MapWalk::wanted
/// [`supply`]: MapWalk::supply
#[derive(Clone, Debug)]
pub struct MapWalk {
    side: Side,
    map: MapHeader,
    nodes: HashMap<u64, Node>,
    /// An empty map may have no root node at all.
    root_absent: bool,
}

impl MapWalk {
    pub fn new(side: Side, map: MapHeader) -> Self {
        Self {
            side,
            map,
            nodes: HashMap::new(),
            root_absent: false,
        }
    }

    pub fn map(&self) -> &MapHeader {
        &self.map
    }

    /// The nodes the tree refers to that have not been supplied, without
    /// repeats. Empty once the tree is whole.
    pub fn wanted(&self) -> Vec<u64> {
        if self.root_absent {
            return Vec::new();
        }
        let mut wanted = Vec::new();
        let mut seen = HashSet::new();
        let mut pending = vec![self.map.root];
        while let Some(node_id) = pending.pop() {
            if !seen.insert(node_id) {
                continue;
            }
            match self.nodes.get(&node_id) {
                None => wanted.push(node_id),
                Some(Node::Branch { kids, .. }) => pending.extend(kids.iter().rev()),
                Some(Node::Leaf { .. }) => {}
            }
        }
        wanted
    }

    /// Adds one node, given its dynamic field's value type and bytes.
    pub fn supply(
        &mut self,
        node_id: u64,
        value_type: &str,
        value: &[u8],
    ) -> Result<(), SeedError> {
        let node = match value_type {
            BRANCH_TYPE => decode_branch(value).map_err(decoding("a map branch"))?,
            LEAF_TYPE => decode_leaf(value).map_err(decoding("a map leaf"))?,
            other => {
                return Err(SeedError::UnexpectedType {
                    what: "a map node",
                    found: other.to_owned(),
                });
            }
        };
        self.nodes.insert(node_id, node);
        Ok(())
    }

    /// Records that a wanted node has no dynamic field. Only an empty map's
    /// root may be absent.
    pub fn absent(&mut self, node_id: u64) -> Result<(), SeedError> {
        if node_id == self.map.root && self.map.size == 0 {
            self.root_absent = true;
            return Ok(());
        }
        Err(SeedError::Missing(format!(
            "node {node_id} of the {} map",
            side_name(self.side)
        )))
    }

    /// Appends the leaves under `node_id` to `leaves` in key order, checking
    /// that every order ID lies in `(above, up_to]`.
    fn collect<'a>(
        &'a self,
        node_id: u64,
        above: Option<u128>,
        up_to: Option<u128>,
        depth: usize,
        visited: &mut HashSet<u64>,
        leaves: &mut Vec<(u64, &'a [SeedOrder], u64)>,
    ) -> Result<(), SeedError> {
        const MAX_TREE_DEPTH: usize = 32;
        let side = side_name(self.side);
        if depth > MAX_TREE_DEPTH {
            return inconsistent(format!(
                "{side} tree depth exceeded maximum of {MAX_TREE_DEPTH}"
            ));
        }
        if !visited.insert(node_id) {
            return inconsistent(format!("{side} node {node_id} is reachable twice"));
        }
        match self.nodes.get(&node_id) {
            None => Err(SeedError::Missing(format!(
                "node {node_id} of the {side} map"
            ))),
            Some(Node::Leaf { orders, next }) => {
                for order in orders {
                    let id = order.order_id;
                    if above.is_some_and(|bound| id <= bound)
                        || up_to.is_some_and(|bound| id > bound)
                    {
                        return inconsistent(format!(
                            "{side} leaf {node_id} holds order {id} outside its branch's bounds"
                        ));
                    }
                }
                leaves.push((node_id, orders, *next));
                Ok(())
            }
            Some(Node::Branch { keys, kids }) => {
                if kids.len() != keys.len() + 1 {
                    return inconsistent(format!(
                        "{side} branch {node_id} has {} keys for {} kids",
                        keys.len(),
                        kids.len()
                    ));
                }
                for (index, kid) in kids.iter().enumerate() {
                    let kid_above = match index {
                        0 => above,
                        _ => Some(keys[index - 1]),
                    };
                    let kid_up_to = keys.get(index).copied().or(up_to);
                    self.collect(*kid, kid_above, kid_up_to, depth + 1, visited, leaves)?;
                }
                Ok(())
            }
        }
    }

    /// The map's orders in ascending order ID, which is priority order, once
    /// every node is supplied and the tree is consistent with its header.
    pub fn finish(&self) -> Result<Vec<SeedOrder>, SeedError> {
        let side = side_name(self.side);
        let mut leaves = Vec::new();
        if !self.root_absent {
            self.collect(
                self.map.root,
                None,
                None,
                0,
                &mut HashSet::new(),
                &mut leaves,
            )?;
        }

        if let Some((first, _, _)) = leaves.first()
            && *first != self.map.first
        {
            return inconsistent(format!(
                "the {side} map's first leaf is {}, the walk starts at {first}",
                self.map.first
            ));
        }
        for (index, (leaf_id, _, next)) in leaves.iter().enumerate() {
            let following = leaves.get(index + 1).map_or(0, |(id, _, _)| *id);
            if *next != following {
                return inconsistent(format!(
                    "{side} leaf {leaf_id} links to {next}, the walk continues at {following}"
                ));
            }
        }

        let actual_orders: usize = leaves.iter().map(|(_, orders, _)| orders.len()).sum();
        let initial_capacity = usize::try_from(self.map.size)
            .unwrap_or(MAX_INITIAL_ORDERS_CAPACITY)
            .min(actual_orders)
            .min(MAX_INITIAL_ORDERS_CAPACITY);
        let mut orders: Vec<SeedOrder> = Vec::with_capacity(initial_capacity);
        for order in leaves.iter().flat_map(|(_, orders, _)| orders.iter()) {
            if order_side(order.order_id) != self.side {
                return inconsistent(format!(
                    "order {} is on the other side of the {side} map",
                    order.order_id
                ));
            }
            if orders
                .last()
                .is_some_and(|last| last.order_id >= order.order_id)
            {
                return inconsistent(format!(
                    "{side} order {} does not sort after the one before it",
                    order.order_id
                ));
            }
            orders.push(order.clone());
        }
        if orders.len() as u64 != self.map.size {
            return inconsistent(format!(
                "the {side} map states {} orders, its leaves hold {}",
                self.map.size,
                orders.len()
            ));
        }
        Ok(orders)
    }
}

/// Every order resting in one market as of one Sui checkpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookSeed {
    pub market: MarketId,
    /// The checkpoint the seed is valid at: it includes every transaction up
    /// to and including this checkpoint's, and none after.
    pub checkpoint: u64,
    /// The clearing house's version at the checkpoint.
    pub version: u64,
    /// The last counter the order book had issued to an order ID.
    pub counter: u64,
    /// Asks then bids, each best first: ascending order ID.
    orders: Vec<SeedOrder>,
}

impl BookSeed {
    /// Joins the two sides' orders, each as [`MapWalk::finish`] returns them,
    /// after checking them against the order book header.
    pub fn assemble(
        market: MarketId,
        checkpoint: u64,
        version: u64,
        orderbook: &OrderbookHeader,
        asks: Vec<SeedOrder>,
        bids: Vec<SeedOrder>,
    ) -> Result<Self, SeedError> {
        for (side, orders, stated) in [
            (Side::Sell, &asks, orderbook.best_ask_price),
            (Side::Buy, &bids, orderbook.best_bid_price),
        ] {
            let name = side_name(side);
            let mut previous = None;
            for order in orders {
                if order_side(order.order_id) != side {
                    return inconsistent(format!(
                        "order {} is on the other side of the {name}",
                        order.order_id
                    ));
                }
                if previous.is_some_and(|previous| previous >= order.order_id) {
                    return inconsistent(format!(
                        "{name} order {} does not sort after the one before it",
                        order.order_id
                    ));
                }
                previous = Some(order.order_id);
                if order_counter(order.order_id) > orderbook.counter {
                    return inconsistent(format!(
                        "order {} carries a counter the order book has not issued ({})",
                        order.order_id, orderbook.counter
                    ));
                }
            }
            let best = orders.first().map(|order| order_price_raw(order.order_id));
            if best != stated {
                return inconsistent(format!(
                    "the best of the {name} read is {best:?}, the order book states {stated:?}"
                ));
            }
        }
        let mut orders = asks;
        orders.extend(bids);
        Ok(Self {
            market,
            checkpoint,
            version,
            counter: orderbook.counter,
            orders,
        })
    }

    /// The resting orders, asks then bids, each best first. No order ID
    /// appears twice.
    pub fn orders(&self) -> &[SeedOrder] {
        &self.orders
    }

    /// `(order_id, account_id, size)` per resting order, in the same order.
    pub fn resting(&self) -> impl Iterator<Item = (u128, u64, u64)> + '_ {
        self.orders
            .iter()
            .map(|order| (order.order_id, order.account_id, order.size))
    }

    /// A book holding exactly these orders, ready for the events of the
    /// checkpoints after [`BookSeed::checkpoint`].
    pub fn book(&self) -> PerpsBook {
        let mut book = PerpsBook::new();
        for (order_id, account_id, size) in self.resting() {
            book.seed(order_id, account_id, size);
        }
        book
    }
}

/// Nothing under the clearing house can be newer than it: a write to a map
/// or a node takes the clearing house mutably and gives both one version.
fn check_version(what: &str, version: u64, clearing_house: u64) -> Result<(), SeedError> {
    if version > clearing_house {
        return inconsistent(format!(
            "{what} has version {version}, above the clearing house's {clearing_house}"
        ));
    }
    Ok(())
}

fn map_header(side: Side, object: Option<PinnedObject>) -> Result<(MapHeader, u64), SeedError> {
    let name = side_name(side);
    let object = object.ok_or_else(|| SeedError::Missing(format!("the {name} map")))?;
    if object.type_repr != MAP_TYPE {
        return Err(SeedError::UnexpectedType {
            what: "an order map",
            found: object.type_repr,
        });
    }
    let header = decode_map(&object.contents).map_err(decoding("an order map"))?;
    if header.id != object.id {
        return inconsistent(format!(
            "the {name} map's contents carry another object's ID"
        ));
    }
    Ok((header, object.version))
}

async fn read_side(
    reader: &ObjectReader,
    side: Side,
    map: MapHeader,
    clearing_house_version: u64,
    checkpoint: u64,
) -> Result<Vec<SeedOrder>, SeedError> {
    let mut walk = MapWalk::new(side, map);
    loop {
        let wanted = walk.wanted();
        if wanted.is_empty() {
            return walk.finish();
        }
        let names: Vec<FieldName> = wanted.iter().copied().map(FieldName::u64).collect();
        let fields = reader
            .dynamic_fields_at(&walk.map().id, &names, checkpoint)
            .await?;
        for (node_id, field) in wanted.into_iter().zip(fields) {
            match field {
                None => walk.absent(node_id)?,
                Some(field) => {
                    check_version("a map node", field.version, clearing_house_version)?;
                    walk.supply(node_id, &field.value_type, &field.value)?;
                }
            }
        }
    }
}

async fn read_seed_once(
    reader: &ObjectReader,
    market: MarketId,
    checkpoint: u64,
) -> Result<BookSeed, SeedError> {
    let clearing_house = reader
        .object_at(&market.0, checkpoint)
        .await?
        .ok_or_else(|| SeedError::Missing(format!("market {market}")))?;
    if !clearing_house
        .type_repr
        .starts_with(CLEARING_HOUSE_TYPE_PREFIX)
    {
        return Err(SeedError::UnexpectedType {
            what: "a market",
            found: clearing_house.type_repr,
        });
    }
    let (id, orderbook) =
        decode_clearing_house(&clearing_house.contents).map_err(decoding("a clearing house"))?;
    if id != market.0 {
        return inconsistent(format!(
            "market {market}'s contents carry another object's ID"
        ));
    }

    let names = [
        FieldName::new(ASKS_MAP_KEY_TYPE, MAP_KEY_BCS),
        FieldName::new(BIDS_MAP_KEY_TYPE, MAP_KEY_BCS),
    ];
    let mut maps = reader
        .dynamic_object_fields_at(&orderbook.id, &names, checkpoint)
        .await?
        .into_iter();
    let mut sides = Vec::with_capacity(2);
    for side in [Side::Sell, Side::Buy] {
        let (map, version) = map_header(side, maps.next().flatten())?;
        check_version("an order map", version, clearing_house.version)?;
        sides.push(read_side(reader, side, map, clearing_house.version, checkpoint).await?);
    }
    let bids = sides.pop().expect("two sides were read");
    let asks = sides.pop().expect("two sides were read");
    BookSeed::assemble(
        market,
        checkpoint,
        clearing_house.version,
        &orderbook,
        asks,
        bids,
    )
}

/// Reads every order resting in `market` as of `checkpoint`.
///
/// Every request is pinned to the checkpoint, so the reads cannot interleave
/// with later transactions. A seed that still fails its consistency checks is
/// read again, and is an error if it keeps failing. Read-only: it sends no
/// transaction. One request is in flight at a time.
pub async fn read_seed(
    reader: &ObjectReader,
    market: MarketId,
    checkpoint: u64,
) -> Result<BookSeed, SeedError> {
    let mut attempt = 1;
    loop {
        match read_seed_once(reader, market, checkpoint).await {
            Err(SeedError::Inconsistent(_)) if attempt < READ_ATTEMPTS => attempt += 1,
            result => return result,
        }
    }
}

#[cfg(test)]
#[path = "seed_tests.rs"]
mod tests;
