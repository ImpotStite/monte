// A market's card: what it is and how it trades, our orders and fair value
// there, and its book. The book is a level list (asks above, bids below, the
// spread between) or, with the chart open, a fixed price grid whose rows the
// chart beside it uses as its price axis.
//
// Level list rows are keyed by position, not price, and a ladder always has
// the same number of rows: depth bars glide from one update to the next, and
// the page never changes height while a book moves.

import type { ReactNode } from "react";
import { useEffect, useRef, useState } from "react";
import { Grip, Icon, IconButton, NativeSelect, ScrollRow, StatusDot, Tag, cx, useToast, type Reorderable } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { feedProblems } from "../../lib/health.ts";
import { ZOOM_STEPS, gridHeight } from "../../lib/priceGrid.ts";
import { fairValuesFor, now, setCardStrategy, setPref, setZoom, state, ui, useTopics } from "../../lib/store.ts";
import { controlsEnabled } from "../../lib/api.ts";
import { cancellable, cancelManualOrders, manualOrders, tradeBlock, tradeTarget, trading } from "../../lib/clickTrading.ts";
import { ownKey, ownOrdersAt, strategiesOn, type OwnLevel } from "../../lib/ownOrders.ts";
import type { Book, Level } from "../../lib/types.ts";
import { MarketLogo } from "../assets/MarketIdentity.tsx";
import { parseMarket, venueName } from "../../lib/market.ts";
import { MarketCanvas } from "./MarketCanvas.tsx";
import { BookOrders } from "./BookOrders.tsx";
import { GRID_HEADER_PX, PriceLadder, useGrid } from "./PriceLadder.tsx";
import { OwnStacks, midText, spreadTrades, TradeMark, tradesByPrice, vars, type TradeMarkData } from "./marks.tsx";
import { priceToY } from "../../lib/priceGrid.ts";
import { canPopOut, popOutMarket } from "../../app/popout.ts";
import "./books.css";

type Side = "ask" | "bid";

interface RowData {
  level: Level | null;
  depth: number;
  flash: "up" | "down" | null;
}

function Row({ data, side, own, trades, decimals }: {
  data: RowData;
  side: Side;
  own: Map<string, OwnLevel>;
  trades: Map<number, TradeMarkData>;
  decimals: number;
}) {
  const { level, depth, flash } = data;
  if (!level) {
    return <div className={cx("ladder__row", `ladder__row--${side}`, "ladder__row--empty")}><span className="ladder__bar" style={vars({ "--depth": 0 })} /></div>;
  }
  // Orders and trades show at their price whichever side holds it now.
  const mine = [own.get(ownKey("buy", level.price)), own.get(ownKey("sell", level.price))].filter((l): l is OwnLevel => !!l);
  return (
    <div className={cx("ladder__row", `ladder__row--${side}`, mine.some(l => l.count > 0) && "ladder__row--mine")}>
      <span className="ladder__bar" style={vars({ "--depth": depth.toFixed(4) })} />
      <span className="ladder__own"><OwnStacks levels={mine} /></span>
      <span className="ladder__price">{f.price(level.price, decimals)}</span>
      <span className="ladder__size">
        <span key={`${level.price}|${level.quantity}`} className={cx("ladder__qty", flash && `ladder__qty--${flash}`)}>{f.quantity(level.quantity)}</span>
      </span>
      <TradeMark trade={trades.get(Number(level.price))} />
    </div>
  );
}

function Spread({ book, decimals }: { book: Book; decimals: number }) {
  const move = book.previousMid != null && book.mid != null ? Math.sign(book.mid - book.previousMid) : 0;
  return (
    <div className="ladder__spread">
      <span className="ladder__spread-label">Spread <b>{f.bps(book.spread_bps, 1)}</b></span>
      <span className={cx("ladder__mid", move > 0 && "pos", move < 0 && "neg")}>
        {move ? <Icon name={move > 0 ? "arrowUp" : "arrowDown"} size={12} /> : null}
        {midText(book.mid, decimals)}
      </span>
      {/* Trades inside the spread have no level of their own: the backend totals them here. */}
      <TradeMark trade={spreadTrades(book, now())} title="Inside the spread" />
    </div>
  );
}

/** Depth share of each visible level, by its own size. */
function depths(levels: Level[], scale: number): number[] {
  return levels.map(level => Math.min(1, (Number(level.quantity) || 0) / scale));
}

/**
 * Decimals for a book's prices: as many as its tick has, once the tick is
 * known (a 0.01 tick prints 2.50, not 2.5000), else enough for its prices.
 */
export function bookDecimals(book: Book | undefined, tick?: number | null): number {
  if (tick != null && tick > 0) return Math.min(10, Math.max(0, Math.ceil(-Math.log10(tick) - 1e-9)));
  const levels = [...(book?.asks ?? []), ...(book?.bids ?? [])];
  return Math.max(...levels.map(level => f.priceDecimals(level.price)), f.priceDecimals(book?.mid));
}


/** The level list for `instrument`, always `levels` rows on each side. */
export function Ladder({ instrument, levels, strategyId, reference }: { instrument: string; levels: number; strategyId?: string; reference?: boolean }) {
  const previous = useRef(new Map<string, string>());
  const book = state.books.get(instrument);
  const asks = (book?.asks ?? []).slice(0, levels);
  const bids = (book?.bids ?? []).slice(0, levels);
  const all = asks.concat(bids);
  const decimals = bookDecimals(book, state.market.get(instrument)?.tick);
  const scale = Math.max(1e-12, ...all.map(level => Number(level.quantity) || 0));

  const rows = (side: Side, list: Level[]): RowData[] => {
    const shares = depths(list, scale);
    const out: RowData[] = list.map((level, i) => {
      const before = previous.current.get(`${side}|${level.price}`);
      const current = String(level.quantity);
      const flash = before != null && before !== current ? (Number(current) > Number(before) ? "up" : "down") : null;
      return { level, depth: shares[i], flash };
    });
    while (out.length < levels) out.push({ level: null, depth: 0, flash: null });
    return out;
  };
  const askRows = rows("ask", asks).reverse();
  const bidRows = rows("bid", bids);

  // Remember sizes after the render commits, so a double render compares
  // against the same previous book.
  useEffect(() => {
    const next = new Map<string, string>();
    for (const level of asks) next.set(`ask|${level.price}`, String(level.quantity));
    for (const level of bids) next.set(`bid|${level.price}`, String(level.quantity));
    previous.current = next;
  });

  const own = ownOrdersAt(instrument, strategyId);
  const trades = tradesByPrice(book, now());
  const props = { own, trades, decimals };
  // A reference book holds none of our orders: no column waiting for them.
  const noOwn = reference && own.size === 0;
  return (
    <div
      className={cx("ladder", "ladder--motion", noOwn && "ladder--no-own", book?.valid === false && "ladder--invalid")}
      role="group"
      aria-label={`${instrument} book`}
      aria-busy={!book}
    >
      <div className="ladder__head">
        <span className="ladder__own" data-tip="Our orders at the price: remaining / filled; C is a cancel not yet acknowledged">Ours</span>
        <span className="ladder__price">Price</span>
        <span className="ladder__size">Size</span>
        <span className="ladder__trade" data-tip="Market trades at the price in the last 3 s, by aggressor: buys blue, sells orange">Trades</span>
      </div>
      {askRows.map((row, i) => <Row key={`a${i}`} data={row} side="ask" {...props} />)}
      {book ? <Spread book={book} decimals={decimals} /> : <div className="ladder__spread ladder__spread--waiting"><StatusDot tone="accent" pulse />Waiting for book…</div>}
      {bidRows.map((row, i) => <Row key={`b${i}`} data={row} side="bid" {...props} />)}
    </div>
  );
}

/** The strategy a card shows: the page's, the one picked, the only one trading here, or every one. */
export function cardStrategy(instrument: string, fixed?: string): string | undefined {
  if (fixed) return fixed;
  const on = strategiesOn(instrument);
  const picked = ui.cardStrategy.get(instrument);
  if (picked && on.some(s => s.strategy_id === picked)) return picked;
  return on.length === 1 ? on[0].strategy_id : undefined;
}

/** One tag per distinct fair value and how far it is from the mid; the actors holding it in its tip. */
function fairTags(instrument: string, book?: Book, strategyId?: string): ReactNode[] {
  const fair = new Map<string, { value: number; who: string[] }>();
  const decimals = bookDecimals(book, state.market.get(instrument)?.tick);
  for (const item of fairValuesFor(instrument, strategyId)) {
    const label = f.price(item.value, decimals);
    const entry = fair.get(label) ?? { value: item.value, who: [] };
    entry.who.push(strategyId ? item.actor : `${f.strategyName(item.strategy)} · ${item.actor}`);
    fair.set(label, entry);
  }
  return Array.from(fair, ([label, item]) => {
    const offset = book?.mid ? ((item.value - book.mid) / book.mid) * 1e4 : null;
    return (
      <Tag key={label} dot="accent" title={`${item.who.join(", ")} fair value${offset != null ? `, ${f.signed(offset, 1)} bps from the mid` : ""}`}>
        FV {label}
        {offset != null ? <em className="fv-offset">{f.signed(offset, 1)}</em> : null}
      </Tag>
    );
  });
}

function FairTags({ instrument, book, strategyId }: { instrument: string; book?: Book; strategyId?: string }) {
  return <ScrollRow className="ladder-card__ours" data-selectable>{fairTags(instrument, book, strategyId)}</ScrollRow>;
}

/** Per side, our open orders and what remains of them; fair values; our position here. */
function OursLine({ instrument, book, strategyId }: { instrument: string; book?: Book; strategyId?: string }) {
  let bidCount = 0, bidQty = 0, askCount = 0, askQty = 0;
  for (const level of ownOrdersAt(instrument, strategyId).values()) {
    if (level.side === "buy") { bidCount += level.count; bidQty += level.remaining; }
    else { askCount += level.count; askQty += level.remaining; }
  }
  const fair = fairTags(instrument, book, strategyId);
  const strategy = strategyId ? state.strategies.get(strategyId) : undefined;
  const position = strategy?.positions?.find(p => p.instrument === instrument);
  const held = position ? Number(position.position) : null;
  const traded = held != null;
  const tip = "Open orders: count and remaining quantity, including those sent and not yet acknowledged and pending cancels";
  if (!bidCount && !askCount && !traded && fair.length === 0) return null;
  return (
    <ScrollRow className="ladder-card__ours" data-selectable>
      {/* What is held and what it is worth first: past the card's width the rest scrolls. */}
      {held != null && Number.isFinite(held) ? (
        <Tag title={`${f.strategyName(strategyId!)} position on this instrument: ${f.quantity(held)}`}>Pos {held > 0 ? "+" : ""}{f.compact(held)}</Tag>
      ) : null}
      {fair}
      {/* A reference book has none of ours: "0 bid · 0" there is noise. */}
      {bidCount || askCount || traded ? (
        <>
          <Tag dot={bidCount ? "bid" : "muted"} title={`${tip} (bids)`}>{bidCount} bid · {f.compact(bidQty)}</Tag>
          <Tag dot={askCount ? "ask" : "muted"} title={`${tip} (asks)`}>{askCount} ask · {f.compact(askQty)}</Tag>
        </>
      ) : null}
    </ScrollRow>
  );
}

function StrategyPicker({ instrument }: { instrument: string }) {
  const on = strategiesOn(instrument);
  if (on.length <= 1) return null;
  const chosen = cardStrategy(instrument) ?? "";
  return (
    // Inside a draggable card: a press here must not start a drag.
    <span className="ladder-card__picker" onPointerDown={event => event.stopPropagation()}>
      <NativeSelect
        label={`Strategy shown on ${instrument}`}
        tip="Whose orders, fair value and fills to show"
        value={chosen}
        onChange={value => setCardStrategy(instrument, value || null)}
        options={[{ value: "", label: "All strategies" }, ...on.map(s => ({ value: s.strategy_id, label: f.strategyName(s.strategy_id) }))]}
      />
    </span>
  );
}

/** The row heights of the one-tick steps, from the tallest. */
const ROW_SIZE = ["L", "M", "S", "XS"];

function ZoomControls({ instrument, step, manual, held, guessed, onRecenter }: {
  instrument: string; step: number; manual: boolean; held: boolean; guessed: boolean; onRecenter: () => void;
}) {
  const zoom = ZOOM_STEPS[step];
  const stop = { onPointerDown: (event: { stopPropagation: () => void }) => event.stopPropagation() };
  return (
    <span className="ladder-card__zoom" role="group" aria-label="Rows">
      <IconButton icon="minus" size="sm" variant="ghost" label="Show more prices" disabled={step >= ZOOM_STEPS.length - 1} onClick={() => setZoom(instrument, step + 1)} {...stop} />
      <button
        type="button"
        className={cx("ladder-card__zoom-label", !manual && "is-auto")}
        data-tip={(manual
          ? `${zoom.rowPx} px rows. Set by hand: click to choose automatically again`
          : held
            ? `${zoom.rowPx} px rows, held while click trading is armed so prices stay under the pointer`
            : `${zoom.rowPx} px rows, chosen to show at least four levels a side`)
          + (guessed ? "\nThe book has shown one price only: its tick is guessed from how the price is written" : "")}
        disabled={!manual}
        onClick={() => setZoom(instrument, null)}
        {...stop}
      >
        {/* What a row holds, and how tall, so each step of − and + shows a change. */}
        {zoom.group > 1 ? `${f.compact(zoom.group)} ticks` : `1 tick · ${ROW_SIZE[step] ?? ""}`}{manual ? "" : held ? " · held" : " · auto"}
      </button>
      <IconButton icon="plus" size="sm" variant="ghost" label="Show fewer prices, larger" disabled={step <= 0} onClick={() => setZoom(instrument, step - 1)} {...stop} />
      <IconButton icon="target" size="sm" variant="ghost" label="Centre on the touch" onClick={onRecenter} {...stop} />
    </span>
  );
}

function GridBody({ instrument, levels, strategyId, traded }: { instrument: string; levels: number; strategyId?: string; traded?: boolean }) {
  const book = state.books.get(instrument);
  const height = gridHeight(levels);
  const { grid, step, manual, held, guessed, recenter } = useGrid(instrument, book, height);
  const decimals = bookDecimals(book, state.market.get(instrument)?.tick);
  const entry = state.market.get(instrument);
  return (
    <>
      <div className="ladder-card__tools">
        {grid ? <ZoomControls instrument={instrument} step={step} manual={manual} held={held} guessed={guessed} onRecenter={recenter} /> : null}
        {grid ? <TradeTools instrument={instrument} strategyId={strategyId} book={book} group={grid.group} /> : null}
      </div>
      <div className="ladder-split">
        <MarketCanvas
          className="market-canvas market-canvas--aligned"
          label={`${instrument}: best bid and ask${strategyId ? ", fair value" : ""}, our orders and fills over time, on the ladder's prices`}
          entry={entry}
          strategies={strategyId ? [strategyId] : null}
          windowMs={state.prefs.marketWindow}
          nowMs={now()}
          showOrders={state.prefs.marketOrders}
          layout={grid ? { kind: "aligned", yOf: priceToY(grid, GRID_HEADER_PX), top: GRID_HEADER_PX, bottom: GRID_HEADER_PX + grid.rows.length * grid.rowPx } : { kind: "free" }}
          format={value => f.price(value, decimals)}
        />
        {book && grid ? (
          <PriceLadder instrument={instrument} book={book} grid={grid} strategyId={strategyId} decimals={decimals} />
        ) : (
          <div className="ladder ladder--grid ladder--waiting" style={{ height: height + GRID_HEADER_PX }}>
            <StatusDot tone="accent" pulse />{book ? "Waiting for prices…" : "Waiting for book…"}
          </div>
        )}
      </div>
      {/* The book a strategy trades, opened wide: its orders and where each stands. */}
      {traded && strategyId ? <BookOrders instrument={instrument} strategyId={strategyId} decimals={decimals} /> : null}
    </>
  );
}

/** A market card: what it is, mid and spread with our orders, position and fair value beside them, the book. */
export function LadderCard({ instrument, levels, role, actions, reorder, strategyId: fixed, expanded, onToggleChart, bare }: {
  instrument: string;
  /** Shows only this strategy's orders and fair values, with no picker. */
  strategyId?: string;
  levels: number;
  role?: "traded" | "reference";
  actions?: ReactNode;
  /** Makes the header pick the card up, and adds a keyboard grip. */
  reorder?: Reorderable;
  /** The chart and price grid are shown instead of the level list. */
  expanded?: boolean;
  /** Shows the chart button; absent when the page decides for every card. */
  onToggleChart?: () => void;
  /** Beside its own chart, on the strategy's page: the market, mid and position are already said there. */
  bare?: boolean;
}) {
  const book = state.books.get(instrument);
  const feed = state.feeds.get(instrument);
  const strategyId = cardStrategy(instrument, fixed);
  const valid = book ? book.valid !== false : null;
  // The feed knows more than the book: crossed, gapped or stale data is not to
  // be read as live, whatever the book says.
  const problems = feed ? feedProblems(feed).filter(problem => problem !== "not seeded") : [];
  const unseeded = valid === false && problems.length === 0;
  const health = problems.length
    ? { tone: "critical" as const, title: `Feed ${problems.join(", ")}: these prices may not be the venue's` }
    : valid == null ? { tone: "neutral" as const, title: "No book yet" }
      : unseeded ? { tone: "warning" as const, title: "Not seeded: only what arrived since the viewer connected, not the resting book" }
        : { tone: "ok" as const, title: "Book valid" };
  const decimals = bookDecimals(book, state.market.get(instrument)?.tick);
  const latencyMs = feed?.event_ts_ns && feed?.received_ts_ns
    ? (Number(feed.received_ts_ns) - Number(feed.event_ts_ns)) / 1e6 : null;
  const channel = feed?.channel && feed.channel.toLowerCase() !== "default" ? feed.channel : null;
  const stop = (event: { stopPropagation: () => void }) => event.stopPropagation();
  const market = parseMarket(instrument);
  const status = <StatusDot tone={health.tone} title={`${health.title}${book?.publisher_sequence != null ? `\nPublisher sequence #${String(book.publisher_sequence)}` : ""}`} />;
  const buttons = (
    <span className="ladder-card__end">
      {fixed ? null : <StrategyPicker instrument={instrument} />}
      {onToggleChart ? (
        <IconButton
          size="sm"
          variant={expanded ? "secondary" : "ghost"}
          icon="chart"
          className="ladder-card__chart"
          label={expanded ? "Back to the level list" : "Price grid with the instrument's chart"}
          aria-pressed={!!expanded}
          onClick={onToggleChart}
          onPointerDown={stop}
        />
      ) : null}
      {canPopOut ? (
        <IconButton size="sm" variant="ghost" icon="popout" label="Open this book in a new window" onClick={() => popOutMarket(instrument)} onPointerDown={stop} />
      ) : null}
      {actions}
    </span>
  );
  return (
    <section className={cx("ladder-card", role && `ladder-card--${role}`, expanded && "ladder-card--expanded")} data-instrument={instrument} aria-label={instrument}>
      {bare ? (
        <header className="ladder-card__bare">
          {status}
          <h2>Book</h2>
          <FairTags instrument={instrument} book={book} strategyId={strategyId} />
          {buttons}
        </header>
      ) : <header className={cx("ladder-card__head", reorder && "ds-movable")} {...reorder?.handle}>
        <div className="ladder-card__title">
          {reorder ? <Grip {...reorder.grip} /> : null}
          <span className="ladder-card__logo"><MarketLogo instrument={instrument} size={28} /></span>
          <span className="ladder-card__names" data-tip={role ? `${instrument} · ${role === "traded" ? "traded by this strategy" : "read as a reference"}` : instrument}>
            <span className="ladder-card__pair">
              <span className="ladder-card__pair-text">{market.pair || instrument}</span>
              {market.perp ? <Tag caps tone="accent" className="ladder-card__kind">Perp</Tag> : null}
            </span>
            <span className="ladder-card__venue">
              {[market.venue ? venueName(market.venue) : null, role === "traded" ? "Traded" : role === "reference" ? "Reference" : null].filter(Boolean).join(" · ")}
            </span>
          </span>
          {buttons}
        </div>
        <div className="ladder-card__facts" data-selectable>
          {status}
          <span className="ladder-card__fact ladder-card__fact--mid" data-tip="Mid price"><span className="sr-only">Mid </span>{book ? midText(book.mid, decimals) : "—"}</span>
          {/* The ladder has a row for it; the price grid does not. */}
          {expanded && book?.spread_bps != null ? <span className="ladder-card__fact" data-tip="Spread"><span className="sr-only">Spread </span>{f.bps(book.spread_bps, 2)}</span> : null}
          {latencyMs != null ? <span className="ladder-card__fact ladder-card__fact--extra" data-tip="Venue to recorder latency"><span className="sr-only">Latency </span>{latencyMs.toFixed(0)} ms</span> : null}
          {channel ? <span className="ladder-card__fact ladder-card__fact--extra subtle" data-tip="Market data channel"><span className="sr-only">Channel </span>{channel}</span> : null}
          {/* Ours on the same line, right-aligned: the card is as tall as any other. */}
          <OursLine instrument={instrument} book={book} strategyId={strategyId} />
        </div>
      </header>}
      {problems.length ? (
        <div className="ladder-card__note ladder-card__note--critical" role="note">
          Feed {problems.join(", ")} · these prices may not be the venue's now
        </div>
      ) : unseeded ? <div className="ladder-card__note" role="note">Not seeded · waiting for a snapshot: only what arrived since the viewer connected</div> : null}
      {expanded ? <GridBody instrument={instrument} levels={levels} strategyId={strategyId} traded={role === "traded"} /> : <Ladder instrument={instrument} levels={levels} strategyId={strategyId} reference={role === "reference"} />}
    </section>
  );
}

/** Toggles a market's chart outside the view that opens every one. */
export function toggleExpanded(instrument: string) {
  const open = state.prefs.expanded.includes(instrument);
  setPref("expanded", open ? state.prefs.expanded.filter(i => i !== instrument) : state.prefs.expanded.concat(instrument));
}

/**
 * Above an armed price grid: what to do, or why it cannot trade now; and,
 * armed or not, a way to cancel every manual order on the book at once.
 */
function TradeTools({ instrument, strategyId, book, group }: { instrument: string; strategyId?: string; book?: Book; group: number }) {
  useTopics("trading");
  const toast = useToast();
  const [cancelling, setCancelling] = useState(false);
  const target = tradeTarget(instrument, strategyId);
  const manual = cancellable(manualOrders(instrument, strategyId));
  const unanswered = trading.unanswered.get(instrument);
  // Disarmed by itself: said here, where the operator was trading, until armed again.
  const disarmed = !trading.armed && trading.disarmedBy;
  if (!trading.armed && !manual.length && !disarmed && !unanswered) return null;
  const block = trading.armed ? tradeBlock(instrument, target, book) : null;
  const hint = group > 1 ? `Click a price to trade · ${group} ticks a row` : "Click a price to trade";
  const canCancel = controlsEnabled && !state.controlsRefused && !cancelling;
  const strategies = [...new Set(manual.map(entry => entry.strategyId))];
  return (
    <span className="ladder-card__trade" onPointerDown={event => event.stopPropagation()}>
      {unanswered ? (
        <span className="ladder-card__trade-note ladder-card__trade-note--warning" role="status">
          <Icon name="alert" size={12} />An order got no answer: open a ticket to send it again or let it go
        </span>
      ) : trading.armed ? (
        <span className={cx("ladder-card__trade-note", block && "ladder-card__trade-note--blocked")} role="status">
          <Icon name="target" size={12} />{block ?? hint}
        </span>
      ) : disarmed ? (
        <span className="ladder-card__trade-note ladder-card__trade-note--blocked" role="status">
          <Icon name="target" size={12} />Click trading disarmed: {disarmed}
        </span>
      ) : null}
      {manual.length ? (
        <button
          type="button"
          className="ladder-card__trade-cancel"
          disabled={!canCancel}
          onClick={async () => {
            setCancelling(true);
            let failed = 0;
            for (const id of strategies) {
              const sent = await cancelManualOrders(id, instrument);
              if (!sent.ok) {
                failed += 1;
                toast(`Cancel ${sent.unknown ? "got no answer" : "refused"} in ${f.strategyName(id)}: ${sent.message}`, "error");
              }
            }
            setCancelling(false);
            if (!failed) toast(`Cancel sent for ${manual.length} manual ${f.plural(manual.length, "order")}`, "ok");
          }}
        >
          {cancelling ? "Cancelling…" : `Cancel ${manual.length} manual`}
        </button>
      ) : null}
    </span>
  );
}
