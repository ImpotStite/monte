// The ticket a click on an armed price grid opens: side, price and size,
// what the order would be worth and where it sits against the mid, and the
// strategy it goes into. Nothing is sent until the operator says so. A request
// that got no answer is kept for the market, not the ticket: until it is
// settled, every ticket on that market offers only that same request again.

import { useEffect, useRef, useState, type CSSProperties, type FormEvent, type KeyboardEvent } from "react";
import { Button, Checkbox, Segmented, TextField, cx, useDismiss, useToast } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import {
  draftProblem, forgetUnanswered, parseAmount, place, placeRequest, postOnlyOnly, touch, tradeBlock, trading, type Draft,
} from "../../lib/clickTrading.ts";
import { parseMarket } from "../../lib/market.ts";
import { state, useTopics } from "../../lib/store.ts";
import type { Book, Strategy } from "../../lib/types.ts";

type Side = "buy" | "sell";
type Phase = "edit" | "sending" | "refused";

const SIDES = [
  { value: "buy" as const, label: "Buy" },
  { value: "sell" as const, label: "Sell" },
];

/** A size this many times the last one sent on the market is worth a second look. */
const SIZE_JUMP = 10;

export function Ticket({ instrument, strategy, book, tick, tickGuessed, decimals, side: startSide, price: startPrice, openedByKey, style, onPrice, onClose }: {
  instrument: string;
  strategy: Strategy | undefined;
  book: Book;
  tick: number | null;
  /** The tick is read from how prices are written, not yet seen in the book. */
  tickGuessed: boolean;
  decimals: number;
  /** Null for a price inside the spread at the mid: the operator picks. */
  side: Side | null;
  price: number;
  /** Opened with Enter: that Enter, held, must not also send the order. */
  openedByKey: boolean;
  style?: CSSProperties;
  /** The price being edited, for the grid to mark its row. */
  onPrice: (price: number) => void;
  onClose: () => void;
}) {
  useTopics("trading", "strategies", "status");
  const [opened] = useState(() => ({ id: strategy?.strategy_id, session: strategy?.session_id, epoch: state.connectionEpoch }));
  const toast = useToast();
  const unanswered = trading.unanswered.get(instrument);
  const retry = unanswered?.request;
  const sizeRef = useRef<HTMLInputElement>(null);
  const [side, setSide] = useState<Side | null>(retry?.side ?? startSide);
  const [priceText, setPriceText] = useState(retry ? String(retry.price) : startPrice.toFixed(decimals));
  const [sizeText, setSizeText] = useState(retry ? String(retry.quantity) : trading.sizes.get(instrument) ?? "");
  const amm = postOnlyOnly(instrument);
  const [postOnly, setPostOnly] = useState(retry?.post_only ?? true);
  const [phase, setPhase] = useState<Phase>("edit");
  const [message, setMessage] = useState("");
  // Enter on a row opens the ticket; a held Enter must not also send it.
  const enterHeld = useRef(openedByKey);
  // Sending, the answer is still to come: neither Escape nor a click away
  // may drop it. An unanswered request survives closing (it lives in `trading`).
  const ref = useDismiss(phase !== "sending", onClose);

  useEffect(() => {
    touch();
    sizeRef.current?.focus();
    sizeRef.current?.select();
  }, []);

  const price = parseAmount(priceText);
  const quantity = parseAmount(sizeText);
  const draft: Draft | null = side ? { side, price, quantity, postOnly: amm || postOnly } : null;
  const block = opened.id !== strategy?.strategy_id || opened.session !== strategy?.session_id || opened.epoch !== state.connectionEpoch
    ? "Target or connection changed. Reopen this ticket."
    : unanswered && unanswered.session !== state.sessions.get(unanswered.strategyId)
      ? "The original session ended. Check the log before placing another order."
      : tradeBlock(instrument, strategy, book);
  const problem = block
    ?? (side ? null : "Buy or sell? This price is at the mid")
    ?? (sizeText.trim() === "" ? "Enter a size" : null)
    ?? (strategy && draft ? draftProblem(draft, instrument, strategy, book, tick) : null);
  const locked = phase === "sending" || !!retry;
  const mid = Number(book.mid);
  const notional = price * quantity;
  const fromMid = mid > 0 && price > 0 ? (price / mid - 1) * 10_000 : null;
  // Paying up: a buy above the mid or a sell below it.
  const aggressive = fromMid != null && side != null && (side === "buy" ? fromMid > 0 : fromMid < 0);
  const lastSize = Number(trading.sizes.get(instrument));
  const bigJump = !retry && lastSize > 0 && quantity >= lastSize * SIZE_JUMP;
  const { base, quote } = parseMarket(instrument);
  const verb = side === "buy" ? "Buy" : side === "sell" ? "Sell" : "Send";

  const edit = (apply: () => void) => {
    if (locked) return;
    apply();
    touch();
    if (phase === "refused") setPhase("edit");
  };

  const setPrice = (text: string) => {
    setPriceText(text);
    const value = parseAmount(text);
    if (value > 0) onPrice(value);
  };

  // ↑ and ↓ move the price a tick (ten with Shift), landing on the tick grid.
  const stepPrice = (event: KeyboardEvent<HTMLInputElement>) => {
    if ((event.key !== "ArrowUp" && event.key !== "ArrowDown") || !tick) return;
    event.preventDefault();
    if (!Number.isFinite(price)) return;
    const ticks = Math.round(price / tick) + (event.key === "ArrowUp" ? 1 : -1) * (event.shiftKey ? 10 : 1);
    if (ticks > 0) edit(() => setPrice((ticks * tick).toFixed(decimals)));
  };

  const submit = async (event?: FormEvent) => {
    event?.preventDefault();
    // A retry skips the checks of the draft (it is the request already sent),
    // never the live ones: a stopped strategy or frozen data blocks it too.
    if (!strategy || phase === "sending" || block) return;
    if (!retry && (problem || !draft)) return;
    const sending = retry ?? placeRequest(instrument, draft!);
    setPhase("sending");
    // A retry goes where the first went, whatever this card points at.
    const into = unanswered?.strategyId ?? strategy.strategy_id;
    const sent = await place(into, sending);
    const what = `${sending.side === "buy" ? "Buy" : "Sell"} ${f.quantity(sending.quantity)} ${base} at ${f.price(sending.price, decimals)}`;
    if (sent.ok) {
      toast(`${what}: placed in ${f.strategyName(into)}`, "ok");
      onClose();
    } else if (sent.unknown) {
      setPhase("edit");
    } else {
      setPhase("refused");
      setMessage(sent.message);
    }
  };

  const sendLabel = phase === "sending"
    ? "Sending…"
    : retry
      ? "Send the same again"
      : [verb, Number.isFinite(quantity) && quantity > 0 ? `${f.quantity(quantity)} ${base}` : "", price > 0 ? `@ ${f.price(price, decimals)}` : ""].filter(Boolean).join(" ");

  return (
    <div ref={ref} className={cx("ticket", side && `ticket--${side}`)} style={style} role="dialog" aria-label={`${verb} ${base}`}>
      <form
        onSubmit={submit}
        onKeyDown={event => {
          if (event.key !== "Enter") return;
          if (event.repeat || enterHeld.current) event.preventDefault();
        }}
        onKeyUp={event => { if (event.key === "Enter") enterHeld.current = false; }}
      >
        <div className="ticket__head">
          <Segmented label="Side" options={SIDES} value={side ?? undefined} onChange={value => edit(() => setSide(value))} />
          <span className="ticket__into">into {unanswered ? f.strategyName(unanswered.strategyId) : strategy ? f.strategyName(strategy.strategy_id) : "no strategy"}</span>
        </div>
        <div className="ticket__fields">
          <TextField label="Price" inputMode="decimal" value={priceText} disabled={locked} onChange={event => edit(() => setPrice(event.target.value))} onKeyDown={stepPrice} title={tick ? "↑ ↓ one tick, with Shift ten" : undefined} />
          <TextField ref={sizeRef} label={`Size, ${base}`} inputMode="decimal" value={sizeText} disabled={locked} onChange={event => edit(() => setSizeText(event.target.value))} />
        </div>
        <label className="ticket__check">
          <Checkbox checked={amm || postOnly} disabled={amm || locked} onChange={event => edit(() => setPostOnly(event.target.checked))} />
          Post-only{amm ? <span className="ticket__muted"> · the only kind this venue takes</span> : null}
        </label>
        <dl className="ticket__facts">
          <div><dt>Worth</dt><dd>{Number.isFinite(notional) && notional > 0 ? `${f.compact(notional, 2)} ${quote}` : "—"}</dd></div>
          <div>
            <dt>Against mid</dt>
            <dd className={cx(aggressive && "ticket__aggressive")}>
              {fromMid == null ? "—" : Math.abs(fromMid) < 0.05 ? "at the mid" : `${f.bps(Math.abs(fromMid), 1)} ${fromMid > 0 ? "above" : "below"}`}
            </dd>
          </div>
        </dl>
        {retry ? (
          <div className="ticket__note ticket__note--warning" role="alert">
            <p>No answer ({unanswered!.message}): {retry.side} {f.quantity(retry.quantity)} {base} @ {f.price(retry.price, decimals)} may have been placed. Check the book, then send the same request again (it is never placed twice) or let it go.</p>
            <button type="button" className="ticket__link" onClick={() => forgetUnanswered(instrument)}>Let it go: start a new order</button>
          </div>
        ) : phase === "refused" ? (
          <p className="ticket__note ticket__note--critical" role="alert">Refused: {message}</p>
        ) : problem ? (
          <p className="ticket__note" aria-live="polite">{problem}</p>
        ) : bigJump ? (
          <p className="ticket__note ticket__note--warning" aria-live="polite">{Math.round(quantity / lastSize)}× the last size sent here ({f.quantity(lastSize)}): check it</p>
        ) : tickGuessed ? (
          <p className="ticket__note" aria-live="polite">Tick not confirmed yet: the price is checked against {tick}, read from how prices are written</p>
        ) : null}
        <div className="ticket__actions">
          <Button size="sm" variant="ghost" onClick={onClose} disabled={phase === "sending"}>Close</Button>
          <Button
            size="sm"
            variant="primary"
            type="submit"
            className={cx("ticket__send", side && `ticket__send--${side}`)}
            disabled={phase === "sending" || !!block || (!retry && !!problem)}
          >
            {sendLabel}
          </Button>
        </div>
      </form>
    </div>
  );
}
