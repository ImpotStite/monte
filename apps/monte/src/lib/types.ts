// Shapes the LiveViewer backend sends (crates/live_viewer). Fields are
// optional where the backend may leave them out; numbers may arrive as
// strings, so readers go through `finite` in format.ts.

export type Num = number | string | null | undefined;

export interface Level { price: Num; quantity: Num }

export interface Trade {
  side: "buy" | "sell";
  price: Num;
  quantity: Num;
  count?: number;
  last_trade_unix_ms?: Num;
}

export interface Book {
  instrument: string;
  bids?: Level[];
  asks?: Level[];
  best_bid?: Level | null;
  best_ask?: Level | null;
  mid?: number | null;
  spread_bps?: Num;
  publisher_sequence?: Num;
  trades?: Trade[];
  /** The backend's total of trades strictly inside the spread, which have no level of their own. */
  spread_trades?: Omit<Trade, "price"> | null;
  valid?: boolean;
  /** Set by the store: the mid of the previous update, for tick direction. */
  previousMid?: number | null;
}

export interface Feed {
  instrument: string;
  feed_id?: string;
  /** Market data channel; "default" when the venue has one. */
  channel?: string;
  valid?: boolean;
  stale?: boolean;
  crossed?: boolean;
  gapped?: boolean;
  event_ts_ns?: Num;
  received_ts_ns?: Num;
}

export interface Position { instrument: string; position: Num; starting_position?: Num }

export interface Markout { horizon_seconds: number; markout_quote: Num; fee_quote?: Num }

export interface Actor {
  actor_id: string;
  actor_type?: string;
  instrument?: string;
  valuation?: string;
  fair_value?: Num;
  fair_value_number?: Num;
  fair_value_is_valid?: boolean;
}

export interface Order {
  internal_order_id?: string;
  venue_order_id?: string | null;
  side: "buy" | "sell";
  instrument: string;
  price: Num;
  quantity?: Num;
  remaining_quantity?: Num;
  filled_quantity?: Num;
  status?: string;
  actor_id?: string;
  time_in_force?: string;
  fee_quote?: Num;
  created_timestamp?: Num;
  updated_timestamp?: Num;
}

export interface Balance { asset: string; kind?: string; amount: Num }
export interface Wallet {
  address: string;
  /** The market the wallet trades, when the strategy has several venues. */
  instrument?: string;
  balances?: Balance[];
  /** Spot: base deposits at the PnL mark plus quote deposits. Perps: collateral. */
  deposit_value?: { currency: string; amount: Num } | null;
  /** Native MON for gas; absent on venues that send no transactions. */
  native_balance?: Num;
  /** When the strategy last read the balances (it reads every 30 s). */
  updated_unix_ms?: Num;
  /** Why the last read failed. */
  error?: string | null;
}

export interface Strategy {
  execution_mode?: string;
  strategy_id: string;
  mode?: string;
  positions?: Position[];
  pnl?: Num;
  high_water_mark?: Num;
  drawdown?: Num;
  drawdown_reduce?: Num;
  drawdown_shutdown?: Num;
  pnl_mark_valid?: boolean;
  fair_value?: Num;
  submit_actions_sent?: Num;
  cancel_actions_sent?: Num;
  fills?: Num;
  rejects?: Num;
  cancel_rejects?: Num;
  fill_volume_quote?: Num;
  gas_spent_mon?: Num;
  markouts?: Markout[];
  feeds_valid?: boolean;
  feeds?: Feed[];
  actors?: Actor[];
  active_orders?: Order[];
  recently_filled_orders?: Order[];
  wallet?: Wallet | null;
  wallets?: Wallet[];
  received_unix_ms?: Num;
  /** The bot's own clock when it published this status. */
  timestamp_ns?: Num;
  /** A new one means the strategy process restarted. */
  session_id?: string;
}

export interface LogLine {
  id?: number;
  timestamp_ns?: Num;
  level?: "info" | "warn" | "error" | string;
  kind?: string;
  /** The market of an order or a fill. */
  instrument?: string | null;
  /** The line as it is shown. `readLine` (logLine.ts) writes it, and fills in the fields, where the backend did not. */
  text?: string;
  /** Why an order was refused, or what a line that is not about an order says. */
  message?: string | null;
  reject_reason?: string | null;
  transaction_hash?: string | null;
  side?: "buy" | "sell" | null;
  price?: number | null;
  quantity?: number | null;
  internal_order_id?: string | null;
  /** The order a modified one took the place of. */
  replaces_order_id?: string | null;
  /** On a change of mode: the modes, and why as a stable code; `message` says more. */
  mode_change?: { from: string; to: string; reason: string } | null;
  /** Whether a feed can be priced against from here on, and every reason why not. */
  feed_status?: { valid: boolean; problems: string[] } | null;
  /** The strategy started again here. */
  new_session?: boolean;
}

export interface HistoryPoint {
  timestamp_ns: Num;
  pnl: Num;
  drawdown: Num;
  markouts?: Num[];
}

export interface History {
  points?: HistoryPoint[];
  horizons_seconds?: number[];
  /** The run the points belong to; a new session starts them over. */
  session_id?: string;
  sample_interval_ms?: number;
  capacity?: number;
}

export interface Snapshot {
  now_unix_ms?: number;
  book_depth?: number;
  status?: { environment?: string; connection?: string; message?: string };
  available_instruments?: string[];
  feeds?: Feed[];
  books?: Book[];
  strategies?: Strategy[];
}

export type Severity = "critical" | "warning" | "ok";

export interface Alert {
  key: string;
  strategyId: string;
  severity: Severity;
  title: string;
  detail: string;
  /** When it began, in Unix ms. */
  since?: number;
  /** It may have begun before `since`: until then this console could not tell. */
  atLeast?: boolean;
  /** The operator has seen it; it no longer counts until it changes. */
  acked?: boolean;
  /** Worth a desktop notification although not critical: something the strategy did by itself. */
  notify?: boolean;
}

export type ControlPayload =
  | { command: "set_mode"; mode: string }
  | { command: "set_drawdown_params"; drawdown_reduce: number; drawdown_shutdown: number }
  | { command: "reset_high_water_mark" }
  | OrderPayload;

/**
 * An order placed or cancelled by hand from a ladder. `request_id` names the
 * request: sent again after no answer, it is answered as the first time and
 * never placed twice.
 */
export type OrderPayload =
  | { command: "place_order"; request_id: string; instrument: string; side: "buy" | "sell"; price: number; quantity: number; post_only: boolean }
  | { command: "cancel_order"; request_id: string; internal_order_id: string }
  | { command: "cancel_manual_orders"; request_id: string; instrument: string };

/**
 * Why the backend refuses every control: it was started read-only, or it
 * wants a control token (X-Control-Token) that this console was not given.
 */
export type ControlRefusal = "read-only" | "token";

// ---------- Simulations: what `strategy_simulation` wrote, as the backend serves it ----------

/** One instrument's activity in a case, from the case's summary JSON. */
export interface SimulationInstrumentStats {
  ending_position?: number;
  num_fills?: number;
  /** Imported summaries count base units. The backend reports quote amounts. */
  volume?: number;
  pass_volume?: number;
  aggr_volume?: number;
  num_submit_attempts?: number;
  num_submit_rejects?: number;
  num_cancel_attempts?: number;
  num_cancel_rejects?: number;
  /** The rejects by reason, as the simulator names it. */
  submit_reject_reasons?: Record<string, number>;
  cancel_reject_reasons?: Record<string, number>;
  min_position?: number;
  max_position?: number;
  ending_mark_price?: number;
}

/** When and why the strategy entered a mode. */
export interface SimulationEnteredMode { at_ns: number; cause: string; reason: string }

export interface SimulationSummary {
  pnl?: number;
  closed_usd?: number;
  /** Only for specs that list gas. */
  gas_quote?: number;
  pnl_after_gas?: number;
  /** The run turned the strategy's drawdown limits off. */
  ignore_drawdown_limits?: boolean;
  /** Set when the run ended in Stopped mode. */
  stopped_mode?: SimulationEnteredMode;
  /** The first time the strategy entered ReducePosition mode. */
  reduce_position_mode?: SimulationEnteredMode;
  /** Time without new orders outside Stopped mode, by cause. */
  paused?: Record<string, { count: number; seconds: number }>;
  /** Books the strategy needs that were still lost at the end of the run. */
  missing_books?: Record<string, { open_since_ns: number }>;
  /** Feeds that went silent long enough to hold the strategy. */
  silent_feeds?: Record<string, { holds: number; held_seconds: number }>;
  instr_stats?: Record<string, SimulationInstrumentStats>;
}

/** One case of a run: a strategy with one set of parameters over the run's window. */
export interface SimulationCase {
  id: string;
  run_id: string;
  name: string;
  /** The strategy it simulates, as live strategies are named. */
  strategy?: string;
  instruments: string[];
  start_ns: number;
  end_ns: number;
  summary: SimulationSummary;
  /** Exact nanoseconds and a digest of the declared replay conditions for local comparisons. */
  replay?: { start: string; end: string; conditions: string; phase?: string; baseline?: boolean };
  /** The deepest fall from the high water mark, from the states. */
  max_drawdown?: number;
  /** PnL at a few dozen even steps, for a trend line. */
  pnl_trend?: number[];
  /** A live run of the same strategy covers the window. */
  has_live?: boolean;
}

/** One spec run: its cases share the window and the market data. */
export interface SimulationRun {
  id: string;
  spec?: string;
  created_unix_ms?: number;
  start_ns: number;
  end_ns: number;
  cases: SimulationCase[];
}

export interface SimulationList {
  /** Where the backend reads results from. */
  root?: string;
  runs: SimulationRun[];
}

export interface SimulationState { timestamp_ns: number; pnl: number; drawdown: number; fair_value?: number }

export interface SimulationFill {
  timestamp_ns: number;
  instrument: string;
  side: "buy" | "sell";
  price: number;
  size: number;
  /** Rested on the book, rather than crossed the spread. */
  passive: boolean;
  fee: number;
  /** Net of the fee, marked to the fair value 16 seconds later. */
  markout_16s?: number;
}

/** Order traffic in one hour. */
export interface SimulationActivity { timestamp_ns: number; submits: number; cancels: number; rejects: number }

export interface SimulationBreakdown { spread: number; adverse: number; fees: number; inventory: number }

export interface SimulationDetail extends SimulationCase {
  /** PnL and drawdown, cut down to a chartable number of points. */
  states: SimulationState[];
  /** How many states the case wrote, before they were cut down. */
  states_total?: number;
  /**
   * The PnL taken apart, when the simulator wrote it, in quote currency:
   * spread − adverse − fees + inventory = summary.pnl. Spread is the edge
   * quoted against the fair value at each fill; adverse, what the price took
   * back within 16s of the fills; inventory, everything else (holding the
   * position through the price's moves). Gas, when there is any, is apart.
   */
  breakdown?: SimulationBreakdown;
  fills: SimulationFill[];
  activity: SimulationActivity[];
  reject_reasons: { reason: string; count: number }[];
  /** The live run over the same window, when there was one. */
  live?: { strategy_id: string; points: { timestamp_ns: number; pnl: number }[]; fills?: number };
}
