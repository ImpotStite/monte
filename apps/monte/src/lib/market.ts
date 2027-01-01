// What an instrument name says: venue, base and quote assets, spot or perp.
// "HYPERLIQUID.MONUSDCP" → venue HYPERLIQUID, MON / USDC, perpetual.
// "UNIV3.8453.ETHUSDC_500" → venue UNIV3, ETH / USDC: a pool, on chain 8453, with a 500 fee.

const QUOTES = ["AUSD", "USDC", "USDT", "USDE", "USDG", "USD", "EUR", "KRW", "BTC", "ETH", "MON"];
/** The venues that can quote in AUSD. On any other, NVDAUSD is NVDA in USD. */
const AUSD_VENUES = ["CRYSTAL", "KURU", "KURU1", "KURU2", "PERPL"];

export interface Market {
  instrument: string;
  venue: string;
  symbol: string;
  base: string;
  quote: string;
  perp: boolean;
  /** "MON/USDC" */
  pair: string;
}

function splitPair(text: string, venue: string): { base: string; quote: string } | null {
  for (const quote of QUOTES) {
    if (quote === "AUSD" && !AUSD_VENUES.includes(venue)) continue;
    if (text.length > quote.length && text.endsWith(quote)) return { base: text.slice(0, -quote.length), quote };
  }
  return null;
}

export function parseMarket(instrument: string): Market {
  const text = String(instrument ?? "");
  const dot = text.indexOf(".");
  const venue = dot < 0 ? "" : text.slice(0, dot);
  const symbol = dot < 0 ? text : text.slice(dot + 1);
  let perp = false;
  const pool = /^\d+\.(\w+)_\d+$/.exec(symbol);
  let pair = splitPair(pool ? pool[1] : symbol, venue);
  // Perpetuals carry a trailing P after the quote: BTCUSDTP.
  if (!pair && symbol.endsWith("P")) {
    pair = splitPair(symbol.slice(0, -1), venue);
    perp = pair != null;
  }
  const base = pair?.base ?? symbol;
  const quote = pair?.quote ?? "";
  return { instrument: text, venue, symbol, base, quote, perp, pair: quote ? `${base}/${quote}` : symbol };
}

/** Readable venue name: "HYPERLIQUID" → "Hyperliquid", "KURU2" → "Kuru". */
export function venueName(venue: string): string {
  const known: Record<string, string> = { OKX: "OKX", KURU2: "Kuru", KURU: "Kuru", HYPERLIQUID: "Hyperliquid", COINBASE: "Coinbase", BINANCE: "Binance", UNIV3: "Uniswap v3", UNIV4: "Uniswap v4" };
  if (known[venue]) return known[venue];
  const plain = venue.replace(/\d+$/, "").toLowerCase();
  return plain.charAt(0).toUpperCase() + plain.slice(1);
}

/**
 * The currency a strategy's PnL and volume are in: the quote of the first
 * market it trades. Empty when no market names one.
 */
export function quoteOf(instruments: string[]): string {
  for (const instrument of instruments) {
    const quote = parseMarket(instrument).quote;
    if (quote) return quote;
  }
  return "";
}

/** Sums amounts per currency, keeping the order currencies first appear in. */
export function sumByCurrency(items: { currency: string; amount: number | null }[]): Map<string, number> {
  const totals = new Map<string, number>();
  for (const { currency, amount } of items) {
    if (amount == null || !Number.isFinite(amount)) continue;
    totals.set(currency, (totals.get(currency) ?? 0) + amount);
  }
  return totals;
}
