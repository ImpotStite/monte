// The wording of an order's log line, built from the fields the bot sent.
// LiveViewer leaves such a line's `text` blank.
const OrderLog = (() => {
  // Longest suffix first, so `AUSD` is not read as `A` + `USD`.
  const QUOTE_SYMBOLS = ["AUSD", "USDC", "USDT", "USD"];
  // The venues that can quote in AUSD. On any other, `NVDAUSD` is NVDA in USD.
  const AUSD_VENUES = new Set(["CRYSTAL", "KURU", "KURU1", "KURU2", "PERPL"]);
  const ACTIONS = new Map([
    ["ack", "ACK SUB"],
    ["cancel_ack", "ACK CXL"],
    ["modify_ack", "ACK MOD"],
    // Bots that log the action itself rather than the venue's ack.
    ["submit", "SUB"],
    ["cancel", "CXL"],
    ["modify", "MOD"],
    ["fill", "FILL"],
    ["expired", "EXP"],
    ["reject", "REJ SUB"],
    ["cancel_reject", "REJ CXL"],
    ["modify_reject", "REJ MOD"],
  ]);
  const REJECTS = new Set(["reject", "cancel_reject", "modify_reject"]);

  /// `KURU1.MONUSDC` -> [`MON`, `USDC`]; perpetuals drop their trailing `P`.
  function splitSymbol(instrument) {
    const parts = instrument.split(".");
    const symbol = parts.at(-1);
    for (const candidate of [symbol, symbol.replace(/P$/, "")]) {
      for (const quote of QUOTE_SYMBOLS) {
        if (candidate.length > quote.length && candidate.endsWith(quote)
          && (quote !== "AUSD" || AUSD_VENUES.has(parts[0]))) {
          return [candidate.slice(0, -quote.length), quote];
        }
      }
    }
    return [symbol, ""];
  }

  function formatNumber(value) {
    if (!Number.isFinite(value)) return "?";
    if (value === 0) return "0";
    // At least five significant digits, so neighbouring ticks stay apart.
    const decimals = Math.min(20, Math.max(8, 4 - Math.floor(Math.log10(Math.abs(value)))));
    return value.toFixed(decimals).replace(/\.?0+$/, "");
  }

  /// `ACK SUB Bid 120 MON @ 0.0341 USDC`; rejects append the reason. Any line
  /// that is not about an order is its own `text`.
  function text(line) {
    const action = ACTIONS.get(line.kind);
    if (!action) return line.text ?? "";
    let order;
    if (line.instrument) {
      const [base, quote] = splitSymbol(line.instrument);
      const side = { buy: "Bid", sell: "Ask" }[line.side] ?? "?";
      order = `${action} ${side} ${formatNumber(line.quantity)} ${base} @ ${formatNumber(line.price)} ${quote}`.trimEnd();
    } else {
      // An order the bot no longer knows: name it by id instead.
      order = `${action} ${line.internal_order_id ?? "unknown order"}`;
    }
    return REJECTS.has(line.kind) ? `${order}: ${line.message ?? "no reason"}` : order;
  }

  return { text, splitSymbol, formatNumber };
})();
