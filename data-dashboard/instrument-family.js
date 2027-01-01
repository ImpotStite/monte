"use strict";

// Shared by the availability page, the coverage API and the stats picker.
function instrumentFamily(rawId, exchange) {
  // A Hyperliquid builder-dex symbol includes a namespace (XYZ.GOLDUSDCP).
  const market = String(rawId).toUpperCase().split(".").pop();
  if (exchange === "PENDLE" || exchange === "PENDLELOB") {
    // Group maturities and markets by token kind and yield-bearing asset.
    const match = market.match(/^(PT|YT)_(.+)_\d{2}[A-Z]{3}\d{4}_[0-9A-F]{6}$/);
    return match ? match[1] + "-" + match[2] : market;
  }
  let base;
  if (["UNIV3", "UNIV4", "SLIPSTREAM"].includes(exchange)) {
    // Only CLMM symbols end in a fee or tick spacing. Pendle address
    // prefixes can also be entirely numeric. See venues/src/clmm for quotes.
    const pair = market.replace(/_\d+$/, "");
    base = pair.replace(/(?:USDT0|USDT|USDC|USDE|USDH|AUSD|USD|WETH|ETH|MON|HYPE)$/, "");
  } else {
    // These venues can quote in AUSD. On any other, NVDAUSD is NVDA in USD.
    // An old product link names no venue, and AUSD was the quote in those.
    const quote = !exchange || ["CRYSTAL", "DRAKE", "KURU", "KURU1", "KURU2", "PERPL"].includes(exchange)
      ? /(?:AUSD|USDT|USDC|USD)P?$/
      : exchange === "UPBIT" ? /(?:KRW|USDT)$/ : /(?:USDT|USDC|USDG|USD)P?$/;
    base = market.replace(quote, "").replace(/[-/]$/, "");
  }
  return ({ WETH: "ETH", CBBTC: "BTC", WBTC: "BTC", XAUT0: "XAUT" })[base] || base;
}

// A link saved before a venue rename names it by its old name.
function currentExchange(name) {
  return ({ KURU: "KURU1", DATABENTO: "DB" })[name] || name;
}

if (typeof module !== "undefined") module.exports = { currentExchange, instrumentFamily };
