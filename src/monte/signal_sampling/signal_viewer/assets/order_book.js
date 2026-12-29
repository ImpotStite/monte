// Order-book ladder helpers inlined by _html.py.

let bookDisplayMeta = new Map();
let syncingBookScroll = false;
// Decimals a price keeps as an integer key: more than 8 for very cheap markets.
let priceKeyDecimals = 8;
const DENSE_LEVEL_LIMIT = 50;
const ALIGNED_BOOK_MIDPOINT_TOLERANCE = 0.05;
const BOOK_HEADER_HEIGHT_PX = 24;
const BOOK_LEVEL_HEIGHT_PX = 20;
const REFERENCE_BOOK_VISIBLE_ROWS = 16;
const TRADED_BOOK_VISIBLE_ROW_MULTIPLIER = 2;

function priceInt(price) {
  return Number.isFinite(price) ? Math.round(price * 10 ** priceKeyDecimals) : null;
}

function priceFromInt(price) {
  return price / 10 ** priceKeyDecimals;
}

function decimalPlaces(value) {
  if (!Number.isFinite(value)) return 0;
  const text = String(value);
  if (!text.includes("e")) {
    const decimals = text.split(".")[1] || "";
    return decimals.replace(/0+$/, "").length;
  }
  const [coefficient, exponentText] = text.split("e");
  const exponent = Number(exponentText);
  const coefficientDecimals = (coefficient.split(".")[1] || "").length;
  return Math.max(0, coefficientDecimals - exponent);
}

function quantityDecimalPlaces(value) {
  if (!Number.isFinite(value)) return 0;
  const tolerance = Math.max(1e-9, Math.abs(value) * 1e-12);
  for (let decimals = 0; decimals <= 12; decimals++) {
    const rounded = Number(value.toFixed(decimals));
    if (Math.abs(value - rounded) <= tolerance) return decimals;
  }
  return Math.min(12, decimalPlaces(value));
}

function formatBookNumber(value, decimals) {
  if (value === undefined || value === null || !Number.isFinite(value)) return "";
  return Number(value).toFixed(decimals);
}

function formatBookQuantity(value, decimals) {
  const shown = formatBookNumber(value, decimals);
  const trimmed = shown.includes(".") ? shown.replace(/[.]?0+$/, "") : shown;
  return trimmed === "" && Number(value) === 0 ? "0" : trimmed;
}

function bookQuantityParts(value, decimals) {
  const shown = formatBookQuantity(value, decimals);
  const [integer, fraction = ""] = shown.split(".");
  return { integer, fraction, hasDecimal: shown.includes(".") };
}

function updateBookStats(stats, value, kind) {
  if (!Number.isFinite(value)) return;
  const decimalKey = kind === "price" ? "priceDecimals" : "quantityDecimals";
  const valuesKey = kind === "price" ? "priceValues" : "quantityValues";
  const decimals =
    kind === "price"
      ? Math.min(priceKeyDecimals, decimalPlaces(value))
      : quantityDecimalPlaces(value);
  stats[decimalKey] = Math.max(stats[decimalKey], decimals);
  stats[valuesKey].push(value);
}

function emptyBookStats(instrument) {
  return {
    instrument,
    priceDecimals: 0,
    quantityDecimals: 0,
    priceValues: [],
    quantityValues: [],
    quantityIntegerWidthCh: 0,
    quantityFractionWidthCh: 0,
    priceWidthCh: "Price".length,
    quantityWidthCh: "Qty".length,
    panelWidthCh: 40,
  };
}

function statsForInstrument(statsByInstrument, instrument) {
  const key = instrument || "";
  if (!statsByInstrument.has(key)) {
    statsByInstrument.set(key, emptyBookStats(key));
  }
  return statsByInstrument.get(key);
}

function updateStatsFromBook(statsByInstrument, book) {
  const stats = statsForInstrument(statsByInstrument, book.instrument || "");
  for (const level of [...(book.bids || []), ...(book.asks || [])]) {
    updateBookStats(stats, level.price, "price");
    updateBookStats(stats, level.quantity, "quantity");
  }
  if (book.best_bid) {
    updateBookStats(stats, book.best_bid.price, "price");
    updateBookStats(stats, book.best_bid.quantity, "quantity");
  }
  if (book.best_ask) {
    updateBookStats(stats, book.best_ask.price, "price");
    updateBookStats(stats, book.best_ask.quantity, "quantity");
  }
}

function maxDisplayQuantityDecimals(values) {
  let maxAbs = 0;
  for (const value of values) {
    if (Number.isFinite(value)) maxAbs = Math.max(maxAbs, Math.abs(value));
  }
  if (maxAbs >= 100000) return 0;
  if (maxAbs >= 100) return 2;
  if (maxAbs >= 1) return 3;
  if (maxAbs >= 0.01) return 5;
  return 6;
}

function finalizeBookStats(stats) {
  for (const value of stats.priceValues) {
    stats.priceWidthCh = Math.max(stats.priceWidthCh, formatBookNumber(value, stats.priceDecimals).length);
  }
  stats.rawQuantityDecimals = stats.quantityDecimals;
  stats.quantityDecimals = Math.min(stats.quantityDecimals, maxDisplayQuantityDecimals(stats.quantityValues));
  for (const value of stats.quantityValues) {
    const parts = bookQuantityParts(value, stats.quantityDecimals);
    stats.quantityIntegerWidthCh = Math.max(stats.quantityIntegerWidthCh, parts.integer.length);
    stats.quantityFractionWidthCh = Math.max(stats.quantityFractionWidthCh, parts.fraction.length);
  }
  const quantityDotWidthCh = stats.quantityFractionWidthCh > 0 ? 1 : 0;
  const quantityNumberWidthCh = stats.quantityIntegerWidthCh + quantityDotWidthCh + stats.quantityFractionWidthCh;
  stats.quantityWidthCh = Math.max(stats.quantityWidthCh, quantityNumberWidthCh);
  stats.quantityWidthCh = Math.max(stats.quantityWidthCh, "Qty".length);
  stats.priceWidthCh = Math.max(stats.priceWidthCh, "Price".length);
  stats.panelWidthCh = stats.quantityWidthCh + stats.priceWidthCh + 2;
  delete stats.priceValues;
  delete stats.quantityValues;
  return stats;
}

/// At least six significant digits of the lowest best price, while the
/// highest one still fits an exact integer.
function inferPriceKeyDecimals(frames) {
  let lowest = Infinity;
  let highest = 0;
  for (const frame of frames) {
    for (const book of frameBooks(frame)) {
      const price = book.best_bid?.price ?? book.best_ask?.price;
      if (!(price > 0)) continue;
      lowest = Math.min(lowest, price);
      highest = Math.max(highest, price);
    }
  }
  return Math.max(8, Math.min(5 - Math.floor(Math.log10(lowest)), 14 - Math.floor(Math.log10(highest))));
}

function inferBookDisplayMeta(frames) {
  priceKeyDecimals = inferPriceKeyDecimals(frames);
  const statsByInstrument = new Map();
  for (const frame of frames) {
    for (const book of frameBooks(frame)) {
      updateStatsFromBook(statsByInstrument, book);
    }
  }
  for (const [instrument, stats] of statsByInstrument) {
    statsByInstrument.set(instrument, finalizeBookStats(stats));
  }
  return statsByInstrument;
}

function bookMeta(book) {
  return bookDisplayMeta.get(book.instrument || "") || finalizeBookStats(emptyBookStats(book.instrument || ""));
}

function bookPanelStyle(meta, hasOrderColumn = false) {
  const orderWidthCh = hasOrderColumn ? Math.max(14, "Orders".length) : 0;
  const panelWidthCh = meta.panelWidthCh + (hasOrderColumn ? orderWidthCh + 1 : 0);
  return [
    `--book-qty-width:${meta.quantityWidthCh}ch`,
    `--book-qty-int-width:${meta.quantityIntegerWidthCh}ch`,
    `--book-qty-dot-width:${meta.quantityFractionWidthCh > 0 ? 1 : 0}ch`,
    `--book-qty-frac-width:${meta.quantityFractionWidthCh}ch`,
    `--book-price-width:${meta.priceWidthCh}ch`,
    `--book-order-width:${orderWidthCh}ch`,
    `--book-panel-width:${panelWidthCh}ch`,
  ].join(";");
}

function quantityCell(value, cls, meta) {
  return quantityCellWithTitle(value, cls, meta);
}

function quantityCellWithTitle(value, cls, meta, title = "") {
  if (value === undefined || value === null || !Number.isFinite(value)) {
    const titleAttr = title ? ` title="${title}"` : "";
    return `<td class="${cls} quantity"${titleAttr}></td>`;
  }
  const parts = bookQuantityParts(value, meta.quantityDecimals);
  const shown = parts.hasDecimal ? `${parts.integer}.${parts.fraction}` : parts.integer;
  const rawDecimals = meta.rawQuantityDecimals ?? meta.quantityDecimals;
  const exact = rawDecimals > meta.quantityDecimals ? formatBookQuantity(value, rawDecimals) : shown;
  const effectiveTitle = title || (exact !== shown ? exact : "");
  const titleAttr = effectiveTitle ? ` title="${effectiveTitle}"` : "";
  const dotClass = parts.hasDecimal ? "quantity-dot" : "quantity-dot empty";
  return `<td class="${cls} quantity"${titleAttr}><span class="quantity-value"><span class="quantity-int">${parts.integer}</span><span class="${dotClass}">.</span><span class="quantity-frac">${parts.fraction}</span></span></td>`;
}

function hasQuantity(value) {
  return value !== undefined && value !== null && Number.isFinite(value);
}

function hasDisplayQuantity(value) {
  return hasQuantity(value) && value > 0;
}

function bothSidesTitle(price, bidQuantity, askQuantity, meta) {
  const rawDecimals = meta.rawQuantityDecimals ?? meta.quantityDecimals;
  return `Bid and ask both have quantity at ${formatBookNumber(price, meta.priceDecimals)}; bid ${formatBookQuantity(bidQuantity, rawDecimals)}; ask ${formatBookQuantity(askQuantity, rawDecimals)}`;
}

function bookQuantityCell(bidQuantity, askQuantity, meta, impliedSide) {
  return bookQuantityCellWithTitle(bidQuantity, askQuantity, meta, impliedSide);
}

function bookQuantityCellWithTitle(bidQuantity, askQuantity, meta, impliedSide = "", bothTitle = "") {
  const hasBidQuantity = hasDisplayQuantity(bidQuantity);
  const hasAskQuantity = hasDisplayQuantity(askQuantity);
  if (hasBidQuantity && hasAskQuantity) {
    const side = impliedSide === "ask" ? "ask" : "bid";
    const shownQuantity = side === "ask" ? askQuantity : bidQuantity;
    return quantityCellWithTitle(shownQuantity, `${side} book-both-quantity`, meta, bothTitle);
  }
  if (hasAskQuantity) {
    return quantityCell(askQuantity, "ask", meta);
  }
  if (hasBidQuantity) {
    return quantityCell(bidQuantity, "bid", meta);
  }
  return `<td class="${impliedSide} quantity"></td>`;
}

function cell(value, cls = "", decimals = 0) {
  const shown = formatBookNumber(value, decimals);
  return `<td class="${cls}">${shown}</td>`;
}

function priceCellClass(bidQuantity, askQuantity, impliedSide = "") {
  const hasBidQuantity = hasDisplayQuantity(bidQuantity);
  const hasAskQuantity = hasDisplayQuantity(askQuantity);
  if (hasBidQuantity && hasAskQuantity) return "";
  if (hasAskQuantity) return "ask";
  if (hasBidQuantity) return "bid";
  return impliedSide;
}

function bookRow(bidQuantity, price, askQuantity, meta, rowClass = "", priceKey = null, impliedSide = "", orderCellsByPrice = null) {
  const hasBothSides = hasDisplayQuantity(bidQuantity) && hasDisplayQuantity(askQuantity);
  const classes = [rowClass, hasBothSides ? "book-both-sided" : ""].filter(Boolean).join(" ");
  const priceAttr = priceKey === null ? "" : ` data-price-int="${priceKey}"`;
  const bothTitle = hasBothSides ? bothSidesTitle(price, bidQuantity, askQuantity, meta) : "";
  const titleAttr = hasBothSides ? ` title="${bothTitle}"` : "";
  const attrs = `${priceAttr}${titleAttr}`;
  const priceClass = [priceCellClass(bidQuantity, askQuantity, impliedSide), hasBothSides ? "book-both-price" : ""].filter(Boolean).join(" ");
  return `<tr class="${classes}"${attrs}>${bookQuantityCellWithTitle(bidQuantity, askQuantity, meta, impliedSide, bothTitle)}${cell(price, priceClass, meta.priceDecimals)}${orderBookCell(priceKey, orderCellsByPrice)}</tr>`;
}

function sideMap(levels) {
  const levelsByPrice = new Map();
  for (const level of levels) {
    const key = priceInt(level.price);
    if (key === null || !hasDisplayQuantity(level.quantity)) continue;
    // Distinct AMM levels can share a display price near maturity.
    const previous = levelsByPrice.get(key);
    levelsByPrice.set(key, previous
      ? { ...previous, quantity: Number(previous.quantity) + Number(level.quantity) }
      : level);
  }
  return levelsByPrice;
}

function marketLevelPriceKeys(book) {
  return new Set([
    ...sideMap(book.bids || []).keys(),
    ...sideMap(book.asks || []).keys(),
  ]);
}

function minMapKey(map) {
  return map.size ? Math.min(...map.keys()) : null;
}

function maxMapKey(map) {
  return map.size ? Math.max(...map.keys()) : null;
}

function gcd(left, right) {
  let a = Math.abs(left);
  let b = Math.abs(right);
  while (b) {
    const next = a % b;
    a = b;
    b = next;
  }
  return a;
}

function orderPriceKeys(orderCellsByPrice) {
  return orderCellsByPrice ? Array.from(orderCellsByPrice.keys()) : [];
}

function bookMarketPriceKeys(book) {
  return [...(book.bids || []), ...(book.asks || [])]
    .filter(level => hasDisplayQuantity(level.quantity))
    .map(level => priceInt(level.price))
    .filter(value => value !== null);
}

function inferredBookStep(book, extraPrices = []) {
  const prices = [...bookMarketPriceKeys(book), ...extraPrices]
    .sort((a, b) => a - b);
  let step = null;
  for (let i = 1; i < prices.length; i++) {
    const diff = prices[i] - prices[i - 1];
    if (diff > 0) step = step === null ? diff : gcd(step, diff);
  }
  return step || 10 ** priceKeyDecimals;
}

function bookMidpointInt(book) {
  if (!book.best_bid || !book.best_ask) return null;
  const bid = priceInt(book.best_bid.price);
  const ask = priceInt(book.best_ask.price);
  if (bid === null || ask === null) return null;
  return Math.round((bid + ask) / 2);
}

function closeBookMidpoints(midpoints) {
  if (midpoints.length < 2) return false;
  const lowest = Math.min(...midpoints);
  const highest = Math.max(...midpoints);
  const average = midpoints.reduce((sum, value) => sum + Math.abs(value), 0) / midpoints.length;
  if (average === 0) return highest === lowest;
  return (highest - lowest) / average <= ALIGNED_BOOK_MIDPOINT_TOLERANCE;
}

function floorToStep(value, step) {
  return Math.floor(value / step) * step;
}

function ceilToStep(value, step) {
  return Math.ceil(value / step) * step;
}

function sharedAlignedBookStep(books, orderCellsByInstrument = new Map()) {
  const steps = [];
  for (const book of books) {
    const bookStep = inferredBookStep(book, orderPriceKeys(orderCellsByInstrument.get(book.instrument || "")));
    if (bookStep <= 0) return null;
    steps.push(bookStep);
  }
  if (!steps.length) return null;
  return steps.every(step => step === steps[0]) ? steps[0] : null;
}

function expandWindowForPrices(window, forcePrices, step) {
  if (!forcePrices.length || step <= 0) return window;
  let top = window.top;
  let bottom = top - (window.rowCount - 1) * step;
  for (const price of forcePrices) {
    if (!Number.isFinite(price)) continue;
    if (price > top) top = price;
    if (price < bottom) bottom = price;
  }
  return {
    ...window,
    top,
    rowCount: Math.floor((top - bottom) / step) + 1,
  };
}

function alignedBookLayout(books, orderCellsByInstrument = new Map()) {
  if (hideEmptyLevels || books.length < 2) return null;
  const midpoints = books.map(bookMidpointInt);
  if (midpoints.some(value => value === null) || !closeBookMidpoints(midpoints)) return null;
  const step = sharedAlignedBookStep(books, orderCellsByInstrument);
  if (step === null) return null;

  const allPrices = [];
  const forcePrices = [];
  for (const book of books) {
    allPrices.push(...bookMarketPriceKeys(book));
    const bookOrderPrices = orderPriceKeys(orderCellsByInstrument.get(book.instrument || ""));
    allPrices.push(...bookOrderPrices);
    forcePrices.push(...bookOrderPrices);
  }
  if (!allPrices.length) return null;

  const lowestGrid = floorToStep(Math.min(...allPrices), step);
  const highestGrid = ceilToStep(Math.max(...allPrices), step);
  const maxRows = Math.floor((highestGrid - lowestGrid) / step) + 1;
  const rowCount = Math.min(DENSE_LEVEL_LIMIT, maxRows);
  const averageMidpoint = midpoints.reduce((sum, value) => sum + value, 0) / midpoints.length;
  const center = Math.round(averageMidpoint / step) * step;
  const desiredTop = center + Math.floor((rowCount - 1) / 2) * step;
  const minTop = lowestGrid + (rowCount - 1) * step;
  const maxTop = highestGrid;
  return expandWindowForPrices({
    step,
    top: Math.min(Math.max(desiredTop, minTop), maxTop),
    rowCount,
    midpoint: center,
  }, forcePrices, step);
}

function denseBookAnchorPrice(bestBid, bestAsk, highest, lowest) {
  if (bestBid !== null && bestAsk !== null) return Math.round((bestBid + bestAsk) / 2);
  if (bestBid !== null) return bestBid;
  if (bestAsk !== null) return bestAsk;
  return Math.round((highest + lowest) / 2);
}

function denseBookWindow(prices, step, bestBid, bestAsk, forcePrices = []) {
  const highest = Math.max(...prices);
  const lowest = Math.min(...prices);
  const maxRows = Math.floor((highest - lowest) / step) + 1;
  const rowCount = Math.min(DENSE_LEVEL_LIMIT, maxRows);
  const midpoint = denseBookAnchorPrice(bestBid, bestAsk, highest, lowest);
  const centerOffset = Math.round((highest - midpoint) / step);
  const maxStartOffset = Math.max(0, maxRows - rowCount);
  const startOffset = Math.min(
    Math.max(0, centerOffset - Math.floor((rowCount - 1) / 2)),
    maxStartOffset,
  );
  return expandWindowForPrices({
    top: highest - startOffset * step,
    rowCount,
  }, forcePrices, step);
}

function renderCompactBook(book, meta, orderCellsByPrice = null) {
  const depth = Math.max(book.bids.length, book.asks.length, viewerInstrumentDepth(book.instrument));
  const asks = compactSideRows(book, "ask", depth, meta, orderCellsByPrice);
  const middle = compactMiddleRows(book, meta, orderCellsByPrice);
  const bids = compactSideRows(book, "bid", depth, meta, orderCellsByPrice, asks.length || middle.length ? "book-bid-start" : "");
  return [...asks, ...middle, ...bids];
}

function compactOrderOnlyLevelSide(priceKey, bestBid, bestAsk) {
  if (bestAsk !== null && priceKey >= bestAsk) return "ask";
  if (bestBid !== null && priceKey <= bestBid) return "bid";
  return "";
}

function compactSideRows(book, side, depth, meta, orderCellsByPrice = null, firstRowClass = "") {
  const levels = sideMap((side === "ask" ? book.asks : book.bids).slice(0, depth));
  const bestBid = book.best_bid ? priceInt(book.best_bid.price) : maxMapKey(sideMap(book.bids));
  const bestAsk = book.best_ask ? priceInt(book.best_ask.price) : minMapKey(sideMap(book.asks));
  const marketPrices = marketLevelPriceKeys(book);
  if (orderCellsByPrice) {
    for (const priceKey of orderCellsByPrice.keys()) {
      if (marketPrices.has(priceKey)) continue;
      if (compactOrderOnlyLevelSide(priceKey, bestBid, bestAsk) === side) {
        levels.set(priceKey, null);
      }
    }
  }
  return Array.from(levels.keys())
    .sort((a, b) => b - a)
    .map((priceKey, rowIndex) => {
      const level = levels.get(priceKey);
      const quantity = level?.quantity ?? null;
      const rowClass = rowIndex === 0 ? firstRowClass : "";
      return side === "ask"
        ? bookRow(null, priceFromInt(priceKey), quantity, meta, rowClass, priceKey, "ask", orderCellsByPrice)
        : bookRow(quantity, priceFromInt(priceKey), null, meta, rowClass, priceKey, "bid", orderCellsByPrice);
    });
}

function compactMiddleRows(book, meta, orderCellsByPrice = null) {
  if (!orderCellsByPrice) return [];
  const bestBid = book.best_bid ? priceInt(book.best_bid.price) : maxMapKey(sideMap(book.bids));
  const bestAsk = book.best_ask ? priceInt(book.best_ask.price) : minMapKey(sideMap(book.asks));
  const marketPrices = marketLevelPriceKeys(book);
  return Array.from(orderCellsByPrice.keys())
    .filter(priceKey => !marketPrices.has(priceKey))
    .filter(priceKey => compactOrderOnlyLevelSide(priceKey, bestBid, bestAsk) === "")
    .sort((a, b) => b - a)
    .map(priceKey => bookRow(null, priceFromInt(priceKey), null, meta, "", priceKey, "", orderCellsByPrice));
}

function renderDenseBook(book, meta, layout = null, orderCellsByPrice = null) {
  const bidLevels = sideMap(book.bids);
  const askLevels = sideMap(book.asks);
  const orderPrices = orderPriceKeys(orderCellsByPrice);
  const prices = [...new Set([...bidLevels.keys(), ...askLevels.keys(), ...orderPrices])];
  if (!prices.length) return [];

  const step = layout?.step ?? inferredBookStep(book, orderPrices);
  const bestBid = book.best_bid ? priceInt(book.best_bid.price) : maxMapKey(bidLevels);
  const bestAsk = book.best_ask ? priceInt(book.best_ask.price) : minMapKey(askLevels);
  const { top, rowCount } = layout ?? denseBookWindow(prices, step, bestBid, bestAsk, orderPrices);
  const rows = [];
  let addedBidStart = false;
  for (let i = 0; i < rowCount; i++) {
    const price = top - i * step;
    const bid = bidLevels.get(price);
    const ask = askLevels.get(price);
    const side = ask
      ? "ask"
      : bid
        ? "bid"
        : bestAsk !== null && price >= bestAsk
          ? "ask"
          : bestBid !== null && price <= bestBid
            ? "bid"
            : "";
    const rowClass = !addedBidStart && bestBid !== null && bestAsk !== null && price <= bestBid ? "book-bid-start" : "";
    if (rowClass) addedBidStart = true;
    rows.push(bookRow(bid?.quantity ?? null, priceFromInt(price), ask?.quantity ?? null, meta, rowClass, price, side, orderCellsByPrice));
  }
  return rows;
}

function frameBooks(frame) {
  if (Array.isArray(frame.books) && frame.books.length) return frame.books;
  return frame.book ? [frame.book] : [];
}

function viewerInstruments() {
  if (Array.isArray(trace.viewer_instruments) && trace.viewer_instruments.length) {
    return trace.viewer_instruments;
  }
  return trace.viewer_instrument ? [trace.viewer_instrument] : [];
}

function viewerInstrumentDepth(instrument) {
  const depths = trace?.book_depths || {};
  const depth = depths[instrument || ""];
  if (Number.isFinite(Number(depth))) return Number(depth);
  return Number.isFinite(Number(trace?.book_depth)) ? Number(trace.book_depth) : 0;
}

function bookVisibleRows(book) {
  const emittedDepth = viewerInstrumentDepth(book.instrument);
  if (!tracedTradedInstrumentSet().has(book.instrument || "")) {
    return emittedDepth > 0 ? Math.min(REFERENCE_BOOK_VISIBLE_ROWS, emittedDepth * 2) : REFERENCE_BOOK_VISIBLE_ROWS;
  }
  return Math.min(38, Math.max(10, Math.ceil((emittedDepth || 8) * TRADED_BOOK_VISIBLE_ROW_MULTIPLIER)));
}

function bookViewportHeightPx(visibleRows) {
  return BOOK_HEADER_HEIGHT_PX + BOOK_LEVEL_HEIGHT_PX * visibleRows;
}

function tracedTradedInstrumentSet() {
  if (Array.isArray(trace?.traded_instruments) && trace.traded_instruments.length) {
    return new Set(trace.traded_instruments);
  }
  const instruments = new Set();
  for (const action of simulationActions()) {
    if (action.instrument) instruments.add(action.instrument);
  }
  for (const response of simulationResponses()) {
    if (response.instrument) instruments.add(response.instrument);
  }
  for (const fill of simulationFills()) {
    if (fill.instrument) instruments.add(fill.instrument);
  }
  if (!instruments.size && viewerInstruments().length) instruments.add(viewerInstruments()[0]);
  return instruments;
}

function groupedBooks(books) {
  const tradedInstruments = tracedTradedInstrumentSet();
  const traded = [];
  const reference = [];
  for (const book of books) {
    const target = tradedInstruments.has(book.instrument || "") ? traded : reference;
    target.push(book);
  }
  if (!traded.length && reference.length) {
    traded.push(reference.shift());
  }
  return { traded, reference };
}

function frameUpdatedInstruments(frame) {
  const update = frame.update || {};
  const instruments = new Set();
  if (update.instrument) instruments.add(update.instrument);
  if (Array.isArray(update.packet_instruments)) {
    for (const instrument of update.packet_instruments) {
      if (instrument) instruments.add(instrument);
    }
  }
  return instruments;
}

function orderBookPanelHtml(book, bookIndex, isUpdating) {
  const instrument = book.instrument || "";
  const hasOrderColumn = simulationHasOrdersForInstrument(instrument);
  const cls = ["order-book-panel", isUpdating ? "updating" : "", hasOrderColumn ? "has-orders" : ""].filter(Boolean).join(" ");
  const meta = bookMeta(book);
  const visibleRows = bookVisibleRows(book);
  const style = `${bookPanelStyle(meta, hasOrderColumn)};--book-visible-levels:${visibleRows};--book-viewport-height:${bookViewportHeightPx(visibleRows)}px`;
  const orderCol = hasOrderColumn ? `<col class="book-col-orders">` : "";
  const orderHeader = hasOrderColumn ? `<th>Orders</th>` : "";
  return `<section class="${cls}" data-book-index="${bookIndex}" data-instrument="${escapeHtml(instrument)}" style="${style}">
    <div class="section-title">
      <span class="pill book-instrument">${escapeHtml(instrument)}</span>
      <span class="strategy-position" data-strategy-position hidden title="Current strategy position"></span>
    </div>
    <div class="content book-scroll">
      <table>
        <colgroup><col class="book-col-qty"><col class="book-col-price">${orderCol}</colgroup>
        <thead><tr><th>Qty</th><th>Price</th>${orderHeader}</tr></thead>
        <tbody class="book"></tbody>
      </table>
      <div class="book-marker-layer"></div>
    </div>
  </section>`;
}

function scrollTopForPrice(panel, price) {
  const scroll = panel.querySelector(".book-scroll");
  if (!scroll) return null;
  const rows = Array.from(scroll.querySelectorAll("tbody tr[data-price-int]"));
  let target = null;
  let bestDistance = Infinity;
  for (const row of rows) {
    const distance = Math.abs(Number(row.dataset.priceInt) - price);
    if (distance < bestDistance) {
      target = row;
      bestDistance = distance;
    }
  }
  if (!target) return null;
  return target.offsetTop - scroll.clientHeight / 2 + target.offsetHeight / 2;
}

function setSharedBookScrollTop(scrollTop, root = document) {
  syncingBookScroll = true;
  for (const scroll of root.querySelectorAll(".book-scroll")) {
    scroll.scrollTop = scrollTop;
  }
  syncingBookScroll = false;
}

// A compact ladder's scroll offset means nothing to a dense one, so only a dense ladder's is kept.
let booksRenderedDense = false;

function currentBookScrollTops() {
  const scrollTops = new Map();
  if (hideEmptyLevels || !booksRenderedDense) return scrollTops;
  for (const panel of document.querySelectorAll(".order-book-panel")) {
    const scroll = panel.querySelector(".book-scroll");
    if (scroll) scrollTops.set(panel.dataset.instrument || "", scroll.scrollTop);
  }
  return scrollTops;
}

function clampScrollTop(scroll, scrollTop) {
  const maxScrollTop = Math.max(0, scroll.scrollHeight - scroll.clientHeight);
  return Math.max(0, Math.min(scrollTop, maxScrollTop));
}

function centerBookAtMidpoint(book, panel) {
  if (hideEmptyLevels || !book.best_bid || !book.best_ask) return;
  const midpoint = Math.round((priceInt(book.best_bid.price) + priceInt(book.best_ask.price)) / 2);
  const scrollTop = scrollTopForPrice(panel, midpoint);
  if (scrollTop === null) return;
  const scroll = panel.querySelector(".book-scroll");
  requestAnimationFrame(() => {
    scroll.scrollTop = scrollTop;
  });
}

function restoreBookScrollOrCenter(book, panel, scrollTop = null) {
  if (hideEmptyLevels) return;
  const scroll = panel.querySelector(".book-scroll");
  if (scroll && Number.isFinite(scrollTop)) {
    requestAnimationFrame(() => {
      scroll.scrollTop = clampScrollTop(scroll, scrollTop);
    });
    return;
  }
  centerBookAtMidpoint(book, panel);
}

function centerAlignedBooks(layout, root = document) {
  const firstPanel = root.querySelector(".order-book-panel");
  if (!firstPanel) return;
  const scrollTop = scrollTopForPrice(firstPanel, layout.midpoint);
  if (scrollTop === null) return;
  requestAnimationFrame(() => setSharedBookScrollTop(scrollTop, root));
}

function restoreAlignedBookScrollOrCenter(layout, scrollTop = null, root = document) {
  if (hideEmptyLevels) return;
  const scroll = root.querySelector(".order-book-panel .book-scroll");
  if (scroll && Number.isFinite(scrollTop)) {
    requestAnimationFrame(() => setSharedBookScrollTop(clampScrollTop(scroll, scrollTop), root));
    return;
  }
  centerAlignedBooks(layout, root);
}

function syncBookScroll(source) {
  if (syncingBookScroll) return;
  syncingBookScroll = true;
  const root = source.closest(".book-group-body") || document;
  for (const scroll of root.querySelectorAll(".book-scroll")) {
    if (scroll !== source) scroll.scrollTop = source.scrollTop;
  }
  syncingBookScroll = false;
}

function setupSharedBookScroll(root, aligned) {
  const scrolls = Array.from(root.querySelectorAll(".book-scroll"));
  for (const [index, scroll] of scrolls.entries()) {
    scroll.classList.toggle("shared-scroll-primary", Boolean(aligned) && index === 0);
    scroll.classList.toggle("shared-scroll-follower", Boolean(aligned) && index !== 0);
    scroll.onscroll = aligned ? () => syncBookScroll(scroll) : null;
    scroll.onwheel = aligned && index !== 0
      ? event => {
          event.preventDefault();
          scrolls[0].scrollTop += event.deltaY;
          syncBookScroll(scrolls[0]);
        }
      : null;
  }
}

function scrollBookToTop() {
  const scrolls = Array.from(document.querySelectorAll(".book-scroll"));
  for (const scroll of scrolls) {
    scroll.scrollTop = 0;
  }
  requestAnimationFrame(() => {
    for (const scroll of scrolls) {
      scroll.scrollTop = 0;
    }
  });
}

function signalMarkerTop(price, panel) {
  const scroll = panel.querySelector(".book-scroll");
  if (!scroll) return null;
  const rows = Array.from(scroll.querySelectorAll("tbody tr[data-price-int]"));
  if (!rows.length) return null;
  const signalPrice = priceInt(price);
  if (signalPrice === null) return null;
  const topPrice = Number(rows[0].dataset.priceInt);
  const bottomPrice = Number(rows[rows.length - 1].dataset.priceInt);
  if (signalPrice > topPrice || signalPrice < bottomPrice) return null;

  const scrollRect = scroll.getBoundingClientRect();
  const firstRect = rows[0].getBoundingClientRect();
  const firstCenter = firstRect.top - scrollRect.top + scroll.scrollTop + firstRect.height / 2;
  if (rows.length === 1) return firstCenter;

  const secondRect = rows[1].getBoundingClientRect();
  const secondCenter = secondRect.top - scrollRect.top + scroll.scrollTop + secondRect.height / 2;
  const step = topPrice - Number(rows[1].dataset.priceInt);
  if (step <= 0) return firstCenter;
  return firstCenter + ((topPrice - signalPrice) / step) * (secondCenter - firstCenter);
}

function renderStrategyPosition(frame, book, panel) {
  const badge = panel.querySelector("[data-strategy-position]");
  if (!badge) return;
  const instrument = book.instrument || "";
  const position = simulationPositionsThroughFrame(frame).get(instrument);
  if (position === undefined) {
    badge.hidden = true;
    badge.textContent = "";
    return;
  }
  const shown = formatActionNumber(position);
  badge.hidden = false;
  badge.textContent = `pos ${shown}`;
  badge.title = `Current strategy position for ${instrument || "this order book"}`;
  badge.setAttribute("aria-label", `Current strategy position: ${shown}`);
}

function renderSignalMarkers(frame, panel) {
  const layer = panel.querySelector(".book-marker-layer");
  const scroll = panel.querySelector(".book-scroll");
  if (!layer || !scroll) return;
  layer.innerHTML = "";
  if (hideEmptyLevels) return;

  layer.style.height = `${scroll.scrollHeight}px`;
  const markers = [];
  topLevelSignals().forEach((signal, signalIndex) => {
    const price = signalPriceValue(frame.signals[signal.id]);
    const top = price === null ? null : signalMarkerTop(price, panel);
    if (top === null) return;
    const color = signalColor(signalIndex);
    markers.push(
      `<div class="signal-marker" style="--signal-color:${color}; top:${top}px"></div>`
    );
  });
  layer.innerHTML = markers.join("");
}

function renderBook(book, frame, panel, layout = null, orderCellsByPrice = null, scrollTop = null) {
  const meta = bookMeta(book);
  const visibleOrderCellsByPrice = panel.classList.contains("has-orders")
    ? orderCellsByPrice ?? bookOrderCellsByPrice(frame, book.instrument || "")
    : null;
  const rows = hideEmptyLevels
    ? renderCompactBook(book, meta, visibleOrderCellsByPrice)
    : renderDenseBook(book, meta, layout, visibleOrderCellsByPrice);
  const tbody = panel.querySelector(".book");
  if (!tbody) return;
  tbody.innerHTML = rows.join("");
  renderStrategyPosition(frame, book, panel);
  if (!layout) restoreBookScrollOrCenter(book, panel, scrollTop);
  renderSignalMarkers(frame, panel);
}

function orderCellsByInstrumentForBooks(frame, books) {
  const cells = new Map();
  for (const book of books) {
    const instrument = book.instrument || "";
    if (simulationHasOrdersForInstrument(instrument)) {
      cells.set(instrument, bookOrderCellsByPrice(frame, instrument));
    }
  }
  return cells;
}

function referenceBookRowCount(books) {
  const visibleColumns = Math.min(2, Math.max(1, books.length));
  return Math.max(1, Math.ceil(books.length / visibleColumns));
}

function orderBookGroupHtml(kind, books, updated, orderCellsByInstrument) {
  const bodyStyle = kind === "reference"
    ? ` style="--reference-book-row-count:${referenceBookRowCount(books)}"`
    : "";
  const layout = alignedBookLayout(books, orderCellsByInstrument);
  const bodyClass = ["book-group-body", layout ? "aligned-books" : ""].filter(Boolean).join(" ");
  const panels = books.map(book => (
    orderBookPanelHtml(book, book.index, updated.has(book.instrument))
  )).join("");
  return `<div class="order-book-group ${kind}-book-group" data-book-group="${kind}">
    <div class="${bodyClass}"${bodyStyle}>${panels}</div>
  </div>`;
}

function renderBookGroup(root, frame, books, orderCellsByInstrument, scrollTops) {
  const body = root.querySelector(".book-group-body");
  if (!body) return;
  const layout = alignedBookLayout(books, orderCellsByInstrument);
  for (const panel of body.querySelectorAll(".order-book-panel")) {
    const book = books.find(item => String(item.index) === String(panel.dataset.bookIndex));
    const instrument = book?.instrument || "";
    if (book) renderBook(
      book,
      frame,
      panel,
      layout,
      orderCellsByInstrument.get(instrument),
      scrollTops.get(instrument),
    );
  }
  setupSharedBookScroll(body, layout);
  // Aligned ladders scroll together, so the group's first ladder holds the group's position.
  if (layout) restoreAlignedBookScrollOrCenter(layout, scrollTops.get(books[0]?.instrument || ""), body);
}

function renderOrderBooks(frame) {
  const books = frameBooks(frame).map((book, index) => ({ ...book, index }));
  const updated = frameUpdatedInstruments(frame);
  const orderBooks = $("order-books");
  const scrollTops = currentBookScrollTops();
  if (!books.length) {
    orderBooks.innerHTML = `<section class="order-book-panel"><div class="content">No order books</div></section>`;
    return;
  }
  const orderCellsByInstrument = orderCellsByInstrumentForBooks(frame, books);
  const groups = groupedBooks(books);
  const groupHtml = [
    groups.traded.length
      ? orderBookGroupHtml("traded", groups.traded, updated, orderCellsByInstrument)
      : "",
    groups.reference.length
      ? orderBookGroupHtml("reference", groups.reference, updated, orderCellsByInstrument)
      : "",
  ].join("");
  orderBooks.innerHTML = groupHtml;
  booksRenderedDense = !hideEmptyLevels;
  for (const group of orderBooks.querySelectorAll("[data-book-group]")) {
    const booksInGroup = group.dataset.bookGroup === "traded" ? groups.traded : groups.reference;
    renderBookGroup(group, frame, booksInGroup, orderCellsByInstrument, scrollTops);
  }
}
