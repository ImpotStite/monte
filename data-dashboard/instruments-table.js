"use strict";

// The instruments table's rows, filters, and sorting, shared with its tests.
const InstrumentsTable = (() => {
  const family = typeof instrumentFamily === "function"
    ? instrumentFamily : require("./instrument-family").instrumentFamily;
  const DAY_NS = 86_400_000_000_000;
  // The newest segments reach the index 15 to 30 minutes late, so a market
  // recorded without a break shows about 98%, not 100%.
  const FULL_PCT = 95;

  // One row per instrument from /api/instruments. `status` is "none" without
  // data in the last 24 hours in any colo, "partial" when the best colo's
  // coverage is known to be short, else "ok".
  function buildRows(data, coverage = null) {
    return data.instruments.map(({ id, colos }) => {
      const last = Math.max(...Object.values(colos).map(colo => colo.last_ns));
      const pcts = coverage?.[id] || null;
      const best = pcts ? Math.max(...Object.values(pcts)) : null;
      const dot = id.indexOf(".");
      const recent = last > data.generated_at_ns - DAY_NS;
      return {
        id, colos, pcts, best, last,
        exchange: id.slice(0, dot),
        symbol: id.slice(dot + 1),
        family: family(id.slice(dot + 1), id.slice(0, dot)),
        status: !recent ? "none" : best !== null && best < FULL_PCT ? "partial" : "ok",
      };
    });
  }

  // Every word of the search must appear in the ID, in any order. Each other
  // filter is null for everything, or a Set of the values to keep.
  const FILTERS = ["exchange", "family", "status"];
  function filterRows(rows, { search = "", ...filters } = {}) {
    const words = search.toUpperCase().split(/\s+/).filter(Boolean);
    return rows.filter(row => FILTERS.every(key => !filters[key] || filters[key].has(row[key]))
      && words.every(word => row.id.toUpperCase().includes(word)));
  }

  // The values one filter offers. Counts reflect the other filters, so a
  // value they rule out stays listed with 0. Short lists put the biggest first.
  function filterOptions(rows, filters, key) {
    const counts = new Map(rows.map(row => [row[key], 0]));
    for (const value of filters[key] || []) counts.set(value, 0);
    for (const row of filterRows(rows, { ...filters, [key]: null })) counts.set(row[key], counts.get(row[key]) + 1);
    const byLabel = (a, b) => a[0].localeCompare(b[0], undefined, { numeric: true });
    return [...counts].sort(counts.size < 20 ? (a, b) => b[1] - a[1] || byLabel(a, b) : byLabel);
  }

  // Sorts by each { key, descending } in turn, then by ID.
  function sortRows(rows, sorts) {
    const compare = sorts.map(({ key, descending }) => comparator(key, descending));
    return [...rows].sort((a, b) => {
      for (const next of compare) {
        const order = next(a, b);
        if (order) return order;
      }
      return a.id < b.id ? -1 : 1;
    });
  }

  function comparator(key, descending = false) {
    const value = {
      symbol: row => row.symbol,
      exchange: row => row.exchange,
      status: row => ["none", "partial", "ok"].indexOf(row.status),
      last: row => row.last,
    }[key] || (row => row.pcts?.[key.slice(5)] ?? (row.colos[key.slice(5)] ? 0 : -1));
    const sign = descending ? -1 : 1;
    return (a, b) => {
      const x = value(a), y = value(b);
      if (typeof x === "string") return sign * x.localeCompare(y, undefined, { numeric: true });
      return x === y ? 0 : x < y ? -sign : sign;
    };
  }

  function duration(ns) {
    const minutes = Math.max(0, Math.floor(ns / 60_000_000_000));
    if (minutes < 60) return `${minutes}m`;
    if (minutes < 48 * 60) return `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
    return `${Math.floor(minutes / 1440)}d`;
  }

  function utc(ns) {
    return `${new Date(ns / 1_000_000).toISOString().slice(0, 16).replace("T", " ")}Z`;
  }

  function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, char =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);
  }

  return { DAY_NS, FILTERS, FULL_PCT, buildRows, filterRows, filterOptions, sortRows, duration, utc, esc };
})();

if (typeof module !== "undefined") module.exports = InstrumentsTable;
