// The markets workspace: ladders the operator chooses, arranges and sizes.
// The layout is saved, so the screen comes back the way it was left.

import { useState } from "react";
import type React from "react";
import { isStopped } from "../../lib/health.ts";
import { parseMarket } from "../../lib/market.ts";
import {
  Button, EmptyState, Kbd, MenuItem, MenuLabel, Grip, IconButton, cx, PageHeader, Popover, ScrollRow, SearchField, Segmented, Stepper, useConfirm, useReorder, useToast, type Reorderable,
} from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { LEVELS, MARKET_WINDOWS, dataNow, now, tradedInstruments, workspace, setWorkspace, setPref, state, strategyInstruments, useTopics, type MarketView } from "../../lib/store.ts";
import { telemetry } from "../../lib/health.ts";
import { strategiesOn } from "../../lib/ownOrders.ts";
import { LadderCard, bookDecimals, cardStrategy, toggleExpanded } from "../books/Ladder.tsx";
import { midText } from "../books/marks.tsx";
import { MarketCanvas } from "../books/MarketCanvas.tsx";
import { MarketName, VenueLogo } from "../assets/MarketIdentity.tsx";
import { venueName } from "../../lib/market.ts";
import { InstrumentViews } from "./InstrumentViews.tsx";
import { addPanels } from "./panels.ts";
import "./markets.css";

const VIEWS: { value: MarketView; label: string; title: string }[] = [
  { value: "ladders", label: "Ladders", title: "Order books; open a card's chart to see it over time" },
  { value: "price", label: "Price", title: "Every instrument as a price chart" },
  { value: "both", label: "Both", title: "Every book on its price grid with its chart" },
];

/** Markets with a running strategy first, keeping their order otherwise. */
function tradedFirst(panels: { instrument: string }[]) {
  const live = (instrument: string) => strategiesOn(instrument).some(s => !isStopped(s.mode));
  return [...panels.filter(p => live(p.instrument)), ...panels.filter(p => !live(p.instrument))];
}

/** A market as a price chart only. */
function PriceTile({ instrument, actions, reorder }: {
  instrument: string;
  actions: React.ReactNode;
  reorder: Reorderable;
}) {
  const book = state.books.get(instrument);
  const strategyId = cardStrategy(instrument);
  const fair = strategyId ? state.strategies.get(strategyId)?.actors?.find(a => a.instrument === instrument && a.fair_value_is_valid) : undefined;
  const fv = fair ? Number(fair.fair_value_number ?? fair.fair_value) : NaN;
  const mid = Number(book?.mid);
  const offset = Number.isFinite(fv) && mid > 0 ? ((fv - mid) / mid) * 1e4 : null;
  const decimals = bookDecimals(book, state.market.get(instrument)?.tick);
  return (
    <section className="price-tile" aria-label={instrument}>
      <header className="price-tile__head ds-movable" {...reorder.handle}>
        <Grip {...reorder.grip} />
        <MarketName instrument={instrument} size="sm" />
        <ScrollRow as="span" className="price-tile__facts" data-selectable>
          {book?.spread_bps != null ? <span data-tip="Spread"><span className="sr-only">Spread </span>{f.bps(book.spread_bps, 1)}</span> : null}
          {offset != null ? <span className={offset >= 0 ? "pos" : "neg"} data-tip="Fair value against the mid, in bps"><span className="sr-only">Fair value against the mid in bps </span>Δ {f.signed(offset, 1)}</span> : null}
        </ScrollRow>
        <span className="ladder-card__end">{actions}</span>
      </header>
      <MarketCanvas
        className="market-canvas market-canvas--tile"
        label={`${instrument} price over time`}
        entry={state.market.get(instrument)}
        strategies={strategyId ? [strategyId] : null}
        windowMs={state.prefs.marketWindow}
        nowMs={now()}
        showOrders={state.prefs.marketOrders}
        layout={{ kind: "free" }}
        format={value => f.price(value, decimals)}
      />
    </section>
  );
}

function Catalog({ onDone }: { onDone: () => void }) {
  useTopics("instruments", "books");
  const toast = useToast();
  const [query, setQuery] = useState("");
  const inWorkspace = new Set(workspace().map(panel => panel.instrument));
  const groups = new Map<string, string[]>();
  for (const instrument of Array.from(state.instruments).sort()) {
    if (query && !instrument.toLowerCase().includes(query.trim().toLowerCase())) continue;
    const { venue } = parseMarket(instrument);
    groups.set(venue, (groups.get(venue) ?? []).concat(instrument));
  }
  const selected = state.prefs.selected ? state.strategies.get(state.prefs.selected) : null;
  return (
    <div className="catalog">
      <SearchField value={query} onChange={setQuery} placeholder="Search instruments" aria-label="Search instruments" autoFocus />
      {selected ? (
        <button
          type="button"
          className="catalog__preset"
          onClick={() => {
            const count = addPanels(strategyInstruments(selected));
            toast(count ? `Added ${count} ${f.plural(count, "instrument")}` : "Those instruments are already open", "ok", 2000);
            onDone();
          }}
        >
          <b>Instruments of {f.strategyName(selected.strategy_id)}</b>
          <span className="muted">Every instrument it trades or reads as a reference</span>
        </button>
      ) : null}
      <div className="catalog__list">
        {groups.size === 0 ? <EmptyState size="inline" className="catalog__none" title="No instruments match" /> : null}
        {Array.from(groups).map(([venue, instruments]) => (
          <div key={venue} role="group" aria-label={venue}>
            <MenuLabel className="catalog__venue" icon={<VenueLogo venue={venue} size={14} />}>{venueName(venue)}</MenuLabel>
            {instruments.map(instrument => {
              const added = inWorkspace.has(instrument);
              const book = state.books.get(instrument);
              return (
                <MenuItem key={instrument} disabled={added} onClick={() => addPanels([instrument])} aside={added ? "Added" : book ? midText(book.mid, bookDecimals(book, state.market.get(instrument)?.tick)) : ""}>
                  <MarketName instrument={instrument} size="sm" />
                </MenuItem>
              );
            })}
          </div>
        ))}
      </div>
    </div>
  );
}

export function MarketsPage() {
  useTopics("books", "prefs", "strategies", "tick");
  const [catalogOpen, setCatalogOpen] = useState(false);
  const toast = useToast();
  const panels = workspace();
  // Where an empty view can start: each book is streamed while it is open, so only what trades now.
  const traded = panels.length ? [] : [...new Set([...state.strategies.values()].filter(s => telemetry(s, dataNow()).state === "online").flatMap(s => tradedInstruments(s)))].sort();

  const reorder = useReorder<HTMLDivElement>({
    count: panels.length,
    label: index => panels[index]?.instrument ?? "",
    onMove: (from, to) => {
      // A drop can finish after the operator has switched views.
      if (workspace() !== panels) return;
      const next = panels.slice();
      const [moved] = next.splice(from, 1);
      next.splice(to, 0, moved);
      setWorkspace(next);
    },
  });

  const view = state.prefs.marketView;
  const charts = view !== "ladders";
  const reorderTo = (next: { instrument: string }[]) => {
    const changed = next.some((panel, i) => panel.instrument !== panels[i]?.instrument);
    if (changed) setWorkspace(next);
    toast(changed ? "Reordered" : "Already in that order", "info", 1500);
  };
  const confirm = useConfirm();
  const addButton = (
    <Button variant="primary" icon="plus" aria-expanded={catalogOpen} data-shortcut="add" data-tip="Add an instrument" data-kbd="a" onClick={() => setCatalogOpen(!catalogOpen)}>Add instrument</Button>
  );

  return (
    <div className="page">
      <PageHeader
        title="Instruments"
        subtitle={panels.length ? `${panels.length} ${f.plural(panels.length, "instrument")}` : undefined}
        actions={
          <>
            {panels.length > 0 && view !== "price" && <Stepper label="Levels" value={state.prefs.levels} min={LEVELS.min} max={LEVELS.max} onChange={value => setPref("levels", value)} />}
            {panels.length ? (
              <Button
                variant="ghost"
                onClick={async () => {
                  // The workspace took a while to arrange and there is no undo.
                  const ok = await confirm({
                    title: `Clear “${state.prefs.instrumentViews.active}”?`,
                    body: `Remove all ${panels.length} ${f.plural(panels.length, "instrument")} from this view? Other views stay unchanged.`,
                    confirmLabel: "Remove all",
                  });
                  if (!ok || workspace() !== panels) return;
                  setWorkspace([]);
                  toast(`Cleared ${panels.length} ${f.plural(panels.length, "book")}`, "info", 2500);
                }}
              >
                Clear
              </Button>
            ) : null}
            <Popover open={catalogOpen} onClose={() => setCatalogOpen(false)} label="Add instrument" trigger={addButton}>
              <Catalog onDone={() => setCatalogOpen(false)} />
            </Popover>
          </>
        }
      />
      <InstrumentViews views={state.prefs.instrumentViews} />
      {panels.length ? (
        <ScrollRow className="markets-toolbar" role="toolbar" aria-label="Markets view">
          <Segmented label="Display mode" value={view} onChange={value => setPref("marketView", value)} options={VIEWS} />
          <span className="markets-toolbar__sep" aria-hidden="true" />
          <Segmented label="Chart window" value={state.prefs.marketWindow} onChange={value => setPref("marketWindow", value)} options={MARKET_WINDOWS.map(w => ({ ...w, title: `The last ${w.label.replace("m", " min")}` }))} />
          <span className="markets-toolbar__sep" aria-hidden="true" />
          <Button
            size="sm"
            variant={state.prefs.marketOrders ? "secondary" : "ghost"}
            icon="orders"
            aria-pressed={state.prefs.marketOrders}
            data-tip="Our orders' lifetimes and fills on the charts"
            onClick={() => setPref("marketOrders", !state.prefs.marketOrders)}
          >
            Orders
          </Button>
          <span className="markets-toolbar__sep" aria-hidden="true" />
          <span className="markets-toolbar__group" role="group" aria-label="Sort instruments">
            <Button size="sm" variant="ghost" data-tip="Sort the open instruments by name" onClick={() => reorderTo([...panels].sort((a, b) => a.instrument.localeCompare(b.instrument)))}>A–Z</Button>
            <Button size="sm" variant="ghost" data-tip="Instruments a trading strategy uses first, keeping their order otherwise" onClick={() => reorderTo(tradedFirst(panels))}>Traded first</Button>
          </span>
        </ScrollRow>
      ) : null}
      {panels.length === 0 ? (
        <div className="markets-empty">
          <EmptyState
            icon="markets"
            title="Build your instrument view"
            action={traded.length ? <Button size="sm" onClick={() => addPanels(traded)}>{`Add the ${traded.length} your strategies trade`}</Button> : undefined}
          >
            Search for one with <Kbd>A</Kbd>, or start from what is trading now.
          </EmptyState>
        </div>
      ) : (
        <div ref={reorder.container} className={cx("ladder-grid", "markets", view === "price" && "markets--price")} style={{ "--markets-cols": Math.min(4, Math.max(2, panels.length)) } as React.CSSProperties}>
          {panels.map((panel, index) => {
            // Removes by name from the workspace as it is when clicked, not by a
            // position that may have changed since the card was drawn.
            const remove = (
              <IconButton
                icon="close"
                size="sm"
                variant="ghost"
                label={`Remove ${panel.instrument}`}
                onPointerDown={event => event.stopPropagation()}
                onClick={() => setWorkspace(workspace().filter(p => p.instrument !== panel.instrument))}
              />
            );
            const handles = { handle: reorder.handle(index), grip: reorder.grip(index) };
            const expanded = view === "both" || state.prefs.expanded.includes(panel.instrument);
            return (
              <div key={panel.instrument} className={cx("markets__slot", view !== "price" && expanded && "markets__slot--wide")} data-reorder-item data-instrument={panel.instrument} tabIndex={-1} aria-label={panel.instrument}>
                {view === "price" ? (
                  <PriceTile instrument={panel.instrument} actions={remove} reorder={handles} />
                ) : (
                  <LadderCard
                    instrument={panel.instrument}
                    levels={state.prefs.levels}
                    reorder={handles}
                    expanded={expanded}
                    onToggleChart={charts ? undefined : () => toggleExpanded(panel.instrument)}
                    actions={remove}
                  />
                )}
              </div>
            );
          })}
        </div>
      )}
      <div className="sr-only" aria-live="assertive">{reorder.message}</div>
    </div>
  );
}
