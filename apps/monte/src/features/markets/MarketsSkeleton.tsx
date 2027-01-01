import type { CSSProperties } from "react";
import { Bone, PageHeader, ScrollRow, Skeleton, Tabs, cx } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { state, workspace } from "../../lib/store.ts";
import { BookBone, PriceBone } from "../books/BookSkeleton.tsx";
import "./markets.css";

/** The instruments page before it is here: the operator's own view of it, card by card. */
export function MarketsSkeleton() {
  const { marketView: view, levels, expanded, instrumentViews: views } = state.prefs;
  const panels = workspace();
  return (
    <Skeleton label="instruments" className="page">
      <PageHeader
        title="Instruments"
        subtitle={panels.length ? `${panels.length} ${f.plural(panels.length, "instrument")}` : undefined}
        actions={<><Bone w={panels.length ? 130 : 0} h={30} round /><Bone w={165} h={36} round /></>}
      />
      <div className="instrument-views">
        <Tabs
          label="Instrument views"
          value={views.active}
          onChange={() => {}}
          items={views.items.map(item => ({
            value: item.name, label: <span className="instrument-views__name">{item.name}</span>,
            badge: <span className="subtle num">{item.panels.length}</span>,
          }))}
        />
      </div>
      {panels.length ? (
        <>
          <ScrollRow className="markets-toolbar">
            {[163, 159, 100, 162].map(width => <Bone key={width} w={width} h={30} round />)}
          </ScrollRow>
          <div className={cx("markets", "markets--bones", view === "price" && "markets--price")} style={{ "--markets-cols": Math.min(4, Math.max(2, panels.length)) } as CSSProperties}>
            {panels.map(({ instrument }) => {
              const wide = view === "both" || (view === "ladders" && expanded.includes(instrument));
              return (
                <div key={instrument} className={cx("markets__slot", wide && "markets__slot--wide-bones")}>
                  {view === "price" ? <PriceBone instrument={instrument} /> : <BookBone instrument={instrument} levels={levels} wide={wide} />}
                </div>
              );
            })}
          </div>
        </>
      ) : <div className="markets-empty markets-empty--bones" />}
    </Skeleton>
  );
}
