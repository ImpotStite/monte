// A book before it is here, as tall as the book of that many levels.

import { Bone, ChartBone, cx } from "../../ds/index.ts";
import { parseMarket, venueName } from "../../lib/market.ts";
import { gridHeight } from "../../lib/priceGrid.ts";
import "./bookSkeleton.css";

/** More rows than fit a screen are only height. */
const DRAWN = 40;

export function BookRows({ levels, rowPx }: { levels: number; rowPx: number }) {
  const side = (offset: number) => (
    <div style={{ height: levels * rowPx }}>
      {Array.from({ length: Math.min(levels, DRAWN) }, (_, i) => (
        <span key={i} className="book-bones__row" style={{ height: rowPx }}><span /><Bone w={56} /><Bone w={28 + (((i + offset) * 17) % 23)} /></span>
      ))}
    </div>
  );
  return (
    <div className="book-bones" aria-hidden="true">
      <span className="book-bones__row book-bones__head"><span>Ours</span><span>Price</span><span>Size</span><span>Trades</span></span>
      {side(0)}
      <span className="book-bones__spread"><Bone w={84} /><Bone w={72} /></span>
      {side(5)}
    </div>
  );
}

/** A card of the workspace. `wide`: its price grid beside its chart. */
export function BookBone({ instrument, levels, wide }: { instrument: string; levels: number; wide?: boolean }) {
  const market = parseMarket(instrument);
  return (
    <div className="book-bone">
      <div className="book-bone__head">
        <span className="book-bone__title">
          <Bone w={28} h={28} round />
          <span className="book-bone__names"><b>{market.pair || instrument}</b><span>{venueName(market.venue)}</span></span>
        </span>
        <span className="book-bone__facts"><Bone w={76} /><Bone w={150} h={22} /></span>
      </div>
      {wide ? <div className="book-bone__wide" style={{ height: gridHeight(levels) + 52 }}><ChartBone /></div> : <BookRows levels={levels} rowPx={24} />}
    </div>
  );
}

/** A market as a price chart only. */
export function PriceBone({ instrument }: { instrument: string }) {
  const market = parseMarket(instrument);
  return (
    <div className={cx("book-bone", "book-bone--price")}>
      <div className="book-bone__line"><Bone w={20} h={20} round /><b>{market.pair || instrument}</b></div>
      <ChartBone height={220} />
    </div>
  );
}
