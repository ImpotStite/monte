// The monte wordmark and its "m", drawn in the current text colour so they
// follow the theme. Same outlines as the docs site and the LiveViewer.

import { useId, useLayoutEffect, useRef, type RefObject } from "react";
import { BAYER, BAND, easeOut } from "../ds/dither.ts";
import { MOVE_MS, reducedMotion } from "../ds/motion.ts";

/** The letters after the "m", kept apart so the wordmark can fold to its "m". */
export const REST_PATH = "M727.5 0.5L725 4.5L724.5 61.5L720.5 65L694.5 65.2L690.5 67.5L690 97.5L692.5 100.5L694.5 101L720.5 101.2L724.8 105.5L725 205.5L726.2 208.5L729.5 210.2L754.5 210.2L758.5 211.5L760.5 216.5L760.5 237.5L761.5 240.5L763.5 242L793.5 241.8L796 238.5L796 211.5L794.8 208.5L791.5 206.8L764.5 206.5L762.5 205.5L760.8 202.5L760.5 106.5L763.5 101.8L767.5 100.8L827.5 100.8L829.5 99.8L831.2 95.5L830.8 68.5L829.5 66.5L825.5 65.2L763.5 64.5L761 61.5L760.5 58.5L759.8 2.5L756.5 0ZM330.5 65.5L326.5 66.5L322.5 69.2L295.2 96.5L291.2 103.5L291.2 207.5L295.5 210.2L316.5 210.2L320.5 211.5L322.8 215.5L323.2 239.5L326.5 242L429.5 242L432.5 240.8L463.8 210.5L467.5 203.5L467.8 101.5L466.8 99.5L462.5 97.2L438.5 96.5L435.8 91.5L435.8 69.5L432.5 65.5ZM532.5 65.2L528.5 68.5L528.2 92.5L527 95.5L523.5 97.2L500.5 97.2L498.2 98.5L496.5 102.5L496.5 236.5L498.5 241.5L528.5 242L530.5 241.2L532 238.5L532.2 105.5L533.5 102.5L536.5 101L633.5 101L636.5 102.5L637.8 105.5L638.2 239.5L641.5 242L669.5 242L672.5 240.5L673.2 104.5L669.8 97.5L641.5 69.2L634.5 65.5ZM886.5 65.5L879.5 68.5L849.5 98.5L847.5 102.5L847.2 206.5L849.5 209.5L851.5 210L873.5 210L877.2 211.5L878.8 214.5L879 238.5L882.5 241.8L988.5 241.8L990.5 240.5L991.8 237.5L991.8 210.5L988.5 206.8L887.5 206.5L884.5 205.5L882.8 202.5L883 182.5L884.5 179.8L886.5 178.8L1019.5 178.8L1021.5 178L1024 174.5L1023.8 100.5L1021.5 97.5L1019.5 97L994.5 96.5L991.8 92.5L991.8 69.5L988.5 65.5ZM330 101.5L425.5 100.8L430.5 102.5L432.2 106.5L432.2 200.5L431.5 203.5L429.5 205.5L426.5 206.8L332.5 206.8L328.5 205.5L326.2 200.5L326.2 107.5L327.5 103.5ZM885.2 101.5L984.5 101L987.2 102.5L988.5 106.5L988.2 139.5L986.5 141.8L983.5 143L885.5 142.5L883 139.5L882.5 127.5L882.5 105.5Z";

/** The "m" alone, square-ish: favicon and tab icon. Its box is GLYPH_VIEWBOX. */
export const GLYPH_PATH = "M34.5 65.5L28.5 68.5L21.5 75.2L3.2 93.5L0.2 99.5L0 235.5L1.2 239.5L3.5 241.5L31.5 241.8L34.2 239.5L35.5 236.5L35.5 107.5L38.5 102.2L42.5 100.8L103.5 100.8L106.5 101.5L109.8 105.5L110.2 235.5L112.5 240.5L116.5 242L141.5 241.8L145.5 238.5L146 106.5L147 103.5L151.5 100.8L217.5 101.5L220.8 105.5L221.2 107.5L221.2 236.5L222.5 239.5L226.5 242L256.2 241.5L255.8 101.5L254.5 99.2L251.5 97.5L232.5 97.2L227.5 95.5L225.2 90.5L224.8 70.5L221.5 66.5L216.5 65.2L180.5 65.2L177.5 66.2L150.5 91.8L147.5 93.8L144.5 94L140.5 92.5L116.5 68.5L112.5 66L107.5 65Z";
export const GLYPH_VIEWBOX = "-10 25 276 257";

/**
 * The wordmark. Where the bar is narrow it folds to its "m": the box narrows
 * to the first letter while the others fade, so the mark stays the same
 * object rather than swapping for another.
 */
export function BrandMark({ height = 18 }: { height?: number }) {
  const mark = useRef<SVGSVGElement>(null);
  const letters = useRef<SVGGElement>(null);
  const maskId = `brand-intro-${useId().replace(/[^a-zA-Z0-9_-]/g, "")}`;
  useIntro(mark, letters, maskId);
  return (
    <span className="brand__word" style={{ ["--brand-height" as string]: `${height}px` }}>
      <svg ref={mark} className="brand__mark" height={height} width={Math.round(height * 1024 / 242)} viewBox="0 0 1024 242" fill="currentColor" aria-hidden="true">
        <g ref={letters}>
          <path fillRule="evenodd" clipRule="evenodd" d={GLYPH_PATH} />
          <path className="brand__rest" fillRule="evenodd" clipRule="evenodd" d={REST_PATH} />
        </g>
      </svg>
    </span>
  );
}

// ---- Arrival ----
// When the console loads, the wordmark is printed in from left to right
// through an ordered dither, the way a pixel display fills in a gradient:
// a soft front sweeps across, and inside it each small cell switches on once
// the front passes its own threshold, so the letters arrive as a grain that
// settles into solid strokes. It suits letters cut on a pixel grid, and
// plays once per load.
//
// The grain is an SVG mask of cells inside the mark itself, switched on in
// place. No image is made per frame: a browser that decodes images
// asynchronously (WebKit does) would show frames with no mask at all.

const SVG_NS = "http://www.w3.org/2000/svg";
const VIEW = { w: 1024, h: 242 };
/** A dither cell, in CSS pixels: about a ninth of the wordmark's height. */
const CELL_PX = 2;
const DELAY_MS = 120;
const DURATION_MS = MOVE_MS;

let introPlayed = false;

function useIntro(svgRef: RefObject<SVGSVGElement | null>, lettersRef: RefObject<SVGGElement | null>, maskId: string) {
  useLayoutEffect(() => {
    const svg = svgRef.current;
    const letters = lettersRef.current;
    if (!svg || !letters || introPlayed || reducedMotion()) return;
    introPlayed = true;
    const run = printIn(svg, letters, maskId);
    return () => {
      // Unmounted before it finished (React runs effects twice in development):
      // the next mount plays it instead.
      if (!run.done()) introPlayed = false;
      run.stop();
    };
  }, [svgRef, lettersRef, maskId]);
}

/**
 * Prints `letters` (inside `svg`, whose box is the wordmark's 1024 × 242) in
 * through the grain, left to right, as the console's wordmark arrives. Ends
 * with the plain mark; `stop` ends it there at once.
 */
export function printIn(svg: SVGSVGElement, letters: SVGGElement, maskId: string, { delayMs = DELAY_MS, durationMs = DURATION_MS } = {}) {
  let finished = false;
  let frame = 0;
  let defs: SVGDefsElement | null = null;
  const finish = () => {
    finished = true;
    letters.removeAttribute("mask");
    defs?.remove();
  };
  const run = { done: () => finished, stop: () => { cancelAnimationFrame(frame); finish(); } };
  const box = svg.getBoundingClientRect();
  if (!box.width || !box.height) {
    finished = true;
    return run;
  }
  const cols = Math.ceil(box.width / CELL_PX);
  const rows = Math.ceil(box.height / CELL_PX);
  const cellW = VIEW.w / cols;
  const cellH = VIEW.h / rows;

  // Every cell, with the point of the sweep at which it switches on: the
  // front reaches its column, then its own share of the band.
  const mask = document.createElementNS(SVG_NS, "mask");
  mask.setAttribute("id", maskId);
  mask.setAttribute("maskUnits", "userSpaceOnUse");
  mask.setAttribute("x", "0");
  mask.setAttribute("y", "0");
  mask.setAttribute("width", String(VIEW.w));
  mask.setAttribute("height", String(VIEW.h));
  const cells: { el: SVGRectElement; at: number }[] = [];
  for (let c = 0; c < cols; c++) {
    for (let r = 0; r < rows; r++) {
      const rect = document.createElementNS(SVG_NS, "rect");
      // A hair of overlap, so neighbouring cells leave no seam once all are on.
      rect.setAttribute("x", (c * cellW - 0.25).toFixed(2));
      rect.setAttribute("y", (r * cellH - 0.25).toFixed(2));
      rect.setAttribute("width", (cellW + 0.5).toFixed(2));
      rect.setAttribute("height", (cellH + 0.5).toFixed(2));
      rect.setAttribute("fill", "#fff");
      rect.setAttribute("visibility", "hidden");
      mask.appendChild(rect);
      cells.push({ el: rect, at: (c + 0.5) / cols + BAND * BAYER[(r % 4) * 4 + (c % 4)] });
    }
  }
  // Switched on in order, so each frame only touches the cells it adds.
  cells.sort((a, b) => a.at - b.at);
  defs = document.createElementNS(SVG_NS, "defs");
  defs.appendChild(mask);
  svg.insertBefore(defs, svg.firstChild);
  // Hidden until the first frame, so the finished mark never shows first.
  letters.setAttribute("mask", `url(#${maskId})`);

  let next = 0;
  const start = performance.now() + delayMs;
  const draw = (now: number) => {
    const progress = easeOut(Math.min(1, Math.max(0, (now - start) / durationMs)));
    // The front starts off the left edge and leaves past the right one.
    const front = progress * (1 + BAND);
    while (next < cells.length && cells[next].at <= front) cells[next++].el.removeAttribute("visibility");
    if (progress < 1) frame = requestAnimationFrame(draw);
    else finish();
  };
  frame = requestAnimationFrame(draw);
  return run;
}
