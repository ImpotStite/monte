// A picture printed in the way the wordmark is: a soft front sweeps across
// from the left and, inside it, each small cell switches on once the front
// passes its own threshold in a 4 × 4 Bayer matrix. The grain is only the
// arrival; once the front has passed, the picture is drawn plain.

import { reducedMotion } from "./motion.ts";

/** The 4 × 4 Bayer matrix as thresholds between 0 and 1. */
export const BAYER = [0, 8, 2, 10, 12, 4, 14, 6, 3, 11, 1, 9, 15, 7, 13, 5].map(v => (v + 0.5) / 16);

/** Width of the arriving front, as a share of the picture. */
export const BAND = 0.45;
export const easeOut = (t: number) => 1 - Math.pow(1 - t, 3);

/**
 * Paints the picture at `t` seconds on a canvas of `w` × `h` units: white is
 * ink and its alpha how much. The canvas is already scaled: draw in those units.
 */
export type Painter = (ctx: CanvasRenderingContext2D, t: number) => void;

export interface RevealOptions {
  /** The picture's own units, which the painter draws in. */
  w: number;
  h: number;
  /** A cell of the arriving grain, in CSS pixels. */
  cell: number;
  /** How long the arrival takes, in ms, and how long it waits to start. */
  arriveMs?: number;
  delayMs?: number;
  /** Keep drawing after the arrival, for a picture that moves. */
  animate?: boolean;
}

/**
 * Runs a picture on `canvas`, revealed through the grain, until the returned
 * stop is called. The ink is the canvas's own CSS colour, sampled on each
 * resize, theme or tone change. With reduced motion it is
 * shown at once and holds still.
 */
export function runReveal(canvas: HTMLCanvasElement, paint: Painter, options: RevealOptions): () => void {
  const screen = canvas.getContext("2d");
  if (!screen) return () => {};
  const still = reducedMotion();
  const arriveMs = still ? 0 : options.arriveMs ?? 900;
  const box = canvas.getBoundingClientRect();
  const cssW = box.width || options.w;
  const cssH = box.height || options.h;
  const dpr = Math.min(2, window.devicePixelRatio || 1);
  canvas.width = Math.round(cssW * dpr);
  canvas.height = Math.round(cssH * dpr);
  const ink = getComputedStyle(canvas).color;
  const cols = still ? 0 : Math.max(1, Math.round(cssW / options.cell));
  const rows = Math.max(1, Math.round(cssH / options.cell));
  const cellW = canvas.width / cols;
  const cellH = canvas.height / rows;
  // Each cell with the point of the sweep at which it switches on.
  const cells: { x: number; y: number; w: number; h: number; at: number }[] = [];
  for (let col = 0; col < cols; col++) {
    for (let row = 0; row < rows; row++) {
      // On whole pixels, so cells not yet on leave no faint seams between them.
      const x = Math.round(col * cellW);
      const y = Math.round(row * cellH);
      cells.push({ x, y, w: Math.round((col + 1) * cellW) - x, h: Math.round((row + 1) * cellH) - y, at: (col + 0.5) / cols + BAND * BAYER[(row % 4) * 4 + (col % 4)] });
    }
  }

  const begin = performance.now();
  let frame = 0;
  let stopped = false;
  let last = -Infinity;
  const draw = (now: number) => {
    if (stopped || document.hidden) return;
    if (now - last < 1000 / 24 - 1) {
      frame = requestAnimationFrame(draw);
      return;
    }
    last = now;
    const elapsed = now - begin;
    const progress = arriveMs ? easeOut(Math.min(1, Math.max(0, elapsed - (options.delayMs ?? 0)) / arriveMs)) : 1;
    screen.globalCompositeOperation = "source-over";
    screen.setTransform(1, 0, 0, 1, 0, 0);
    screen.clearRect(0, 0, canvas.width, canvas.height);
    screen.setTransform(canvas.width / options.w, 0, 0, canvas.height / options.h, 0, 0);
    paint(screen, still ? 0 : elapsed / 1000);
    // The painter's white becomes the ink, keeping its alpha.
    screen.setTransform(1, 0, 0, 1, 0, 0);
    screen.globalCompositeOperation = "source-in";
    screen.fillStyle = ink;
    screen.fillRect(0, 0, canvas.width, canvas.height);
    if (progress < 1) {
      // Cells the front has not switched on yet stay empty.
      const front = progress * (1 + BAND);
      screen.globalCompositeOperation = "destination-out";
      screen.fillStyle = "#000";
      for (const cell of cells) if (cell.at > front) screen.fillRect(cell.x, cell.y, cell.w, cell.h);
    }
    screen.globalCompositeOperation = "source-over";
    if (!still && (options.animate || progress < 1)) frame = requestAnimationFrame(draw);
  };
  const resume = () => {
    cancelAnimationFrame(frame);
    if (!document.hidden) frame = requestAnimationFrame(draw);
  };
  document.addEventListener("visibilitychange", resume);
  resume();
  return () => {
    document.removeEventListener("visibilitychange", resume);
    stopped = true;
    cancelAnimationFrame(frame);
  };
}
