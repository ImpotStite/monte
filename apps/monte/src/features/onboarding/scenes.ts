// The pictures of the introduction, one a step, revealed as the wordmark is
// (src/ds/dither.ts) on the same 560 × 200 plate. White is ink; a lower alpha
// is a lighter ink. Each is a small piece of the console itself, drawn the way
// the console draws: hairline edges, faint surfaces, real words in the app's
// type, one thing at full ink. A short loop shows what the step is for.

import type { Link } from "../connection/ConnectionPanel.tsx";
import { iconPath, type IconName } from "../../ds/Icon.tsx";

export const SCENE = { w: 560, h: 200 } as const;
const CX = SCENE.w / 2;

type Ctx = CanvasRenderingContext2D;

const tokens = getComputedStyle(document.documentElement);
const SANS = tokens.getPropertyValue("--font-sans").trim() || "system-ui";
const MONO = tokens.getPropertyValue("--font-mono").trim() || "monospace";
/** The levels of ink, as the console's own: an edge, a surface, quiet words, words. */
const EDGE = 0.2;
const SURFACE = 0.05;
const QUIET = 0.5;
const INK = 0.92;
const HAIR = 1.5;

const grey = (level: number) => `rgba(255,255,255,${Math.max(0, Math.min(1, level))})`;
const clamp01 = (v: number) => Math.max(0, Math.min(1, v));
const easeOut = (v: number) => 1 - (1 - clamp01(v)) ** 3;
const easeInOut = (v: number) => { const x = clamp01(v); return x < 0.5 ? 4 * x * x * x : 1 - (-2 * x + 2) ** 3 / 2; };

function rounded(ctx: Ctx, x: number, y: number, w: number, h: number, r: number) {
  ctx.beginPath();
  ctx.roundRect(x, y, w, h, r);
}

/** Clears a box, so what is drawn next is not mixed with what is under it. */
function clear(ctx: Ctx, x: number, y: number, w: number, h: number, r: number) {
  ctx.save();
  ctx.globalCompositeOperation = "destination-out";
  ctx.fillStyle = "#000";
  rounded(ctx, x, y, w, h, r);
  ctx.fill();
  ctx.restore();
}

/**
 * Melts what is drawn so far into nothing, from fully there at `from` to gone
 * at `to` and beyond: for a piece of the console that runs off the plate.
 */
function fade(ctx: Ctx, from: [number, number], to: [number, number]) {
  ctx.save();
  ctx.globalAlpha = 1;
  ctx.globalCompositeOperation = "destination-out";
  const gradient = ctx.createLinearGradient(from[0], from[1], to[0], to[1]);
  // Eased, so neither end of the fade shows as an edge.
  for (let i = 0; i <= 8; i++) {
    const u = i / 8;
    gradient.addColorStop(u, `rgba(0,0,0,${u * u * (3 - 2 * u)})`);
  }
  ctx.fillStyle = gradient;
  ctx.fillRect(0, 0, SCENE.w, SCENE.h);
  ctx.restore();
}

/** A surface with its hairline edge, as the console's cards and panels. */
function surface(ctx: Ctx, x: number, y: number, w: number, h: number, r: number, fill = SURFACE, edge = EDGE) {
  clear(ctx, x, y, w, h, r);
  ctx.fillStyle = grey(fill);
  rounded(ctx, x, y, w, h, r);
  ctx.fill();
  ctx.lineWidth = HAIR;
  ctx.strokeStyle = grey(edge);
  rounded(ctx, x + HAIR / 2, y + HAIR / 2, w - HAIR, h - HAIR, r - HAIR / 2);
  ctx.stroke();
}

function text(ctx: Ctx, words: string, x: number, y: number, { size = 13, weight = 400, level = INK, align = "left" as CanvasTextAlign, mono = false } = {}) {
  ctx.fillStyle = grey(level);
  ctx.font = `${weight} ${size}px ${mono ? MONO : SANS}`;
  ctx.textAlign = align;
  ctx.textBaseline = "middle";
  ctx.fillText(words, x, y);
  return ctx.measureText(words).width;
}

/** One of the console's icons, centred on x, y. */
function icon(ctx: Ctx, name: IconName, x: number, y: number, size: number, level = INK) {
  ctx.save();
  ctx.translate(x - size / 2, y - size / 2);
  ctx.scale(size / 24, size / 24);
  ctx.lineWidth = 1.75;
  ctx.lineCap = "round";
  ctx.lineJoin = "round";
  ctx.strokeStyle = grey(level);
  ctx.stroke(new Path2D(iconPath(name)));
  ctx.restore();
}

/** A pointer, with a ring of plate around it so it reads over anything. */
function pointer(ctx: Ctx, x: number, y: number, press: number, alpha = 1) {
  if (alpha <= 0) return;
  const path = new Path2D("M0 0 L0 17 L4.6 12.8 L7.8 19.6 L10.6 18.2 L7.4 11.6 L13.2 11.6 Z");
  ctx.save();
  ctx.globalAlpha *= alpha;
  ctx.translate(x, y);
  const k = 1 - 0.1 * press;
  ctx.scale(k, k);
  ctx.lineJoin = "round";
  ctx.save();
  ctx.globalCompositeOperation = "destination-out";
  ctx.lineWidth = 5;
  ctx.strokeStyle = "#000";
  ctx.stroke(path);
  ctx.restore();
  ctx.fillStyle = grey(1);
  ctx.fill(path);
  ctx.restore();
}

/** A small rounded label, maybe with a dot before it. */
function chip(ctx: Ctx, words: string, x: number, y: number, { level = 0.75, dot = 0 } = {}) {
  ctx.font = `500 11px ${MONO}`;
  const w = ctx.measureText(words).width + 20 + (dot ? 12 : 0);
  const h = 22;
  surface(ctx, x - w / 2, y - h / 2, w, h, h / 2, 0.06, 0.16);
  let tx = x - w / 2 + 10;
  if (dot) {
    ctx.fillStyle = grey(dot);
    ctx.beginPath();
    ctx.arc(tx + 3, y, 3, 0, Math.PI * 2);
    ctx.fill();
    tx += 12;
  }
  text(ctx, words, tx, y + 0.5, { size: 11, weight: 500, level, mono: true });
  return w;
}


/** A tile with an icon, and its name under it. */
function node(ctx: Ctx, x: number, y: number, name: IconName, label: string) {
  surface(ctx, x - 30, y - 30, 60, 60, 16, 0.06, 0.22);
  icon(ctx, name, x, y, 26);
  text(ctx, label, x, y + 52, { size: 13, level: QUIET, align: "center" });
}

type Point = [number, number];

/**
 * The way from one tile to the other: along the line, round one side of the
 * pill in the middle (over it, or under it), and on along the line.
 */
function route(from: number, to: number, y: number, pill: number, over: boolean): Point[] {
  const gap = 5;
  const r = 11 + gap;
  const left = CX - pill / 2 + 11;
  const right = CX + pill / 2 - 11;
  const dir = over ? -1 : 1;
  const points: Point[] = [[from, y]];
  // A quarter round each end, joined by the pill's straight side.
  for (let i = 0; i <= 12; i++) {
    const a = (Math.PI / 2) * (i / 12);
    points.push([left - Math.cos(a) * r, y + dir * Math.sin(a) * r]);
  }
  for (let i = 0; i <= 12; i++) {
    const a = Math.PI / 2 + (Math.PI / 2) * (i / 12);
    points.push([right - Math.cos(a) * r, y + dir * Math.sin(a) * r]);
  }
  points.push([to, y]);
  return points;
}

/** Where along a route a length falls. */
function along(points: Point[], lengths: number[], at: number): Point {
  let i = 1;
  while (i < lengths.length - 1 && lengths[i] < at) i++;
  const span = lengths[i] - lengths[i - 1] || 1;
  const k = clamp01((at - lengths[i - 1]) / span);
  const [ax, ay] = points[i - 1];
  const [bx, by] = points[i];
  return [ax + (bx - ax) * k, ay + (by - ay) * k];
}

/**
 * A light running the whole route in one go: bright at its head, fading
 * behind it, and in and out at the tiles.
 */
function comet(ctx: Ctx, points: Point[], at: number, reverse = false) {
  const path = reverse ? [...points].reverse() : points;
  const lengths = [0];
  for (let i = 1; i < path.length; i++) lengths.push(lengths[i - 1] + Math.hypot(path[i][0] - path[i - 1][0], path[i][1] - path[i - 1][1]));
  const total = lengths[lengths.length - 1];
  const tail = 56;
  const head = at * (total + tail);
  const steps = 18;
  ctx.lineWidth = 2;
  ctx.lineCap = "round";
  for (let i = 0; i < steps; i++) {
    const a = head - tail + (tail * i) / steps;
    const b = a + tail / steps;
    if (b <= 0 || a >= total) continue;
    const ends = Math.min(1, b / 30, (total - a) / 30);
    ctx.strokeStyle = grey(((i + 1) / steps) ** 1.5 * Math.max(0, ends));
    const [x0, y0] = along(path, lengths, Math.max(0, a));
    const [x1, y1] = along(path, lengths, Math.min(total, b));
    ctx.beginPath();
    ctx.moveTo(x0, y0);
    ctx.lineTo(x1, y1);
    ctx.stroke();
  }
}

/**
 * 2. This Mac and the backend, and the tunnel between them: dotted before a
 * host is chosen, a light going out while it opens, lights both ways once it
 * is up, a label saying so when it is down. The backend's dot pulses while
 * data arrives.
 */
export function connection(link: Link, data = false) {
  return (ctx: Ctx, t: number) => {
    const y = 76;
    const left = 150;
    const right = 410;
    const from = left + 38;
    const to = right - 38;
    node(ctx, left, y, "monitor", "This Mac");
    node(ctx, right, y, "layers", "Backend");
    ctx.lineWidth = HAIR;
    ctx.lineCap = "round";
    ctx.strokeStyle = grey(link === "unset" ? 0.22 : 0.3);
    ctx.setLineDash(link === "unset" ? [1, 5] : []);
    ctx.beginPath();
    ctx.moveTo(from, y);
    ctx.lineTo(to, y);
    ctx.stroke();
    ctx.setLineDash([]);
    const pill = chip(ctx, { unset: "ssh", connecting: "opening", up: "connected", down: "no answer" }[link], CX, y);
    // Out over the pill; once up, back under it as well.
    if (link === "connecting") comet(ctx, route(from, to, y, pill, true), (t / 1.6) % 1);
    if (link === "up") {
      comet(ctx, route(from, to, y, pill, true), (t / 2.2) % 1);
      comet(ctx, route(from, to, y, pill, false), ((t + 1.1) / 2.2) % 1, true);
    }
    if (link === "up" && data) {
      const dx = right + 26;
      const dy = y - 26;
      clear(ctx, dx - 7, dy - 7, 14, 14, 7);
      ctx.fillStyle = grey(1);
      ctx.beginPath();
      ctx.arc(dx, dy, 4, 0, Math.PI * 2);
      ctx.fill();
      const ring = (t % 1.6) / 1.6;
      ctx.strokeStyle = grey(0.6 * (1 - ring));
      ctx.lineWidth = 1.25;
      ctx.beginPath();
      ctx.arc(dx, dy, 4 + ring * 9, 0, Math.PI * 2);
      ctx.stroke();
    }
  };
}

/**
 * 3. A strategy, quoting: its line moving, its status Live. The pointer holds
 * Stop, the button fills for a second, and the strategy stops: the status
 * turns and the line goes still. Then it starts over.
 */
export function controls(ctx: Ctx, t: number) {
  const c = t % 5.2;
  const arrive = easeInOut((c - 0.3) / 0.7);
  const holding = c > 1.05 && c < 2.25;
  const fill = clamp01((c - 1.15) / 1);
  const stopped = c >= 2.15 && c < 4.7;
  const leave = easeInOut((c - 2.5) / 0.7);
  ctx.globalAlpha = c > 4.7 ? 1 - (c - 4.7) / 0.5 : 1;

  // The card runs off the bottom of the plate and melts into it.
  const x = 130;
  const y = 14;
  const w = 300;
  const h = 210;
  surface(ctx, x, y, w, h, 14, 0.035, EDGE);
  text(ctx, "mm-btc-perp", x + 18, y + 26, { size: 14, weight: 500 });
  text(ctx, "BTC-PERP · quoting", x + 18, y + 44, { size: 11, level: 0.4, mono: true });
  chip(ctx, stopped ? "Stopped" : "Live", x + w - 46, y + 27, { level: stopped ? 0.55 : INK, dot: stopped ? 0.35 : 0.5 + 0.5 * Math.abs(Math.sin(t * 2.6)) });

  // The line, with a faint area under it; still once stopped.
  const lx = x + 18;
  const lw = w - 36;
  const base = y + 92;
  const time = stopped ? 2.15 : c;
  const calm = stopped ? easeOut((c - 2.15) / 0.5) : 0;
  const points: [number, number][] = [];
  for (let i = 0; i <= 64; i++) {
    const u = i / 64;
    const phase = time * 1.4 + u * 8;
    const wave = Math.sin(phase) * 9 + Math.sin(phase * 2.3 + 1) * 5 + Math.sin(phase * 5.1) * 2;
    points.push([lx + u * lw, base - 18 + wave * (1 - calm * u)]);
  }
  const area = ctx.createLinearGradient(0, base - 40, 0, base + 6);
  area.addColorStop(0, grey(stopped ? 0.04 : 0.1));
  area.addColorStop(1, grey(0));
  ctx.fillStyle = area;
  ctx.beginPath();
  ctx.moveTo(lx, base + 6);
  for (const [px, py] of points) ctx.lineTo(px, py);
  ctx.lineTo(lx + lw, base + 6);
  ctx.closePath();
  ctx.fill();
  ctx.strokeStyle = grey(stopped ? 0.4 : INK);
  ctx.lineWidth = HAIR;
  ctx.lineJoin = "round";
  ctx.beginPath();
  points.forEach(([px, py], i) => (i ? ctx.lineTo(px, py) : ctx.moveTo(px, py)));
  ctx.stroke();

  // Stop, held.
  const bx = lx;
  const by = y + 104;
  const bw = 104;
  const bh = 30;
  const down = holding ? 1 : 0;
  if (stopped) {
    surface(ctx, bx, by, bw, bh, 8, 0.03, 0.12);
    icon(ctx, "stop", bx + 22, by + bh / 2, 14, 0.4);
    text(ctx, "Stopped", bx + 34, by + bh / 2, { size: 13, weight: 500, level: 0.45 });
  } else {
    surface(ctx, bx, by + down, bw, bh, 8, 0.07, 0.26);
    icon(ctx, "stop", bx + 26, by + down + bh / 2, 14);
    text(ctx, "Stop", bx + 38, by + down + bh / 2, { size: 13, weight: 500 });
    // The hold fills the button from the left; its icon and word show through.
    if (fill > 0) {
      ctx.save();
      rounded(ctx, bx, by + down, bw, bh, 8);
      ctx.clip();
      ctx.beginPath();
      ctx.rect(bx, by + down, bw * fill, bh);
      ctx.clip();
      ctx.fillStyle = grey(1);
      ctx.fillRect(bx, by + down, bw, bh);
      ctx.globalCompositeOperation = "destination-out";
      ctx.fillStyle = "#000";
      ctx.font = `500 13px ${SANS}`;
      ctx.textAlign = "left";
      ctx.textBaseline = "middle";
      ctx.fillText("Stop", bx + 38, by + down + bh / 2);
      ctx.translate(bx + 26 - 7, by + down + bh / 2 - 7);
      ctx.scale(14 / 24, 14 / 24);
      ctx.lineWidth = 1.75;
      ctx.strokeStyle = "#000";
      ctx.stroke(new Path2D(iconPath("stop")));
      ctx.restore();
    }
    text(ctx, holding ? "Hold…" : "Hold to stop", bx + bw + 14, by + bh / 2, { size: 11, level: 0.4, mono: true });
  }
  fade(ctx, [0, 132], [0, 200]);

  // The pointer, over the fade: in from the lower right, holding, then away.
  const rest = { x: x + w + 40, y: SCENE.h - 10 };
  const on = { x: bx + bw - 26, y: by + 14 };
  const p = c < 2.5 ? arrive : 1 - leave;
  pointer(ctx, rest.x + (on.x - rest.x) * p, rest.y + (on.y - rest.y) * p + down, holding ? 1 : 0, Math.min(1, p * 1.6));
  ctx.globalAlpha = 1;
}

/**
 * 4. The top right corner of a screen, its menu bar and the rest melting
 * away, and a notification sliding in from that corner over an older one:
 * monte's bell, the alert and its strategy. It stays a moment and goes.
 */
export function alerts(ctx: Ctx, t: number) {
  const c = t % 4.6;
  const enter = easeOut((c - 0.3) / 0.6);
  const exit = easeInOut((c - 3.8) / 0.5);
  const showing = enter > 0 && exit < 1;

  // The screen: only its top right corner is on the plate.
  const sx = 30;
  const sy = 14;
  const sw = 470;
  const right = sx + sw;
  const bar = 28;
  surface(ctx, sx, sy, sw, 220, 14, 0.035, EDGE);
  ctx.fillStyle = grey(0.03);
  ctx.beginPath();
  ctx.roundRect(sx + HAIR, sy + HAIR, sw - 2 * HAIR, bar - HAIR, [14 - HAIR, 14 - HAIR, 0, 0]);
  ctx.fill();
  ctx.fillStyle = grey(0.14);
  ctx.fillRect(sx, sy + bar, sw, 1);
  const my = sy + bar / 2;
  text(ctx, "monte", sx + 92, my, { size: 11, weight: 600, level: 0.6 });
  text(ctx, "View", sx + 140, my, { size: 11, level: 0.35 });
  text(ctx, "Window", sx + 174, my, { size: 11, level: 0.35 });
  text(ctx, "9:41", right - 16, my, { size: 11, level: 0.55, align: "right", mono: true });
  icon(ctx, "search", right - 64, my, 12, 0.45);
  // monte's bell in the bar lights while the alert is up.
  icon(ctx, "bell", right - 88, my, 12, showing ? 0.45 + 0.45 * Math.min(enter, 1 - exit) : 0.45);

  const w = 280;
  const h = 68;
  const x = right - 12 - w;
  const rest = sy + bar + 12;
  // The older one, behind and narrower, showing under it.
  ctx.globalAlpha = 0.55;
  surface(ctx, x + 12, rest + 11, w - 24, h, 16, 0.04, 0.14);
  ctx.globalAlpha = 1;

  if (showing) {
    // In from the screen's edge, and back out to it.
    ctx.save();
    ctx.beginPath();
    ctx.rect(sx, sy + bar + 1, sw - HAIR, SCENE.h);
    ctx.clip();
    ctx.globalAlpha = Math.min(1, enter * 1.4) * (1 - exit);
    notification(ctx, right - 12 - w + (1 - enter) * 40 + exit * 40, rest, w, h, c);
    ctx.restore();
  }
  // The left and the bottom of the screen melt into the plate.
  fade(ctx, [150, 0], [40, 0]);
  fade(ctx, [0, 150], [0, 196]);
}

/** monte's notification: its tile with the bell, ringing as it lands, and the alert. */
function notification(ctx: Ctx, x: number, y: number, w: number, h: number, c: number) {
  surface(ctx, x, y, w, h, 16, 0.08, 0.22);
  surface(ctx, x + 14, y + 15, 40, 40, 10, 0.1, 0.2);
  const ring = c - 0.75;
  const swing = ring > 0 && ring < 0.9 ? Math.sin(ring * 22) * (0.9 - ring) * 0.3 : 0;
  ctx.save();
  ctx.translate(x + 34, y + 27);
  ctx.rotate(swing);
  ctx.translate(-(x + 34), -(y + 27));
  icon(ctx, "bell", x + 34, y + 35, 20);
  ctx.restore();
  const tx = x + 66;
  text(ctx, "monte", tx, y + 19, { size: 11, weight: 500, level: QUIET });
  text(ctx, "now", x + w - 16, y + 19, { size: 11, level: 0.4, align: "right" });
  text(ctx, "Critical · mm-btc-perp", tx, y + 37, { size: 13, weight: 500 });
  text(ctx, "Position limit reached", tx, y + 54, { size: 12, level: 0.55 });
}

/** A key, its top a little lower and lighter while pressed. */
function keycap(ctx: Ctx, label: string, x: number, y: number, down: boolean) {
  const w = 40;
  const h = 34;
  const dy = down ? 1.5 : 0;
  ctx.fillStyle = grey(0.1);
  rounded(ctx, x - w / 2, y - h / 2 + 3, w, h, 8);
  ctx.fill();
  surface(ctx, x - w / 2, y - h / 2 + dy, w, h, 8, down ? 0.2 : 0.07, down ? 0.4 : 0.24);
  text(ctx, label, x, y + dy + 0.5, { size: label === "⌘" ? 16 : 14, weight: 500, align: "center" });
}

/**
 * 5. What ⌘ K does: the keys go down, the command palette opens, a command is
 * typed and the strategy it acts on comes up. Then it closes.
 */
export function keys(ctx: Ctx, t: number) {
  const c = t % 5;
  keycap(ctx, "⌘", CX - 23, 172, c > 0.5 && c < 1.3);
  keycap(ctx, "K", CX + 23, 172, c > 0.75 && c < 1.3);

  const open = easeOut((c - 0.8) / 0.3) * (1 - easeInOut((c - 4.4) / 0.3));
  if (open <= 0) return;
  const w = 300;
  const h = 132;
  const x = CX - w / 2;
  const y = 10 + (1 - open) * 8;
  ctx.globalAlpha = open;
  surface(ctx, x, y, w, h, 12, 0.06, 0.22);
  // The search, typed into.
  icon(ctx, "search", x + 22, y + 22, 15, QUIET);
  const query = "demo";
  const typed = query.slice(0, Math.floor(clamp01((c - 1.3) / 0.8) * query.length));
  const tw = typed ? text(ctx, typed, x + 38, y + 22, { size: 13 }) : (text(ctx, "Search or run a command", x + 38, y + 22, { size: 13, level: 0.3 }), 0);
  if (Math.floor(c * 2.4) % 2 === 0) {
    ctx.fillStyle = grey(INK);
    ctx.fillRect(x + 38 + (tw ? tw + 1 : 0), y + 14, 1.5, 16);
  }
  ctx.fillStyle = grey(0.1);
  ctx.fillRect(x, y + 42, w, 1);
  // What it finds, the first one picked.
  const rows: { icon: IconName; label: string }[] = typed.length >= 4
    ? [{ icon: "strategy", label: "demo-quoter-1" }, { icon: "strategy", label: "demo-quoter-2" }, { icon: "strategy", label: "demo-aggressor-1" }]
    : [{ icon: "overview", label: "Overview" }, { icon: "markets", label: "Instruments" }, { icon: "sliders", label: "Settings" }];
  rows.forEach((row, i) => {
    const ry = y + 62 + i * 24;
    if (i === 0) {
      ctx.fillStyle = grey(0.09);
      rounded(ctx, x + 6, ry - 11, w - 12, 22, 6);
      ctx.fill();
      text(ctx, "↵", x + w - 18, ry, { size: 12, level: QUIET, align: "right" });
    }
    icon(ctx, row.icon, x + 22, ry, 14, i === 0 ? INK : QUIET);
    text(ctx, row.label, x + 38, ry, { size: 12.5, level: i === 0 ? INK : 0.55 });
  });
  ctx.globalAlpha = 1;
}
