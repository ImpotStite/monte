// How monte looks: light or dark (or the system's), a palette, colours for
// the market's two sides and for gains and losses, and density.
//
// A palette only moves the surfaces, the window's frame and the accent.
// Alert colours (critical, warning, ok) never change, and the market's
// colours change only through their own choice: a theme must never make an
// alert or a side of the book harder to read.
//
// Everything is worked out in OKLCH, where lightness is what the eye sees, so
// a palette's surfaces step the same way whatever its hue, and a colour that
// would not read against its ground can be moved to one that does.

export type ThemeMode = "dark" | "light" | "system";
export type Mode = "dark" | "light";
export type PaletteId = "monte" | "graphite" | "slate" | "midnight" | "ocean" | "moss" | "plum" | "rose" | "custom";
export type MarketColors = "blue-orange" | "green-red";
export type PnlColors = "green-red" | "blue-orange";
export type Density = "comfortable" | "compact";

export interface Oklch { l: number; c: number; h: number }

export interface Palette {
  id: PaletteId;
  label: string;
  /** Neutral palettes barely tint the frame; tinted ones colour it. */
  group: "neutral" | "tinted";
  /** Hue and strength of the tint on the frame and surfaces. */
  hue: number;
  tint: number;
  /** Hue and strength of the accent. */
  accentHue: number;
  accentChroma: number;
}

/**
 * The palettes, by hue. Accents keep clear of red, orange, amber and green:
 * those say critical, warning, ok, a gain, a loss or a side of the book.
 */
export const PALETTES: Palette[] = [
  { id: "monte", label: "monte", group: "neutral", hue: 0, tint: 0, accentHue: 277, accentChroma: 0.12 },
  { id: "graphite", label: "Graphite", group: "neutral", hue: 70, tint: 0.008, accentHue: 85, accentChroma: 0.03 },
  { id: "slate", label: "Slate", group: "neutral", hue: 245, tint: 0.018, accentHue: 240, accentChroma: 0.11 },
  { id: "midnight", label: "Midnight", group: "tinted", hue: 272, tint: 0.045, accentHue: 280, accentChroma: 0.13 },
  { id: "ocean", label: "Ocean", group: "tinted", hue: 215, tint: 0.035, accentHue: 205, accentChroma: 0.1 },
  { id: "moss", label: "Moss", group: "tinted", hue: 160, tint: 0.03, accentHue: 190, accentChroma: 0.09 },
  { id: "plum", label: "Plum", group: "tinted", hue: 320, tint: 0.045, accentHue: 315, accentChroma: 0.13 },
  { id: "rose", label: "Rose", group: "tinted", hue: 355, tint: 0.03, accentHue: 350, accentChroma: 0.1 },
];

export const DEFAULT_CUSTOM = { accent: "#8b93f8", chrome: "#2a2350" };

// ---- Colour arithmetic ----

const clamp = (v: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, v));

/** The frame and accent of a palette as hex, for its swatch. */
export function paletteSwatch(id: PaletteId, mode: Mode, custom = DEFAULT_CUSTOM): { frame: string; accent: string } {
  const { ground } = resolvePalette(id, mode, custom);
  return { frame: oklchToHex(ground.chrome), accent: oklchToHex(ground.accent) };
}

export function hexToOklch(hex: string): Oklch {
  const m = /^#?([0-9a-f]{6})$/i.exec(hex.trim());
  const n = m ? parseInt(m[1], 16) : 0;
  const lin = (v: number) => {
    const s = v / 255;
    return s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
  };
  const r = lin((n >> 16) & 255), g = lin((n >> 8) & 255), b = lin(n & 255);
  const l = Math.cbrt(0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b);
  const mm = Math.cbrt(0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b);
  const s = Math.cbrt(0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b);
  const L = 0.2104542553 * l + 0.793617785 * mm - 0.0040720468 * s;
  const A = 1.9779984951 * l - 2.428592205 * mm + 0.4505937099 * s;
  const B = 0.0259040371 * l + 0.7827717662 * mm - 0.808675766 * s;
  const c = Math.hypot(A, B);
  const h = c < 1e-4 ? 0 : (Math.atan2(B, A) * 180 / Math.PI + 360) % 360;
  return { l: L, c, h };
}

export function oklchToHex({ l, c, h }: Oklch): string {
  const a = c * Math.cos(h * Math.PI / 180);
  const b = c * Math.sin(h * Math.PI / 180);
  const l_ = (l + 0.3963377774 * a + 0.2158037573 * b) ** 3;
  const m_ = (l - 0.1055613458 * a - 0.0638541728 * b) ** 3;
  const s_ = (l - 0.0894841775 * a - 1.291485548 * b) ** 3;
  const rgb = [
    4.0767416621 * l_ - 3.3077115913 * m_ + 0.2309699292 * s_,
    -1.2684380046 * l_ + 2.6097574011 * m_ - 0.3413193965 * s_,
    -0.0041960863 * l_ - 0.7034186147 * m_ + 1.707614701 * s_,
  ].map(v => {
    const s = v <= 0.0031308 ? 12.92 * v : 1.055 * Math.max(0, v) ** (1 / 2.4) - 0.055;
    return Math.round(clamp(s, 0, 1) * 255);
  });
  return `#${rgb.map(v => v.toString(16).padStart(2, "0")).join("")}`;
}

const css = ({ l, c, h }: Oklch, alpha?: number) =>
  `oklch(${l.toFixed(3)} ${c.toFixed(3)} ${h.toFixed(1)}${alpha != null ? ` / ${alpha}` : ""})`;

/** WCAG relative luminance of an sRGB hex colour. */
function luminance(hex: string): number {
  const n = parseInt(hex.slice(1), 16);
  const ch = (v: number) => {
    const s = v / 255;
    return s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
  };
  return 0.2126 * ch((n >> 16) & 255) + 0.7152 * ch((n >> 8) & 255) + 0.0722 * ch(n & 255);
}

/** WCAG contrast ratio between two colours. */
export function contrast(a: Oklch, b: Oklch): number {
  const la = luminance(oklchToHex(a));
  const lb = luminance(oklchToHex(b));
  return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
}

/** Hues that already say something in monte: a red, orange or amber, or a green. */
export function huesClash(h: number, c: number): boolean {
  if (c < 0.04) return false;
  return h < 105 || h >= 345 || (h >= 120 && h <= 170);
}

// ---- Palettes to colours ----

export interface Ground {
  chrome: Oklch;
  bg: Oklch;
  surface: Oklch;
  raised: Oklch;
  sunken: Oklch;
  accent: Oklch;
}

/** The frame and surfaces for a hue and tint, in a mode. */
function grounds(mode: Mode, hue: number, tint: number, chrome?: Oklch): Omit<Ground, "accent"> {
  if (mode === "dark") {
    const frame = chrome ?? { l: tint ? 0.2 : 0, c: tint, h: hue };
    const c = Math.min(0.04, frame.c) * 0.5;
    return {
      chrome: frame,
      bg: { l: tint || chrome ? 0.12 : 0, c: c * 0.8, h: frame.h },
      surface: { l: 0.19, c, h: frame.h },
      raised: { l: 0.24, c, h: frame.h },
      sunken: { l: 0.15, c: c * 0.8, h: frame.h },
    };
  }
  const frame = chrome ?? { l: tint ? 0.92 : 1, c: tint * 1.1, h: hue };
  const c = Math.min(0.03, frame.c) * 0.35;
  return {
    chrome: frame,
    bg: { l: tint || chrome ? 0.99 : 1, c: c * 0.3, h: frame.h },
    surface: { l: 0.965, c, h: frame.h },
    raised: { l: 0.935, c, h: frame.h },
    sunken: { l: 0.978, c: c * 0.7, h: frame.h },
  };
}

const ACCENT_L: Record<Mode, [number, number]> = { dark: [0.68, 0.88], light: [0.4, 0.56] };
const CHROME_L: Record<Mode, [number, number]> = { dark: [0.1, 0.32], light: [0.85, 0.98] };

export interface Resolved {
  ground: Ground;
  /** What had to move so text and the accent stay readable, for the settings to say. */
  adjusted: { chrome: boolean; accent: boolean };
  /** The custom accent is close to a colour that already means something. */
  clash: boolean;
}

/** The colours of a palette in a mode, custom ones moved where they would not read. */
export function resolvePalette(id: PaletteId, mode: Mode, custom = DEFAULT_CUSTOM): Resolved {
  if (id === "custom") {
    const picked = hexToOklch(custom.chrome);
    const [lo, hi] = CHROME_L[mode];
    const chrome = { l: clamp(picked.l, lo, hi), c: Math.min(picked.c, mode === "dark" ? 0.12 : 0.08), h: picked.h };
    const accentPicked = hexToOklch(custom.accent);
    const [alo, ahi] = ACCENT_L[mode];
    const accent = { l: clamp(accentPicked.l, alo, ahi), c: Math.min(accentPicked.c, 0.2), h: accentPicked.h };
    const ground = { ...grounds(mode, picked.h, 0, chrome), accent };
    return {
      ground,
      adjusted: {
        chrome: Math.abs(chrome.l - picked.l) > 0.01 || chrome.c < picked.c - 0.005,
        accent: Math.abs(accent.l - accentPicked.l) > 0.01,
      },
      clash: huesClash(accentPicked.h, accentPicked.c),
    };
  }
  const palette = PALETTES.find(p => p.id === id) ?? PALETTES[0];
  const accent = { l: mode === "dark" ? 0.78 : 0.5, c: palette.accentChroma, h: palette.accentHue };
  return { ground: { ...grounds(mode, palette.hue, palette.tint), accent }, adjusted: { chrome: false, accent: false }, clash: false };
}

/** CSS custom properties for a palette and the colour choices, in a mode. Empty for monte's own. */
export function themeVars(
  id: PaletteId,
  mode: Mode,
  { custom = DEFAULT_CUSTOM, market = "blue-orange", pnl = "green-red" }: { custom?: { accent: string; chrome: string }; market?: MarketColors; pnl?: PnlColors } = {},
): Record<string, string> {
  const vars: Record<string, string> = {};
  if (id !== "monte") {
    const { ground } = resolvePalette(id, mode, custom);
    const { accent } = ground;
    const strong = { ...accent, l: clamp(accent.l + (mode === "dark" ? 0.06 : -0.06), 0, 1) };
    Object.assign(vars, {
      "--color-chrome": css(ground.chrome),
      "--color-sidebar": css(ground.chrome),
      "--color-bg": css(ground.bg),
      "--color-surface": css(ground.surface),
      "--color-surface-raised": css(ground.raised),
      "--color-surface-sunken": css(ground.sunken),
      "--color-accent": css(accent),
      "--color-accent-strong": css(strong),
      "--color-accent-soft": css(accent, mode === "dark" ? 0.14 : 0.1),
      "--color-focus": css(accent),
      "--color-info-soft": css(accent, 0.12),
    });
  }
  if (market === "green-red") {
    const bid = mode === "dark" ? { l: 0.78, c: 0.15, h: 152 } : { l: 0.52, c: 0.13, h: 152 };
    const ask = mode === "dark" ? { l: 0.68, c: 0.19, h: 24 } : { l: 0.55, c: 0.2, h: 26 };
    Object.assign(vars, {
      "--color-bid": css(bid), "--color-bid-soft": css(bid, 0.13),
      "--color-ask": css(ask), "--color-ask-soft": css(ask, 0.13),
    });
  }
  if (pnl === "blue-orange") {
    Object.assign(vars, {
      "--color-pos": mode === "dark" ? "var(--blue-400)" : "var(--blue-600)",
      "--color-neg": mode === "dark" ? "var(--orange-400)" : "var(--orange-600)",
    });
  }
  return vars;
}

// ---- Applying ----

const APPLIED = new Set<string>();

export function systemMode(): Mode {
  return typeof window !== "undefined" && window.matchMedia?.("(prefers-color-scheme: light)").matches ? "light" : "dark";
}

export function resolveMode(mode: ThemeMode): Mode {
  return mode === "system" ? systemMode() : mode;
}

/** Puts a look on the page: mode, density, and the palette's colours over the defaults. */
export function applyAppearance(look: {
  mode: Mode;
  palette: PaletteId;
  custom: { accent: string; chrome: string };
  market: MarketColors;
  pnl: PnlColors;
  density: Density;
}, root: HTMLElement = document.documentElement) {
  root.dataset.theme = look.mode;
  root.dataset.density = look.density;
  const vars = themeVars(look.palette, look.mode, { custom: look.custom, market: look.market, pnl: look.pnl });
  for (const name of APPLIED) if (!(name in vars)) root.style.removeProperty(name);
  APPLIED.clear();
  for (const [name, value] of Object.entries(vars)) {
    root.style.setProperty(name, value);
    APPLIED.add(name);
  }
}
