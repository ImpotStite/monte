// Settings › Appearance: light, dark or the system's; a theme from a list of
// swatches, tried on the whole console by pointing at it; a theme of your own
// from two colours, beside a small console drawn in it; the colours of the
// market's sides and of gains and losses, which no theme touches; density.

import { useEffect, useRef, useState, type CSSProperties, type ReactNode } from "react";
import { Icon, RadioCards, SectionLabel, Segmented, Tabs, cx, type RadioCard } from "../../ds/index.ts";
import {
  PALETTES, applyAppearance, paletteSwatch, resolvePalette, themeVars,
  type Density, type MarketColors, type Mode, type PaletteId, type PnlColors, type ThemeMode,
} from "../../lib/appearance.ts";
import { setPref, state, useTopics } from "../../lib/store.ts";
import "./appearance.css";

function currentLook(palette: PaletteId = state.prefs.palette) {
  const p = state.prefs;
  return {
    mode: p.theme,
    palette,
    custom: { accent: p.customAccent, chrome: p.customChrome },
    market: p.marketColors,
    pnl: p.pnlColors,
    density: p.density,
  };
}

const bar = (width: string, extra?: string) => <i className={cx("mock__bar", extra)} style={{ "--w": width } as CSSProperties} />;
const LINE = "M0 46 L18 42 L34 44 L52 34 L70 37 L88 28 L104 31 L122 20 L140 24 L158 15 L176 18 L200 10";

/**
 * A small console drawn in a theme: the frame with the window's buttons and
 * search, the navigation with its current page and strategy dots, and a page
 * with three figures, a price line and a few levels of a book. Shapes only.
 */
export function ThemeMock({ palette, mode }: { palette: PaletteId; mode: Mode }) {
  const p = state.prefs;
  const vars = themeVars(palette, mode, {
    custom: { accent: p.customAccent, chrome: p.customChrome },
    market: p.marketColors,
    pnl: p.pnlColors,
  });
  return (
    <div className="mock" data-theme={mode} style={vars as CSSProperties} aria-hidden>
      <div className="mock__titlebar">
        <span className="mock__lights"><i /><i /><i /></span>
        <span className="mock__search"><i className="mock__glyph" />{bar("38%")}</span>
        <span className="mock__end"><i className="mock__dot mock__dot--ok" />{bar("26px")}</span>
      </div>
      <nav className="mock__side">
        <span className="mock__brand"><i className="mock__logo" /></span>
        <span className="mock__nav mock__nav--on"><i className="mock__glyph" />{bar("56%")}</span>
        <span className="mock__nav"><i className="mock__glyph" />{bar("44%")}</span>
        <span className="mock__nav"><i className="mock__glyph" />{bar("50%")}</span>
        <span className="mock__label">{bar("34%")}</span>
        <span className="mock__nav"><i className="mock__dot mock__dot--bad" />{bar("62%")}</span>
        <span className="mock__nav"><i className="mock__dot mock__dot--ok" />{bar("48%")}</span>
        <span className="mock__nav"><i className="mock__dot mock__dot--ok" />{bar("54%")}</span>
      </nav>
      <div className="mock__page">
        <div className="mock__head">
          {bar("30%", "mock__bar--title")}
          <span className="mock__tag" />
          <span className="mock__button" />
        </div>
        <div className="mock__figures">
          <span className="mock__figure">{bar("50%")}<b className="mock__value mock__value--pos" /></span>
          <span className="mock__figure">{bar("62%")}<b className="mock__value mock__value--neg" /></span>
          <span className="mock__figure">{bar("44%")}<b className="mock__value" /></span>
        </div>
        <div className="mock__lower">
          <div className="mock__chart">
            <svg viewBox="0 0 200 60" preserveAspectRatio="none">
              <path className="mock__area" d={`${LINE} L200 60 L0 60 Z`} />
              <path className="mock__line" d={LINE} />
            </svg>
          </div>
          <div className="mock__book">
            <span className="mock__level"><i className="mock__depth mock__depth--ask" style={{ "--w": "38%" } as CSSProperties} />{bar("40%")}</span>
            <span className="mock__level"><i className="mock__depth mock__depth--ask" style={{ "--w": "64%" } as CSSProperties} />{bar("46%")}</span>
            <span className="mock__spread" />
            <span className="mock__level"><i className="mock__depth mock__depth--bid" style={{ "--w": "72%" } as CSSProperties} />{bar("44%")}</span>
            <span className="mock__level"><i className="mock__depth mock__depth--bid" style={{ "--w": "30%" } as CSSProperties} />{bar("36%")}</span>
          </div>
        </div>
      </div>
    </div>
  );
}

function Section({ title, detail, children }: { title: string; detail?: ReactNode; children: ReactNode }) {
  return (
    <section className="look__section" aria-label={title}>
      <div className="look__head">
        <h2 className="look__title">{title}</h2>
        {detail ? <p className="look__detail">{detail}</p> : null}
      </div>
      {children}
    </section>
  );
}

/** A colour you can pick with the system's picker or type as hex. */
function ColorField({ label, value, onChange }: { label: string; value: string; onChange: (hex: string) => void }) {
  const [draft, setDraft] = useState(value.toUpperCase());
  useEffect(() => setDraft(value.toUpperCase()), [value]);
  const commit = (text: string) => {
    const hex = text.trim().replace(/^#?/, "#");
    if (/^#[0-9a-f]{6}$/i.test(hex)) onChange(hex.toLowerCase());
    else setDraft(value.toUpperCase());
  };
  return (
    <div className="look__field">
      <span className="look__field-label">{label}</span>
      <div className="look__field-row">
        <label className="look__swatch" style={{ background: value }}>
          <input type="color" value={value} onChange={event => onChange(event.target.value)} aria-label={`${label}: pick`} />
        </label>
        <input
          className="look__hex"
          value={draft}
          spellCheck={false}
          maxLength={7}
          aria-label={`${label}: hex`}
          onChange={event => setDraft(event.target.value)}
          onBlur={event => commit(event.target.value)}
          onKeyDown={event => { if (event.key === "Enter") commit(event.currentTarget.value); }}
        />
      </div>
    </div>
  );
}

/** Accents that read well and mean nothing else in monte: blues, violets, pinks, teals, a grey. */
const SUGGESTED_ACCENTS = [
  { hex: "#8b93f8", name: "Periwinkle" },
  { hex: "#6aa8ff", name: "Sky" },
  { hex: "#4cc4d6", name: "Teal" },
  { hex: "#b48cf5", name: "Violet" },
  { hex: "#e07ad8", name: "Orchid" },
  { hex: "#f08bb4", name: "Pink" },
  { hex: "#c7c9d1", name: "Silver" },
];

const MODES: RadioCard<ThemeMode>[] = [
  { value: "light", label: "Light", icon: "sun" },
  { value: "dark", label: "Dark", icon: "moon" },
  { value: "system", label: "System", icon: "monitor" },
];

export function AppearanceSettings() {
  useTopics("prefs");
  const p = state.prefs;
  const mode = p.theme;
  const [view, setView] = useState<"themes" | "custom">(p.palette === "custom" ? "custom" : "themes");
  // Pointing at a theme tries it on the whole console; leaving puts yours back.
  const trying = useRef<PaletteId | null>(null);
  const tryOn = (palette: PaletteId | null) => {
    trying.current = palette;
    applyAppearance(currentLook(palette ?? state.prefs.palette));
  };
  useEffect(() => () => { if (trying.current) applyAppearance(currentLook()); }, []);

  const custom = resolvePalette("custom", mode, { accent: p.customAccent, chrome: p.customChrome });
  const setCustom = (key: "customAccent" | "customChrome", hex: string) => {
    setPref(key, hex);
    if (state.prefs.palette !== "custom") setPref("palette", "custom");
  };

  // Pointing at a theme, or moving to it with the keyboard, tries it on the whole console.
  const preview = (palette: PaletteId | null) => tryOn(palette);
  const group = (name: string, kind: "neutral" | "tinted") => (
    <div className="look__group">
      <SectionLabel as="h3">{name}</SectionLabel>
      <RadioCards<PaletteId>
        label={`${name} themes`}
        layout="grid"
        checkmark
        className="look__themes"
        value={p.palette}
        onChange={id => { trying.current = null; setPref("palette", id); }}
        onPreview={preview}
        options={PALETTES.filter(x => x.group === kind).map(x => {
          const { frame, accent } = paletteSwatch(x.id, mode);
          return { value: x.id, label: x.label, media: <span className="look__orb" style={{ "--frame": frame, "--accent": accent } as CSSProperties} /> };
        })}
      />
    </div>
  );

  return (
    <div className="look">
      <Section title="Mode" detail="Light or dark, or as your computer is set. Shift+T switches between light and dark.">
        <RadioCards<ThemeMode> label="Mode" layout="row" size="sm" className="look__modes" value={p.themeMode} onChange={value => setPref("themeMode", value)} options={MODES} />
      </Section>

      <Section title="Theme" detail="The frame, the surfaces and the accent. Alert colours and the market's never change with it.">
        <div className="look__tabs">
          <Tabs label="Theme" value={view} onChange={setView} items={[{ value: "themes", label: "Themes" }, { value: "custom", label: "Custom theme" }]} />
        </div>
        {view === "themes" ? (
          <>
            {group("Neutral", "neutral")}
            {group("Tinted", "tinted")}
            {p.palette === "custom" ? <p className="look__detail">Your custom theme is in use; pick one here to leave it.</p> : null}
          </>
        ) : (
          <div className="look__custom">
            <ThemeMock palette="custom" mode={mode} />
            <div className="look__custom-controls">
              <ColorField label="Frame and navigation" value={p.customChrome} onChange={hex => setCustom("customChrome", hex)} />
              <ColorField label="Accent" value={p.customAccent} onChange={hex => setCustom("customAccent", hex)} />
              <div className="look__suggest" role="group" aria-label="Suggested accents">
                {SUGGESTED_ACCENTS.map(({ hex, name }) => (
                  <button
                    key={hex}
                    type="button"
                    className={cx("look__chip", p.customAccent.toLowerCase() === hex && "look__chip--on")}
                    style={{ background: hex }}
                    aria-label={name}
                    data-tip={name}
                    aria-pressed={p.customAccent.toLowerCase() === hex}
                    onClick={() => setCustom("customAccent", hex)}
                  />
                ))}
              </div>
              <ul className="look__notes" aria-live="polite">
                {p.palette !== "custom" ? <li><Icon name="info" size={14} /> Change a colour to use this theme.</li> : null}
                {custom.adjusted.chrome ? <li><Icon name="info" size={14} /> The frame is drawn {mode === "dark" ? "darker" : "lighter"} than picked, so text on it stays readable.</li> : null}
                {custom.adjusted.accent ? <li><Icon name="info" size={14} /> The accent is drawn {mode === "dark" ? "lighter" : "darker"} than picked, so it stands out from the page.</li> : null}
                {custom.clash ? <li className="look__note--warn"><Icon name="alert" size={14} /> This accent is close to a colour that already means something (an alert, a gain or loss, a side of the book).</li> : null}
                {!custom.adjusted.chrome && !custom.adjusted.accent && !custom.clash ? <li><Icon name="check" size={14} /> Readable as picked, in {mode}.</li> : null}
              </ul>
            </div>
          </div>
        )}
      </Section>

      <Section title="Market colours" detail="Kept apart from the theme. Blue and orange read apart for colour-blind eyes too.">
        <div className="look__pairs">
          <div className="look__pair">
            <span className="look__pair-label">Bids and asks</span>
            <Segmented<MarketColors>
              label="Bids and asks"
              value={p.marketColors}
              onChange={value => setPref("marketColors", value)}
              options={[
                { value: "blue-orange", label: <Swatches a="var(--blue-400)" b="var(--orange-400)">Blue · orange</Swatches> },
                { value: "green-red", label: <Swatches a="oklch(0.78 0.15 152)" b="oklch(0.68 0.19 24)">Green · red</Swatches> },
              ]}
            />
          </div>
          <div className="look__pair">
            <span className="look__pair-label">Gains and losses</span>
            <Segmented<PnlColors>
              label="Gains and losses"
              value={p.pnlColors}
              onChange={value => setPref("pnlColors", value)}
              options={[
                { value: "green-red", label: <Swatches a="var(--green-400)" b="var(--red-400)">Green · red</Swatches> },
                { value: "blue-orange", label: <Swatches a="var(--blue-400)" b="var(--orange-400)">Blue · orange</Swatches> },
              ]}
            />
          </div>
        </div>
      </Section>

      <Section title="Density" detail="Compact fits more rows of tables and books on a screen.">
        <Segmented<Density>
          label="Density"
          value={p.density}
          onChange={value => setPref("density", value)}
          options={[{ value: "comfortable", label: "Comfortable" }, { value: "compact", label: "Compact" }]}
        />
      </Section>
    </div>
  );
}

function Swatches({ a, b, children }: { a: string; b: string; children: ReactNode }) {
  return (
    <span className="look__swatches">
      <i style={{ background: a }} /><i style={{ background: b }} />
      {children}
    </span>
  );
}
