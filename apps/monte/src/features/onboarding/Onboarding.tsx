// The introduction: five steps on the first start of the desktop app, each
// leaving something done or known. It welcomes, connects (the one step that
// cannot be skipped until there is a connection), says what controls can do
// and how Stop is held, asks for notifications in context, and shows the keys
// that matter. Each step's picture is printed in the way the wordmark is.

import { useEffect, useId, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { useReducedMotion } from "../../ds/motion.ts";
import { Button, HoldButton, KeyCombo, StatusDot, Switch, cx, reducedMotion, useToast, type StatusTone } from "../../ds/index.ts";
import { clickTradingBuilt, controlsEnabled } from "../../lib/api.ts";
import { isDesktop } from "../../lib/desktop.ts";
import { dataLive, setPref, state, useStore } from "../../lib/store.ts";
import { preloadSounds } from "../../lib/sounds.ts";
import { recheckControls, refusalNote } from "../../app/controls.tsx";
import { notificationDetail, toggleNotifications } from "../../app/notifications.ts";
import { alerts, controls, keys } from "./scenes.ts";
import { Card, Item, Scene, SceneDelay, Step, type HeadingRef } from "./Step.tsx";
import { Connect } from "./Connect.tsx";
import { rememberIntro, type IntroKey } from "./intro.ts";
import { useIntroDialog } from "./IntroCover.tsx";
import { GLYPH_PATH, REST_PATH, printIn } from "../../app/BrandMark.tsx";
import type { IconName } from "../../ds/Icon.tsx";
import GradientASCII, { GLOW_COLORS } from "../../ds/Backdrop.tsx";
import "./onboarding.css";

const STEPS = ["Welcome", "Connect", "Controls", "Alerts", "Keys"] as const;

const AFTER_FLIGHT_MS = 220;
const OPEN_MS = 1200;
const FLOOR_FPS = 24;

/** The wordmark's width on the welcome step, and its height once it has flown to the top. */
const HERO_WIDTH = 150;
const TOP_HEIGHT = 18;
const MARK_RATIO = 1024 / 242;

export function Onboarding({ startAt = 0, doneKey, onReveal, onDone }: {
  startAt?: number;
  doneKey: IntroKey | null;
  onReveal: () => void;
  onDone: () => void;
}) {
  const [step, setStep] = useState(startAt);
  const [linked, setLinked] = useState(!isDesktop);
  const [leaving, setLeaving] = useState(false);
  const theme = useStore(() => state.prefs.theme);
  const still = useReducedMotion();
  const heading = useRef<HTMLHeadingElement>(null);
  const hero = useRef<HTMLDivElement>(null);
  const top = useRef<HTMLSpanElement>(null);
  const logo = useRef<HTMLDivElement>(null);
  const root = useIntroDialog();
  const last = STEPS.length - 1;
  // The connection step holds until there is one; every other can be passed.
  const blocked = step === 1 && !linked;
  const canClose = linked || (doneKey !== null && state.prefs[doneKey]);

  const [dir, setDir] = useState(1);
  const go = (to: number) => {
    if (leaving || to < 0 || to > last) return;
    setDir(to > step ? 1 : -1);
    setStep(to);
  };
  const finish = () => {
    if (leaving || !canClose) return;
    if (linked && doneKey) setPref(doneKey, true);
    if (reducedMotion()) onDone();
    else {
      onReveal();
      setLeaving(true);
    }
  };

  useLayoutEffect(() => rememberIntro(step), [step]);

  const live = useStore(dataLive);
  useEffect(() => {
    if (step !== 1 && isDesktop) setLinked(live);
  }, [live, step]);

  const previous = useRef(startAt);
  const sceneDelay = previous.current === 0 && step !== 0 ? AFTER_FLIGHT_MS : 0;
  useEffect(() => { previous.current = step; }, [step]);

  // A new step: its heading takes the focus, for screen readers and the keys.
  useLayoutEffect(() => {
    root.current?.querySelector(".onboarding__main")?.scrollTo(0, 0);
    heading.current?.focus({ preventScroll: true });
  }, [step]);

  // ← → between steps (not while typing), Esc to the end.
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (leaving) { event.preventDefault(); return; }
      if (event.altKey || event.ctrlKey || event.metaKey || event.defaultPrevented || event.repeat) return;
      if (event.key === "Tab") {
        const items = [...root.current!.querySelectorAll<HTMLElement>("button:enabled,input:enabled,[tabindex='0']")]
          .filter(item => item.getClientRects().length);
        const first = items[0], lastItem = items.at(-1);
        if (event.shiftKey && event.target === first) {
          event.preventDefault();
          lastItem?.focus();
        } else if (event.shiftKey && event.target === heading.current) {
          event.preventDefault();
          (items.find(el => el.closest("header")) ?? lastItem)?.focus();
        } else if (!event.shiftKey && event.target === lastItem) {
          event.preventDefault();
          first?.focus();
        }
        return;
      }
      const typing = event.target instanceof HTMLElement && event.target.matches("input, textarea, select");
      if (event.key === "Escape") {
        if (root.current?.querySelector('[data-phase="holding"]')) return;
        event.preventDefault();
        if (typing) (event.target as HTMLElement).blur();
        else finish();
      } else if (!typing && event.key === "ArrowRight" && !blocked) {
        event.preventDefault();
        if (step === last) finish();
        else go(step + 1);
      } else if (!typing && event.key === "ArrowLeft") {
        event.preventDefault();
        go(step - 1);
      }
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  });

  // The wordmark: large on the welcome step, then flown to the top centre for
  // the others. Placed by transform from its large size, so it stays one
  // object that moves; on the first placement and on a resize it jumps.
  const placed = useRef(false);
  useLayoutEffect(() => {
    const mark = logo.current;
    const slot = step === 0 ? hero.current : top.current;
    if (!mark || !slot || leaving) return;
    const place = (animate: boolean) => {
      const box = slot.getBoundingClientRect();
      mark.classList.toggle("is-flying", animate && !reducedMotion());
      mark.style.transform = `translate(${box.left}px, ${box.top}px) scale(${box.width / HERO_WIDTH})`;
    };
    place(placed.current);
    placed.current = true;
    const onResize = () => place(false);
    window.addEventListener("resize", onResize);
    return () => window.removeEventListener("resize", onResize);
  }, [step, leaving]);

  // Printed in once, as the console's wordmark is.
  const letters = useRef<SVGGElement>(null);
  const svg = useRef<SVGSVGElement>(null);
  const maskId = `intro-mark-${useId().replace(/[^a-zA-Z0-9_-]/g, "")}`;
  useLayoutEffect(() => {
    if (!svg.current || !letters.current || still) return;
    const run = printIn(svg.current, letters.current, maskId, { delayMs: 0, durationMs: 600 });
    return () => run.stop();
  }, [maskId, still]);

  // The end: the glow on the floor rises until it fills the page, the page
  // clears under it, and it goes on up and out, uncovering the console from the
  // bottom; meanwhile the wordmark flies to its place there and settles.
  useLayoutEffect(() => {
    if (!leaving) return;
    if (still) { onDone(); return; }
    const mark = logo.current;

    const home = document.querySelector<SVGSVGElement>(".sidenav__brand .brand__mark");
    const homeBox = home?.getBoundingClientRect();
    const word = home?.closest<HTMLElement>(".brand__word") ?? null;
    const visibility = word?.style.visibility;
    if (mark && home && homeBox && homeBox.width > 0) {
      // Folded to its "m", the console's mark shows the first letter only.
      const rest = home.querySelector(".brand__rest");
      mark.classList.toggle("is-folded", rest ? getComputedStyle(rest).opacity === "0" : false);
      if (word) word.style.visibility = "hidden";
      mark.classList.add("is-landing");
      mark.style.transform = `translate(${homeBox.left}px, ${homeBox.top}px) scale(${homeBox.width / HERO_WIDTH})`;
    } else if (mark) {
      mark.classList.add("is-fading");
    }

    const timer = window.setTimeout(onDone, OPEN_MS);
    return () => {
      window.clearTimeout(timer);
      if (word) word.style.visibility = visibility ?? "";
    };
  }, [leaving, still, onDone]);

  return (
    <dialog
      ref={root}
      style={{ "--intro-exit": `${OPEN_MS}ms` } as React.CSSProperties}
      onCancel={event => event.preventDefault()}
      className={cx("intro-surface", "onboarding", isDesktop && "onboarding--desktop", leaving && "is-leaving")}
      aria-labelledby="onboarding-title"
    >
      {still ? null : <Floor rising={leaving} light={theme === "light"} />}
      {/* The window moves by this bar, as by the console's title bar it covers. */}
      <header className="onboarding__top" data-tauri-drag-region="">
        <span className="onboarding__corner">
          {step < last && canClose ? <Button variant="ghost" size="sm" onClick={finish}>{linked ? "Skip" : "Close"}</Button> : null}
        </span>
        <span ref={top} className="onboarding__top-slot" style={{ width: TOP_HEIGHT * MARK_RATIO, height: TOP_HEIGHT }} aria-hidden="true" />
        <Progress step={step} />
      </header>
      <main className="onboarding__main">
        <div className="onboarding__inner" style={{ "--dir": dir } as React.CSSProperties}>
          <SceneDelay.Provider value={sceneDelay}>
          {step === 0 ? <Welcome headingRef={heading} heroRef={hero} /> : null}
          {step === 1 ? <Connect headingRef={heading} onLinked={setLinked} /> : null}
          {step === 2 ? <Controls headingRef={heading} /> : null}
          {step === 3 ? <Alerts headingRef={heading} /> : null}
          {step === 4 ? <Keys headingRef={heading} /> : null}
          </SceneDelay.Provider>
        </div>
      </main>
      <footer className="onboarding__bottom">
        {step > 0 ? <Button variant="secondary" onClick={() => go(step - 1)}>Back</Button> : <span />}
        {step < last
          ? <Button variant="primary" disabled={blocked} onClick={() => go(step + 1)}>{step === 0 ? "Start" : "Next"}</Button>
          : <Button variant="primary" disabled={!linked} onClick={finish}>Open monte</Button>}
      </footer>
      <div ref={logo} className="onboarding__logo" style={{ width: HERO_WIDTH }} aria-hidden="true">
        <svg ref={svg} viewBox="0 0 1024 242" width={HERO_WIDTH} height={HERO_WIDTH / MARK_RATIO} fill="currentColor">
          <g ref={letters}>
            <path fillRule="evenodd" clipRule="evenodd" d={GLYPH_PATH} />
            <path className="onboarding__logo-rest" fillRule="evenodd" clipRule="evenodd" d={REST_PATH} />
          </g>
        </svg>
      </div>
    </dialog>
  );
}

/** Five lines that fill as the steps go by. */
function Progress({ step }: { step: number }) {
  return (
    <div className="onboarding__progress">
      <ol className="onboarding__cells" aria-label={`Step ${step + 1} of ${STEPS.length}: ${STEPS[step]}`}>
        {STEPS.map((name, i) => (
          <li key={name} className={cx("onboarding__cell", i < step && "is-done", i === step && "is-current")} aria-hidden="true" />
        ))}
      </ol>
    </div>
  );
}

/** A share of the way from a to b, eased at both ends; 0 before a, 1 after b. */
function phase(p: number, a: number, b: number) {
  const x = Math.max(0, Math.min(1, (p - a) / (b - a)));
  return x < 0.5 ? 4 * x * x * x : 1 - (-2 * x + 2) ** 3 / 2;
}

/**
 * The glow on the floor, behind everything. When monte opens it rises in one
 * movement: it climbs, grows and brightens until it fills the page; the page
 * clears under it; and it goes on up and out of the top, its lower edge
 * uncovering the console from the bottom as it goes.
 */
function Floor({ rising, light }: { rising: boolean; light: boolean }) {
  const [p, setP] = useState(0);
  useEffect(() => {
    if (!rising) return;
    const begin = performance.now();
    let frame = 0;
    let last = 0;
    const tick = (now: number) => {
      const x = Math.min(1, (now - begin) / OPEN_MS);
      // Only animate during the exit, at the same cadence as the canvas.
      if (now - last >= 1000 / FLOOR_FPS - 2 || x === 1) {
        setP(x);
        last = now;
      }
      if (x < 1) frame = requestAnimationFrame(tick);
    };
    frame = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(frame);
  }, [rising]);
  const up = phase(p, 0, 0.5);
  const away = phase(p, 0.42, 1);
  // The mask: clear below `tail`, full from 30% above it to 44% under `head`, clear above `head`.
  const head = 62 + up * 200;
  const tail = -40 + away * 170;
  const mask = `linear-gradient(to top, transparent ${tail}%, #000 ${tail + 30}%, #000 ${head - 44}%, transparent ${head}%)`;
  return (
    <GradientASCII
      className="onboarding__backdrop"
      aria-hidden="true"
      fps={FLOOR_FPS}
      dpr={1}
      mouseInteraction={false}
      clickEffect="none"
      style={{ maskImage: mask, WebkitMaskImage: mask }}
      shape="rise"
      colors={GLOW_COLORS}
      cellSize={11}
      scale={1 + up * 1.5}
      lift={up * 0.75 + away * 0.75}
      gradientOpacity={0.55 + up * 0.45}
      glyphOpacity={0.5 + up * 0.35}
      glow={0.12}
      lightMode={light}
    />
  );
}

function Welcome({ headingRef, heroRef }: HeadingRef & { heroRef: React.Ref<HTMLDivElement> }) {
  // The wordmark itself is drawn over this place, so it can fly on from here.
  const scene = <div ref={heroRef} className="onboarding__hero" style={{ width: HERO_WIDTH, height: HERO_WIDTH / MARK_RATIO }} role="img" aria-label="monte" />;
  return (
    <Step headingRef={headingRef} title="The console for market making" subtitle="Watch your strategies live, and steer them." scene={scene} />
  );
}

const RULES: { icon: IconName; title: string; text: string }[] = [
  { icon: "stop", title: "Confirm Stop", text: "Hold Stop by the strategy's name or confirm it in a dialog." },
  { icon: "sliders", title: "Changes ask first", text: "Reduce can resume trading from Stopped. Review modes and limits before confirming." },
  { icon: "shield", title: "Check the reported mode", text: "With old data you can request Stop. Verify that it took effect." },
];

function Controls({ headingRef }: HeadingRef) {
  const access = useStore(() => state.access);
  const refused = useStore(() => state.controlsRefused);
  const [practice, setPractice] = useState("Practice only. No command is sent.");
  const [checking, setChecking] = useState(false);
  const verdict: { tone: StatusTone; label: string; text: ReactNode } = !controlsEnabled
    ? { tone: "neutral", label: "Read only", text: <>Start with <code>MONTE_CONTROLS=1</code> to send controls.</> }
    : refused
      ? { tone: "warning", label: "Refused", text: refusalNote(refused) }
      : access !== "available"
        ? { tone: "warning", label: access === "checking" ? "Checking" : "Unverified", text: "Waiting for backend verification." }
        : { tone: "ok", label: "Controls on", text: "This console can change modes and limits." };
  return (
    <Step headingRef={headingRef} title="Controls, and how Stop works" subtitle="What this console can change, and what asks first." scene={<Scene paint={controls} label="A pointer holding the Stop button until it stops" />}>
      <Card>
        <div className="onboarding__items">
          {RULES.map(rule => <Item key={rule.title} icon={rule.icon} title={rule.title}>{rule.text}</Item>)}
        </div>
        <div className="onboarding__practice">
          <HoldButton icon="stop" doneLabel="Practiced" onConfirm={() => { setPractice("Practice complete. Check the reported mode after a real Stop."); return true; }}
            onKeyboard={() => setPractice("Keyboard practice. A real Stop opens a confirmation dialog.")}>Practice Stop</HoldButton>
          <span role="status">{practice}</span>
        </div>
        <div className="onboarding__foot onboarding__verdict">
          <StatusDot tone={verdict.tone} />
          <span className="onboarding__verdict-text"><b>{verdict.label}</b> {verdict.text}</span>
          {controlsEnabled && access !== "available" ? (
            <Button size="sm" variant="ghost" disabled={checking} onClick={async () => { setChecking(true); await recheckControls(); setChecking(false); }}>{checking ? "Checking…" : "Check again"}</Button>
          ) : null}
        </div>
      </Card>
    </Step>
  );
}

function Alerts({ headingRef }: HeadingRef) {
  const toast = useToast();
  const notify = useStore(() => state.prefs.notify);
  const sounds = useStore(() => state.prefs.sounds);
  return (
    <Step headingRef={headingRef} title="Alerts that reach you" subtitle="Critical alerts, even with monte in the background." scene={<Scene paint={alerts} label="A critical alert arriving as a system notification" />}>
      <Card>
        <div className="onboarding__items">
          <Item icon="bell" title="System notifications" aside={<Switch checked={notify} onChange={() => void toggleNotifications(toast)}><span className="sr-only">System notifications</span></Switch>}>
            Only while in the background. {notificationDetail(notify)}
          </Item>
          {clickTradingBuilt ? <Item icon="bolt" title="Sounds for click trading" aside={<Switch checked={sounds} onChange={on => { if (on) preloadSounds(); setPref("sounds", on); }}><span className="sr-only">Sounds for click trading</span></Switch>}>
            When it is armed or disarmed, and when an order is placed or not.
          </Item> : null}
        </div>
        <p className="onboarding__foot onboarding__muted">Test delivery in Settings → General.</p>
      </Card>
    </Step>
  );
}

const KEYS: { keys: string; label: string }[] = [
  { keys: "mod+k", label: "Search or run a command, from anywhere" },
  { keys: "g o", label: "Back to the overview" },
  { keys: "n", label: "The next strategy that needs attention" },
  { keys: "j", label: "Next strategy (k, the previous one)" },
  { keys: "c", label: "Open Controls on a strategy" },
  { keys: "?", label: "Every shortcut" },
];

function Keys({ headingRef }: HeadingRef) {
  const enabled = useStore(() => state.prefs.characterKeys);
  return (
    <Step headingRef={headingRef} title="The keys that matter" subtitle={enabled ? "On a strategy, m opens Change mode for review." : "Single-key shortcuts are off. Enable them in Settings → Keyboard."} scene={<Scene paint={keys} label="Command K opening the command palette" />}>
      <Card>
      <dl className="onboarding__keys onboarding__section">
        {KEYS.filter(key => enabled || key.keys.includes("mod+")).map(key => (
          <div key={key.keys}>
            <dt><KeyCombo keys={key.keys} /></dt>
            <dd>{key.label}</dd>
          </div>
        ))}
      </dl>
      <p className="onboarding__foot onboarding__muted">This introduction stays in Settings → General.</p>
      </Card>
    </Step>
  );
}
