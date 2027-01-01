import { createContext, useContext, useEffect, useRef, type ReactNode } from "react";
import { Card as Surface, ListItem, cx, type IconName } from "../../ds/index.ts";
import { runReveal, type Painter } from "../../ds/dither.ts";
import { useReducedMotion } from "../../ds/motion.ts";
import { state, useStore } from "../../lib/store.ts";
import { SCENE } from "./scenes.ts";

export const SceneDelay = createContext(0);

export function Scene({ paint, tone, label }: { paint: Painter; tone?: "ok" | "critical" | "warning"; label: string }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const theme = useStore(() => state.prefs.theme);
  const still = useReducedMotion();
  const painter = useRef(paint);
  painter.current = paint;
  const delayMs = useContext(SceneDelay);
  useEffect(() => {
    if (!canvas.current) return;
    const node = canvas.current;
    let stop: (() => void) | undefined;
    const resize = new ResizeObserver(() => {
      stop?.();
      stop = runReveal(node, (ctx, t) => painter.current(ctx, t), { ...SCENE, cell: 2, arriveMs: stop ? 0 : 520, delayMs, animate: true });
    });
    resize.observe(node);
    return () => { resize.disconnect(); stop?.(); };
  }, [theme, still, tone, still ? paint : null]);
  return <canvas ref={canvas} className={cx("onboarding__scene", tone && `onboarding__scene--${tone}`)} role="img" aria-label={label} />;
}

export function Step({ headingRef, title, subtitle, children, scene }: { headingRef: React.Ref<HTMLHeadingElement>; title: string; subtitle: ReactNode; children?: ReactNode; scene: ReactNode }) {
  return (
    <section className="onboarding__step">
      <div className="onboarding__plate">{scene}</div>
      <hgroup className="onboarding__heading">
        <h1 id="onboarding-title" ref={headingRef} tabIndex={-1} className="onboarding__title">{title}</h1>
        <p className="onboarding__subtitle">{subtitle}</p>
      </hgroup>
      <div className="onboarding__body">{children}</div>
    </section>
  );
}

export type HeadingRef = { headingRef: React.Ref<HTMLHeadingElement> };

/** The box every step after the welcome keeps its content in: sections, a line between each. */
export function Card({ children }: { children: ReactNode }) {
  return <Surface as="div" flush className="onboarding__card">{children}</Surface>;
}

/** A line of a card: an icon, a name and what it means, and maybe a control at the end. */
export function Item({ icon, title, children, aside }: { icon: IconName; title: ReactNode; children?: ReactNode; aside?: ReactNode }) {
  return <ListItem as="div" leading={icon} title={title} detail={children} action={aside} />;
}
