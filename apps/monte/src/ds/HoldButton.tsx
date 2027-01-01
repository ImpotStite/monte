import { useEffect, useRef, useState, type ReactNode } from "react";
import { cx } from "./cx.ts";
import { Icon, type IconName } from "./Icon.tsx";
import "./HoldButton.css";

type Phase = "idle" | "holding" | "sending" | "done";

/**
 * A destructive action confirmed by holding the button down instead of a
 * dialog. A fill sweeps across while it is held; letting go early pulls it
 * back. Escape, losing focus or scrolling cancel. Enter and Space cannot be
 * held reliably, so from the keyboard it calls `onKeyboard`, which should ask
 * for confirmation the usual way.
 *
 * When `onConfirm` returns a promise, the button says "Sending…" until it
 * settles and shows the check only if it resolved to something other than
 * false; otherwise it goes back to rest (the caller says what went wrong).
 */
export function HoldButton({
  children, onConfirm, onKeyboard, icon, holdingLabel = "Keep holding…", doneLabel = "Done",
  duration = 1200, disabled, className,
}: {
  children: ReactNode;
  onConfirm: () => unknown;
  onKeyboard: () => void;
  icon?: IconName;
  holdingLabel?: ReactNode;
  doneLabel?: ReactNode;
  duration?: number;
  disabled?: boolean;
  className?: string;
}) {
  const [phase, setPhase] = useState<Phase>("idle");
  const timer = useRef<number | undefined>(undefined);
  const reset = useRef<number | undefined>(undefined);
  const button = useRef<HTMLButtonElement>(null);
  const hold = duration;

  const cancel = () => {
    window.clearTimeout(timer.current);
    timer.current = undefined;
    setPhase(p => (p === "holding" ? "idle" : p));
  };

  useEffect(() => {
    if (phase !== "holding") return;
    const onKey = (event: KeyboardEvent) => { if (event.key === "Escape") cancel(); };
    window.addEventListener("keydown", onKey);
    window.addEventListener("scroll", cancel, true);
    window.addEventListener("blur", cancel);
    return () => {
      window.removeEventListener("keydown", onKey);
      window.removeEventListener("scroll", cancel, true);
      window.removeEventListener("blur", cancel);
    };
  }, [phase]);

  useEffect(() => () => {
    window.clearTimeout(timer.current);
    window.clearTimeout(reset.current);
  }, []);

  useEffect(() => {
    if (disabled && phase === "holding") cancel();
  }, [disabled, phase]);

  const label = (text: ReactNode, glyph: IconName | undefined) => (
    <>
      {glyph ? <Icon name={glyph} size={14} /> : null}
      <span>{text}</span>
    </>
  );
  const text = phase === "holding" ? holdingLabel : phase === "sending" ? "Sending…" : phase === "done" ? doneLabel : children;
  const glyph = phase === "done" ? "check" : icon;

  return (
    <button
      ref={button}
      type="button"
      className={cx("ds-hold", className)}
      data-phase={phase}
      disabled={disabled}
      style={{ ["--hold-duration" as string]: `${hold}ms` }}
      onPointerDown={event => {
        if (event.button !== 0 || phase !== "idle") return;
        button.current?.setPointerCapture?.(event.pointerId);
        setPhase("holding");
        timer.current = window.setTimeout(() => {
          timer.current = undefined;
          const result = onConfirm();
          const finish = (ok: unknown) => {
            setPhase(ok === false ? "idle" : "done");
            if (ok !== false) reset.current = window.setTimeout(() => setPhase("idle"), 1400);
          };
          if (result instanceof Promise) {
            setPhase("sending");
            result.then(finish, () => finish(false));
          } else finish(result);
        }, hold);
      }}
      onPointerUp={cancel}
      onPointerCancel={cancel}
      onLostPointerCapture={cancel}
      onContextMenu={event => event.preventDefault()}
      onClick={event => {
        // A pointer click is handled by the hold; detail 0 means keyboard.
        if (event.detail === 0 && phase === "idle") onKeyboard();
      }}
    >
      <span className="ds-hold__base">{label(text, glyph)}</span>
      {/* The same label in the fill colour, revealed as the fill sweeps over. */}
      <span className="ds-hold__fill" aria-hidden="true">{label(text, glyph)}</span>
      <span className="sr-only" aria-live="polite">{phase === "done" ? doneLabel : ""}</span>
    </button>
  );
}
