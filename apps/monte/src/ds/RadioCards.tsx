// One choice out of a few, each a card with more to say than a segmented
// option has room for: a mode and what it does, a theme and its swatch.
//
// A radio group as the ARIA pattern has it: one tab stop (the chosen card),
// arrows and Home/End move between cards. With `followFocus` (the default)
// moving also chooses; without it, as for choices that ask to be confirmed,
// arrows only move and Enter or Space chooses.

import { type CSSProperties, type KeyboardEvent, type ReactNode } from "react";
import { cx } from "./cx.ts";
import { Icon, type IconName } from "./Icon.tsx";
import "./RadioCards.css";

export interface RadioCard<T extends string | number> {
  value: T;
  label: ReactNode;
  /** A line or two under the label. */
  description?: ReactNode;
  /** An icon before the label… */
  icon?: IconName;
  /** …or any picture: a swatch, a logo. */
  media?: ReactNode;
  /** After the label: "Now", a count. */
  badge?: ReactNode;
  /** Cannot be chosen now; `reason` says why. */
  disabled?: boolean;
  reason?: ReactNode;
  /** Choosing it is drastic (stopping): its hover border says so. */
  danger?: boolean;
}

const STEP: Record<string, number> = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 };

/** Arrow-key movement for any radio group: returns the radio focused, if one was. */
export function moveRadioFocus(event: KeyboardEvent<HTMLElement>): HTMLElement | null {
  const step = STEP[event.key];
  if (!step && event.key !== "Home" && event.key !== "End") return null;
  const radios = [...event.currentTarget.querySelectorAll<HTMLElement>('[role="radio"]')];
  const at = radios.indexOf(document.activeElement as HTMLElement);
  const next = event.key === "Home" ? 0 : event.key === "End" ? radios.length - 1 : (Math.max(0, at) + step + radios.length) % radios.length;
  event.preventDefault();
  radios[next]?.focus();
  return radios[next] ?? null;
}

export function RadioCards<T extends string | number>({ options, value, onChange, onPreview, label, layout = "grid", size = "md", followFocus = true, checkmark, className }: {
  options: RadioCard<T>[];
  value: T | null;
  onChange: (value: T) => void;
  /** Pointing at or focusing a card, then leaving the group (null): to try a choice on before making it. */
  onPreview?: (value: T | null) => void;
  label: string;
  /** row: equal columns on one line; grid: as many as fit; list: one under another. */
  layout?: "row" | "grid" | "list";
  /** sm: one line, icon and label centred. */
  size?: "sm" | "md";
  followFocus?: boolean;
  /** A check on the chosen card. */
  checkmark?: boolean;
  className?: string;
}) {
  const choose = (option: RadioCard<T>) => {
    if (!option.disabled && option.value !== value) onChange(option.value);
  };
  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    const radio = moveRadioFocus(event);
    if (radio && followFocus) {
      const option = options[Number(radio.dataset.index)];
      if (option) choose(option);
    }
  };
  // The chosen card is the tab stop; with none chosen, the first that can be.
  const stop = options.some(o => o.value === value) ? value : options.find(o => !o.disabled)?.value;
  return (
    <div
      role="radiogroup"
      aria-label={label}
      className={cx("ds-radio-cards", `ds-radio-cards--${layout}`, `ds-radio-cards--${size}`, className)}
      style={layout === "row" ? ({ "--ds-radio-columns": options.length } as CSSProperties) : undefined}
      onKeyDown={onKeyDown}
      onMouseLeave={onPreview ? () => onPreview(null) : undefined}
      onBlur={onPreview ? event => { if (!event.currentTarget.contains(event.relatedTarget as Node | null)) onPreview(null); } : undefined}
    >
      {options.map((option, index) => {
        const checked = option.value === value;
        return (
          <button
            key={String(option.value)}
            type="button"
            role="radio"
            data-index={index}
            aria-checked={checked}
            aria-disabled={option.disabled || undefined}
            tabIndex={option.value === stop ? 0 : -1}
            className={cx("ds-radio-card", !option.description && !option.reason && "ds-radio-card--plain", option.danger && "ds-radio-card--danger", option.disabled && "ds-radio-card--disabled")}
            onClick={() => choose(option)}
            onMouseEnter={onPreview ? () => onPreview(option.value) : undefined}
            onFocus={onPreview ? () => onPreview(option.value) : undefined}
          >
            {option.media ?? (option.icon ? <Icon name={option.icon} size={16} className="ds-radio-card__icon" /> : null)}
            <span className="ds-radio-card__text">
              <span className="ds-radio-card__label">{option.label}{option.badge ? <span className="ds-radio-card__badge">{option.badge}</span> : null}</span>
              {option.description ? <span className="ds-radio-card__description">{option.description}</span> : null}
              {option.disabled && option.reason ? <span className="ds-radio-card__reason">{option.reason}</span> : null}
            </span>
            {checkmark && checked ? <Icon name="check" size={14} className="ds-radio-card__check" /> : null}
          </button>
        );
      })}
    </div>
  );
}
