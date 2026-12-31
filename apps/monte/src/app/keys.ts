/*
 * Keyboard shortcuts: one table, read by everything that shows or runs them.
 *
 * A shortcut is spelled as text. Keys of a chord join with "+" ("mod+k",
 * "shift+n", "alt+ArrowLeft"); the steps of a sequence are separated by a
 * space ("g o"). "mod" is ⌘ on a Mac and Ctrl elsewhere. Letters are written
 * in lower case; a symbol is written as typed ("?", "[", "+"), since Shift,
 * Option or AltGr are part of how it is typed on one layout or another.
 *
 * The dispatcher, the shortcut sheet, the command menu and the hints in
 * tooltips all read the same table, so what is shown is what works.
 */
import { useSyncExternalStore } from "react";
import type { IconName } from "../ds/index.ts";
import type { Route } from "./router.ts";

export type Scope = "global" | Route["page"];

export interface Shortcut {
  id: string;
  /** The spelling shown, and the first that works. */
  keys: string;
  /** Other spellings that do the same: an arrow beside a letter. */
  also?: string[];
  label: string;
  /** Section of the shortcut sheet. */
  group: string;
  scope: Scope;
  /** Returns false when it did not apply, so the key goes on to the page. */
  run: (event: KeyboardEvent) => void | false;
  /** Only offered while this holds. */
  when?: () => boolean;
  /** Also listed as an action in the command menu. */
  command?: { icon?: IconName; label?: string };
  /** Works while typing in a field. */
  inFields?: boolean;
  /** Left out of the sheet: shown once under another entry. */
  hidden?: boolean;
}

const SEQUENCE_MS = 1200;
const MODIFIERS = new Set(["Shift", "Meta", "Control", "Alt", "CapsLock", "Fn"]);

/** The spelling of a key press, in the form shortcuts are written. */
export function keyOf(event: KeyboardEvent): string | null {
  if (MODIFIERS.has(event.key)) return null;
  const mods: string[] = [];
  if (event.metaKey || event.ctrlKey) mods.push("mod");
  // Match the native Connection menu accelerator even when Shift types "<".
  if (mods.length && event.shiftKey && !event.altKey && event.code === "Comma") return "mod+shift+,";
  let key = event.key;
  // Option + a letter types a special character on a Mac: read the key itself.
  if (event.altKey && /^Key[A-Z]$/.test(event.code)) key = event.code.slice(3);
  // A symbol is matched by what it types: on many layouts "[" or "]" needs
  // Option or AltGr, and that key is part of typing it, not a modifier.
  const symbol = key.length === 1 && !/[a-z0-9 ]/i.test(key);
  if (event.altKey && !symbol) mods.push("alt");
  if (key.length === 1 && /[a-z]/i.test(key)) {
    if (event.shiftKey) mods.push("shift");
    key = key.toLowerCase();
  } else if (key.length > 1 && event.shiftKey) {
    mods.push("shift");
  }
  return [...mods, key].join("+");
}

/** A single printable key, or a sequence of them: what can fire while typing elsewhere by accident. */
export function isCharacterShortcut(keys: string): boolean {
  return keys.split(" ").every(step => step.length === 1 || /^shift\+.$/.test(step));
}

// ---------- The pending first step of a sequence ----------

let pending: string | null = null;
let pendingTimer: number | undefined;
const listeners = new Set<() => void>();
const emit = () => listeners.forEach(listener => listener());

function setPending(step: string | null) {
  window.clearTimeout(pendingTimer);
  pending = step;
  if (step) pendingTimer = window.setTimeout(() => setPending(null), SEQUENCE_MS);
  emit();
}

/** The first key of a sequence waiting for its second, for the hint that lists what can follow. */
export function usePendingStep(): string | null {
  return useSyncExternalStore(
    listener => { listeners.add(listener); return () => listeners.delete(listener); },
    () => pending,
  );
}

// ---------- Dispatch ----------

export interface DispatchContext {
  scope: Scope;
  /** Single-character shortcuts are on (they can be turned off for speech input and the like). */
  characterKeys: boolean;
  /** A dialog or menu holds the keyboard: only shortcuts meant to work over it run. */
  overlay: boolean;
}

function spellings(shortcut: Shortcut): string[] {
  return [shortcut.keys, ...(shortcut.also ?? [])];
}

function applies(shortcut: Shortcut, context: DispatchContext): boolean {
  if (shortcut.scope !== "global" && shortcut.scope !== context.scope) return false;
  if (shortcut.when && !shortcut.when()) return false;
  return true;
}

const typing = (target: EventTarget | null) =>
  target instanceof HTMLElement && (target.isContentEditable || target.matches("input:not([type=checkbox]):not([type=radio]):not([type=range]), textarea, select"));

/**
 * Enter, Space and the arrows belong to a focused control (a button, a link,
 * a menu, a set of options), not to the page behind it.
 */
const onControl = (target: EventTarget | null) =>
  target instanceof Element && target.closest("button, a, [role^='menu'], [role='option'], [role='radio'], [role='tab'], [role='slider'], [role='listbox']") != null;

/** Runs the shortcut a key press spells, if any. Returns whether one ran. */
export function dispatch(event: KeyboardEvent, shortcuts: Shortcut[], context: DispatchContext): boolean {
  if (event.defaultPrevented || event.isComposing) return false;
  const step = keyOf(event);
  if (!step) return false;
  const inField = typing(event.target);
  const usable = (shortcut: Shortcut, spelling: string) => {
    if (!applies(shortcut, context)) return false;
    if (inField && !shortcut.inFields) return false;
    if (context.overlay && !shortcut.inFields) return false;
    if (!context.characterKeys && isCharacterShortcut(spelling)) return false;
    return true;
  };

  if (pending) {
    const sequence = `${pending} ${step}`;
    setPending(null);
    for (const shortcut of shortcuts) {
      if (spellings(shortcut).includes(sequence) && usable(shortcut, sequence)) {
        if (shortcut.run(event) === false) return false;
        event.preventDefault();
        return true;
      }
    }
    // An unknown second step is swallowed rather than run on its own.
    event.preventDefault();
    return true;
  }

  const navigation = step === "Enter" || step === " " || step.startsWith("Arrow");
  if (navigation && onControl(event.target)) return false;

  for (const shortcut of shortcuts) {
    if (spellings(shortcut).includes(step) && usable(shortcut, step)) {
      if (shortcut.run(event) === false) continue;
      event.preventDefault();
      return true;
    }
  }
  const starts = shortcuts.some(shortcut => spellings(shortcut).some(s => s.startsWith(`${step} `) && usable(shortcut, s)));
  if (starts) {
    event.preventDefault();
    setPending(step);
    return true;
  }
  return false;
}

/** Shortcuts that can follow a pending first step, for the hint shown while waiting. */
export function followers(step: string, shortcuts: Shortcut[], context: DispatchContext): { key: string; label: string }[] {
  const seen = new Set<string>();
  const out: { key: string; label: string }[] = [];
  for (const shortcut of shortcuts) {
    if (!applies(shortcut, context)) continue;
    const [first, second] = shortcut.keys.split(" ");
    if (first !== step || !second || seen.has(shortcut.id)) continue;
    seen.add(shortcut.id);
    out.push({ key: second, label: shortcut.label });
  }
  return out;
}

/** The shortcuts that work here and now, for the sheet and the menu. */
export function available(shortcuts: Shortcut[], scope: Scope): Shortcut[] {
  return shortcuts.filter(shortcut => !shortcut.hidden && (shortcut.scope === "global" || shortcut.scope === scope) && (!shortcut.when || shortcut.when()));
}

/** Clears a sequence half typed, when the page loses the keyboard. */
export function cancelPending() {
  if (pending) setPending(null);
}
