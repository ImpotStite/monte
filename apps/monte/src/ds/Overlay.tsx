import type { KeyboardEvent as ReactKeyboardEvent, ReactNode } from "react";
import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { cx } from "./cx.ts";
import { Button, IconButton } from "./Button.tsx";
import { Icon, type IconName } from "./Icon.tsx";
import { Kbd, KeyCombo } from "./Status.tsx";
import "./Overlay.css";

// ---------- Modal ----------

export function Modal({ onClose, onEscape = onClose, children, label, wide, className, draggableTitlebar }: {
  /** Null reserves dismissal for an explicit control inside the dialog. */
  onClose: (() => void) | null;
  onEscape?: (() => void) | null;
  children: ReactNode;
  label: string;
  wide?: boolean;
  className?: string;
  /** Keep the desktop window movable while the scrim covers the shell. */
  draggableTitlebar?: boolean;
}) {
  const panel = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const previous = document.activeElement as HTMLElement | null;
    const first = panel.current?.querySelector<HTMLElement>("[data-autofocus]:not(:disabled)")
      ?? panel.current?.querySelector<HTMLElement>("input:not(:disabled), textarea:not(:disabled), button:not(:disabled)");
    first?.focus();
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        // A picked-up item consumes the first Escape to cancel its move.
        if (panel.current?.querySelector('[data-reorder-grip][aria-pressed="true"], [data-lifted]')) return;
        event.preventDefault();
        event.stopPropagation();
        onEscape?.();
      } else if (event.key === "Tab" && panel.current) {
        // Focus stays in the dialog: Tab from its last control goes to its first.
        const focusable = [...panel.current.querySelectorAll<HTMLElement>("button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), a[href], [tabindex]:not([tabindex='-1'])")];
        if (!focusable.length) return;
        const first = focusable[0];
        const last = focusable[focusable.length - 1];
        const inside = panel.current.contains(document.activeElement);
        if (event.shiftKey && (document.activeElement === first || !inside)) { event.preventDefault(); last.focus(); }
        else if (!event.shiftKey && (document.activeElement === last || !inside)) { event.preventDefault(); first.focus(); }
      }
    };
    document.addEventListener("keydown", onKey, true);
    return () => {
      document.removeEventListener("keydown", onKey, true);
      previous?.focus?.();
    };
  }, [onEscape]);
  return createPortal(
    <div className="ds-scrim" onPointerDown={event => {
      if (event.target !== event.currentTarget) return;
      if (onClose) onClose();
      else event.preventDefault();
    }}>
      {draggableTitlebar && <div className="ds-scrim__titlebar" data-tauri-drag-region="" aria-hidden="true" />}
      <div ref={panel} className={cx("ds-modal", wide && "ds-modal--wide", className)} role="dialog" aria-modal="true" aria-label={label}>
        {children}
      </div>
    </div>,
    document.body,
  );
}

// ---------- Confirmation ----------

/**
 * A line in a dialog's body. note: context, set off from what comes before;
 * age: how old the data it is based on is; danger: what the action will do
 * that the operator may not expect.
 */
export function ModalNote({ tone = "note", children }: { tone?: "note" | "age" | "danger"; children: ReactNode }) {
  return <p className={`ds-modal__${tone}`}>{children}</p>;
}

/** Values now and after a change, a row for each: the ones that change in bold. */
export function CompareTable({ rows, before = "Now", after = "New" }: { rows: { label: ReactNode; before: ReactNode; after: ReactNode }[]; before?: string; after?: string }) {
  return (
    <table className="ds-compare">
      <thead><tr><td /><th scope="col">{before}</th><th scope="col">{after}</th></tr></thead>
      <tbody>
        {rows.map((row, i) => (
          <tr key={i}><th scope="row">{row.label}</th><td>{row.before}</td><td>{row.after === row.before ? row.after : <b>{row.after}</b>}</td></tr>
        ))}
      </tbody>
    </table>
  );
}

export interface ConfirmOptions {
  title: string;
  body: ReactNode;
  confirmLabel: string;
  renderAction?: (confirm: () => void) => ReactNode;
  danger?: boolean;
}

type ConfirmFn = (options: ConfirmOptions) => Promise<boolean>;
const ConfirmContext = createContext<ConfirmFn>(async () => false);

/** `const confirm = useConfirm(); if (await confirm({...})) ...` */
export function useConfirm(): ConfirmFn {
  return useContext(ConfirmContext);
}

export function ConfirmProvider({ children }: { children: ReactNode }) {
  const [request, setRequest] = useState<(ConfirmOptions & { resolve: (ok: boolean) => void }) | null>(null);
  const confirm = useCallback<ConfirmFn>(options => new Promise(resolve => setRequest({ ...options, resolve })), []);
  const close = useCallback((ok: boolean) => {
    setRequest(current => {
      current?.resolve(ok);
      return null;
    });
  }, []);
  const cancel = useCallback(() => close(false), [close]);
  return (
    <ConfirmContext.Provider value={confirm}>
      {children}
      {request ? (
        <Modal onClose={cancel} label={request.title}>
          <div className="ds-modal__body">
            <h2 className="ds-modal__title">{request.title}</h2>
            <div className="ds-modal__text">{request.body}</div>
          </div>
          <div className="ds-modal__footer">
            <Button variant="ghost" onClick={cancel} data-autofocus>Cancel</Button>
            {request.renderAction ? request.renderAction(() => close(true)) : <Button variant={request.danger ? "danger" : "primary"} onClick={() => close(true)}>{request.confirmLabel}</Button>}
          </div>
        </Modal>
      ) : null}
    </ConfirmContext.Provider>
  );
}

// ---------- Toasts ----------

export type ToastKind = "ok" | "error" | "info";
/** `about` names what the message is on: a later one on the same thing takes its place. */
export type ToastFn = (message: string, kind?: ToastKind, ms?: number, about?: string) => void;
const ToastContext = createContext<ToastFn>(() => {});

export function useToast(): ToastFn {
  return useContext(ToastContext);
}

const TOAST_ICONS: Record<ToastKind, IconName> = { ok: "check", error: "critical", info: "info" };

/**
 * Short messages in a corner. Confirmations and notes go after a few
 * seconds; an error stays until it is closed, so a refused control is never
 * missed by an operator looking elsewhere. Copy failures and the like can
 * pass `ms` to go on their own.
 */
export function ToastProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<{ id: number; message: string; kind: ToastKind; about?: string }[]>([]);
  const nextId = useRef(0);
  const timers = useRef(new Map<number, ReturnType<typeof setTimeout>>());
  const dismiss = useCallback((id: number) => {
    clearTimeout(timers.current.get(id));
    timers.current.delete(id);
    setToasts(list => list.filter(item => item.id !== id));
  }, []);
  const toast = useCallback<ToastFn>((message, kind = "info", ms, about) => {
    const id = (nextId.current += 1);
    setToasts(list => {
      // At most four, but the cap never takes an error: the oldest note or
      // confirmation goes first, and errors stay until closed, however many.
      const next = (about ? list.filter(item => item.about !== about) : list).concat({ id, message, kind, about });
      while (next.length > 4) {
        const oldest = next.findIndex(item => item.kind !== "error");
        if (oldest < 0) break;
        clearTimeout(timers.current.get(next[oldest].id));
        timers.current.delete(next[oldest].id);
        next.splice(oldest, 1);
      }
      return next;
    });
    const stay = ms ?? (kind === "error" ? null : 4000);
    if (stay != null) timers.current.set(id, setTimeout(() => dismiss(id), stay));
  }, [dismiss]);
  useEffect(() => () => timers.current.forEach(clearTimeout), []);
  return (
    <ToastContext.Provider value={toast}>
      {children}
      {createPortal(
        <div className="ds-toasts">
          {toasts.map(item => (
            <div key={item.id} className={cx("ds-toast", `ds-toast--${item.kind}`)} role={item.kind === "error" ? "alert" : "status"}>
              <Icon name={TOAST_ICONS[item.kind]} size={16} />
              <span className="ds-toast__message">{item.message}</span>
              {item.kind === "error" ? <IconButton icon="close" size="sm" variant="ghost" label="Dismiss" onClick={() => dismiss(item.id)} /> : null}
            </div>
          ))}
        </div>,
        document.body,
      )}
    </ToastContext.Provider>
  );
}

// ---------- Command menu ----------

export interface Command {
  id: string;
  group: string;
  label: string;
  hint?: string;
  icon?: IconName;
  keywords?: string;
  /** The same action's keyboard shortcut, shown at the end of the row. */
  shortcut?: string;
  run: () => void;
}

export function CommandMenu({ commands, onClose }: { commands: Command[]; onClose: () => void }) {
  const [query, setQuery] = useState("");
  const [active, setActive] = useState(0);
  const list = useRef<HTMLDivElement>(null);
  const matches = useMemo(() => {
    const words = query.toLowerCase().split(/\s+/).filter(Boolean);
    return commands.filter(command => {
      const text = `${command.label} ${command.group} ${command.keywords ?? ""}`.toLowerCase();
      return words.every(word => text.includes(word));
    });
  }, [commands, query]);
  useEffect(() => setActive(0), [query]);
  useEffect(() => {
    list.current?.querySelector('[aria-selected="true"]')?.scrollIntoView?.({ block: "nearest" });
  }, [active]);

  const run = (command: Command | undefined) => {
    if (!command) return;
    onClose();
    command.run();
  };
  const onKeyDown = (event: ReactKeyboardEvent) => {
    if (event.key === "ArrowDown") {
      event.preventDefault();
      setActive(i => Math.min(matches.length - 1, i + 1));
    } else if (event.key === "ArrowUp") {
      event.preventDefault();
      setActive(i => Math.max(0, i - 1));
    } else if (event.key === "Enter") {
      event.preventDefault();
      run(matches[active]);
    }
  };

  let lastGroup = "";
  return (
    <Modal onClose={onClose} label="Command menu" className="ds-command">
      <div className="ds-command__input">
        <Icon name="search" size={18} />
        <input
          value={query}
          onChange={event => setQuery(event.target.value)}
          onKeyDown={onKeyDown}
          placeholder="Search strategies, instruments, actions…"
          aria-label="Search commands"
          role="combobox"
          aria-expanded="true"
          aria-controls="command-list"
          data-autofocus
        />
      </div>
      <div className="ds-command__list" id="command-list" role="listbox" ref={list}>
        {matches.length === 0 ? <div className="ds-command__empty">Nothing matches “{query}”</div> : null}
        {matches.map((command, index) => {
          const header = command.group !== lastGroup ? <div className="ds-command__group">{command.group}</div> : null;
          lastGroup = command.group;
          return (
            <div key={command.id}>
              {header}
              <button
                type="button"
                role="option"
                aria-selected={index === active}
                className="ds-command__item"
                onPointerMove={() => setActive(index)}
                onClick={() => run(command)}
              >
                {command.icon ? <Icon name={command.icon} size={16} /> : null}
                {command.label}
                {command.hint ? <span className="ds-command__hint">{command.hint}</span> : null}
                {command.shortcut ? <KeyCombo keys={command.shortcut} className="ds-command__keys" /> : null}
              </button>
            </div>
          );
        })}
      </div>
      <div className="ds-command__footer">
        <span><Kbd>↑</Kbd><Kbd>↓</Kbd> move</span>
        <span><Kbd>↵</Kbd> open</span>
        <span><Kbd>esc</Kbd> close</span>
        <span className="ds-command__footer-end"><Kbd>?</Kbd> all shortcuts</span>
      </div>
    </Modal>
  );
}
