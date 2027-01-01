import { useEffect, useState, type FormEvent } from "react";
import { Button, Meter, TextField, cx } from "../../ds/index.ts";
import type { Strategy } from "../../lib/types.ts";
import * as f from "../../lib/format.ts";
import { drawdownLevel, sameMode } from "../../lib/health.ts";
import { limitEffect } from "../../lib/controlPolicy.ts";
import { controlState, useStrategyControl } from "../../app/controls.tsx";
import { state, tradedInstruments } from "../../lib/store.ts";
import { quoteOf } from "../../lib/market.ts";

/** A limit as typed: a number of 0 or more, or null for anything else. */
const typed = (text: string) => (text.trim() !== "" && Number(text) >= 0 ? f.finite(text) : null);

/**
 * How far the drawdown is from the limits in the form, which moves as they
 * are typed: what they would do is seen before they are applied.
 */
function LimitsPreview({ strategy, reduce, shutdown }: { strategy: Strategy; reduce: number; shutdown: number }) {
  const drawdown = f.finite(strategy.drawdown);
  if (drawdown == null) return <div className="limits__preview">The distance to a limit is unknown: the PnL mark is invalid.</div>;
  // The track ends at the last limit that is on.
  const end = shutdown || reduce;
  if (!end) return <div className="limits__preview">Both limits are off: no drawdown would stop it.</div>;
  if (shutdown && reduce > shutdown) return <div className="limits__preview limits__preview--warning">Reduce must not be above Stop.</div>;
  const effect = limitEffect(strategy, reduce, shutdown);
  const level = effect === "Stopped" ? "critical" : drawdownLevel({ ...strategy, drawdown_reduce: reduce, drawdown_shutdown: shutdown });
  const left = [
    reduce ? `${f.fixed(reduce - drawdown, 2)} to Reduce` : "Reduce is off",
    shutdown ? `${f.fixed(shutdown - drawdown, 2)} to Stop` : "Stop is off",
  ];
  const changed = reduce !== Number(strategy.drawdown_reduce) || shutdown !== Number(strategy.drawdown_shutdown);
  // Limits already passed say so; the ones being typed say what applying them does.
  const text = !effect ? left.join(" · ")
    : changed && !sameMode(strategy.mode, effect === "Stopped" ? "Stopped" : "ReducePosition") ? `Drawdown is already past this: it would switch to ${effect} at once`
      : `Drawdown is past the ${effect === "Stopped" ? "Stop" : "Reduce"} limit`;
  return (
    <div className={cx("limits__preview", effect && `limits__preview--${effect === "Stopped" ? "critical" : "warning"}`)}>
      <Meter value={drawdown / end} mark={reduce && shutdown ? reduce / shutdown : null} tone={level === "ok" ? "" : level} label={`Drawdown ${f.fixed(drawdown, 2)} of ${f.exactLimit(end)}`} />
      <span>{text}</span>
    </div>
  );
}

/** The drawdown limits, to change: in the Controls tab, and by the drawdown figure itself. */
export function LimitsForm({ strategy }: { strategy: Strategy }) {
  const control = useStrategyControl();
  const pending = state.pending.get(strategy.strategy_id);
  const locked = !controlState(strategy).allows();
  const [reduce, setReduce] = useState(String(strategy.drawdown_reduce ?? ""));
  const [shutdown, setShutdown] = useState(String(strategy.drawdown_shutdown ?? ""));
  const [errors, setErrors] = useState<{ reduce?: string; shutdown?: string }>({});
  const unit = quoteOf(tradedInstruments(strategy));
  const inUnit = (label: string) => (unit ? `${label} (${unit})` : label);

  // A new strategy, or limits changed elsewhere, refill the form.
  useEffect(() => {
    setReduce(String(strategy.drawdown_reduce ?? ""));
    setShutdown(String(strategy.drawdown_shutdown ?? ""));
    setErrors({});
  }, [strategy.strategy_id, strategy.session_id, strategy.drawdown_reduce, strategy.drawdown_shutdown]);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    const r = Number(reduce);
    const s = Number(shutdown);
    // As the bot checks them: 0 turns a limit off, and the order only matters when both are on.
    const bad = (text: string, value: number) => (text.trim() === "" || !(Number.isFinite(value) && value >= 0) ? "A number of 0 or more; 0 turns it off" : undefined);
    const found = { reduce: bad(reduce, r), shutdown: bad(shutdown, s) };
    if (!found.reduce && !found.shutdown && r > 0 && s > 0 && r > s) found.reduce = "Must not be above shutdown";
    setErrors(found);
    if (found.reduce || found.shutdown) return;
    control.setLimits(strategy, r, s);
  };
  const unchanged = Number(reduce) === Number(strategy.drawdown_reduce) && Number(shutdown) === Number(strategy.drawdown_shutdown)
    && reduce.trim() !== "" && shutdown.trim() !== "";
  return (
    <form className="limits" onSubmit={submit}>
      <TextField label={inUnit("Reduce at")} type="number" step="any" min="0" value={reduce} error={errors.reduce} onChange={e => { setReduce(e.target.value); setErrors({}); }} disabled={locked} />
      <TextField label={inUnit("Stop at")} type="number" step="any" min="0" value={shutdown} error={errors.shutdown} onChange={e => { setShutdown(e.target.value); setErrors({}); }} disabled={locked} />
      <Button type="submit" variant="primary" disabled={locked || unchanged} data-tip={unchanged ? "These are the limits in effect" : undefined}>
        {pending?.kind === "limits" ? "Applying…" : "Apply limits"}
      </Button>
      <LimitsPreview strategy={strategy} reduce={typed(reduce) ?? Number(strategy.drawdown_reduce)} shutdown={typed(shutdown) ?? Number(strategy.drawdown_shutdown)} />
    </form>
  );
}
