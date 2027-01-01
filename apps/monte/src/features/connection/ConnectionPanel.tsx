import { useEffect, useLayoutEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { Button, Card, Icon, ListItem, TextField, cx } from "../../ds/index.ts";
import { backendAnswers, backendLabel } from "../../lib/api.ts";
import { isDesktop } from "../../lib/desktop.ts";
import { dataLive, useStore, waitingForStrategies } from "../../lib/store.ts";
import { desktopStatus, probeHost, sshHosts, type DesktopStatus, type Found, type SshHost } from "./desktop.ts";
import { sshAdvice, silentBackendAdvice, type SshAdvice } from "../../lib/sshAdvice.ts";
import "./connection.css";

export type Link = "unset" | "connecting" | "up" | "down";

interface Intro {
  onLinked: (linked: boolean) => void;
  render: (status: { link: Link; data: boolean; direct: boolean }, panel: ReactNode) => ReactNode;
}

const MAX_OFFERED = 6;

const PROBE_LABEL: Record<Found | "checking", string> = {
  checking: "asking…",
  backend: "backend here",
  noBackend: "no backend on this port",
  unreachable: "cannot log in",
};

const PHASE_LINK: Record<string, Link> = { unset: "unset", connecting: "connecting", up: "up", direct: "up", down: "down" };

/**
 * The server to connect to, and the connection coming up as it really does:
 * the tunnel, the viewer answering through it, the first data arriving.
 */
export function ConnectionPanel({ intro }: { intro?: Intro }) {
  const onLinked = intro?.onLinked;
  const [desktop, setDesktop] = useState<DesktopStatus | null>();
  const editable = isDesktop && desktop?.direct === false;
  const [host, setHost] = useState("");
  const [port, setPort] = useState("8787");
  const [filled, setFilled] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [answers, setAnswers] = useState(false);
  const [hosts, setHosts] = useState<SshHost[]>([]);
  // What each host answered when asked for the backend, by alias.
  const [probes, setProbes] = useState<Record<string, Found | "checking">>({});
  const [probeNotes, setProbeNotes] = useState<Record<string, string>>({});
  // When the tunnel came up, to tell a backend still starting from one not there.
  const [upSince, setUpSince] = useState<number | null>(null);
  const [now, setNow] = useState(() => Date.now());
  const live = useStore(dataLive);
  const waiting = useStore(waitingForStrategies);
  const search = useRef(0);
  const edited = useRef(false);

  useEffect(() => {
    let alive = true;
    let timer: number;
    const poll = async () => {
      // The local settings can be edited while a slow backend is timing out.
      const health = backendAnswers();
      const status = isDesktop ? await desktopStatus() : null;
      if (!alive) return;
      setDesktop(status);
      const healthy = await health;
      if (!alive) return;
      setAnswers(healthy);
      setNow(Date.now());
      timer = window.setTimeout(poll, 1500);
    };
    void poll();
    return () => { alive = false; window.clearTimeout(timer); };
  }, []);

  // The aliases in ~/.ssh/config, ranked by the port in the form.
  useEffect(() => {
    if (!editable || !filled) return;
    setHosts([]);
    let alive = true;
    void sshHosts(Number(port) || 8787).then(found => { if (alive) setHosts(found); });
    return () => { alive = false; };
  }, [editable, filled, port]);

  // Populate only saved settings. Discovery never changes the destination.
  useEffect(() => {
    if (!editable || !desktop || filled || edited.current) return;
    setFilled(true);
    if (desktop.settings.remotePort) setPort(String(desktop.settings.remotePort));
    if (desktop.settings.sshHost) setHost(desktop.settings.sshHost);
  }, [desktop, editable, filled]);

  const realPhase = (desktop?.status.phase ?? (isDesktop ? "unset" : "direct")).toLowerCase();
  // A failure, or an attempt, for a host no longer in the field is no longer
  // the news: the field is what the operator is about to connect to.
  const tried = desktop?.status.host ?? "";
  const stale = !!desktop && !desktop.direct && (host.trim() !== desktop.settings.sshHost
    || Number(port) !== desktop.settings.remotePort);
  const phase = stale ? "unset" : realPhase;
  const link: Link = PHASE_LINK[phase] ?? "unset";
  const tunnel = link === "up";
  const data = live && tunnel && !saving;
  const linked = data && answers;
  useLayoutEffect(() => { onLinked?.(!isDesktop || linked); }, [linked, onLinked]);
  useEffect(() => { setUpSince(tunnel ? Date.now() : null); }, [tunnel]);

  const validPort = /^[0-9]+$/.test(port) && Number(port) >= 1 && Number(port) <= 65535;
  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (!editable || saving || !host.trim() || !validPort) return;
    setSaving(true);
    setError("");
    try {
      const response = await fetch("/__desktop/connection", { method: "POST", signal: AbortSignal.timeout(10000), body: new URLSearchParams({ host: host.trim(), port: port.trim() }) });
      if (!response.ok) setError(await response.text());
      else {
        // A new document binds every request to the new connection generation.
        location.reload();
        return;
      }
    } catch (failure) {
      setError((failure as Error).message);
    }
    setSaving(false);
  };

  const staleNote = stale && realPhase === "down" ? `${tried} did not connect` : "";
  const down = phase === "down" ? `${desktop?.status.detail || "ssh stopped"}${desktop?.status.retryIn ? ` · trying again in ${desktop.status.retryIn}s` : ""}` : "";
  // What to do about it: from what ssh said, or a backend silent behind an open tunnel.
  const advice: SshAdvice | null = phase === "down"
    ? sshAdvice(desktop?.status.detail ?? "", desktop?.status.host || host)
    : editable && tunnel && !answers && upSince != null && now - upSince > 5000 ? silentBackendAdvice(port) : null;
  // While typing, the hosts that match; once the field holds one, all of them.
  const chosen = host.trim();
  const typed = hosts.some(h => h.alias === chosen) ? "" : chosen.toLowerCase();
  const offered = hosts.filter(h => !typed || h.alias.toLowerCase().includes(typed) || h.hostName?.toLowerCase().includes(typed)).slice(0, MAX_OFFERED);
  const probing = Object.values(probes).includes("checking");
  // What hosts answered was for the port asked about.
  useLayoutEffect(() => {
    setProbes({});
    setProbeNotes({});
    setError("");
    return () => { search.current++; };
  }, [host, port]);

  // Asked for: each host offered is asked, at once, whether the backend is
  // behind it on this port.
  const findBackend = async () => {
    const asked = offered.map(h => h.alias);
    setProbes(Object.fromEntries(asked.map(alias => [alias, "checking" as const])));
    setProbeNotes({});
    const request = ++search.current;
    await Promise.all(asked.map(async alias => {
      const probe = await probeHost(alias, port.trim() || "8787");
      if (request !== search.current) return;
      setProbes(now => ({ ...now, [alias]: probe.found }));
      setProbeNotes(now => ({ ...now, [alias]: probe.detail }));
    }));
  };
  const panel = (
    <div className="connection-editor">
      <Card as="div" flush className="connection-editor__card">
        {isDesktop && !desktop ? (
          <p role="status">{desktop === undefined ? "Loading connection settings…" : "Cannot read connection settings. Retrying…"}</p>
        ) : editable ? (
          <div className="connection-editor__section">
            <form className="connection-editor__form" onSubmit={submit}>
              <TextField label="SSH host" placeholder="alias or user@machine" value={host} disabled={saving} onChange={event => { edited.current = true; setHost(event.target.value); }} autoComplete="off" spellCheck={false} autoCapitalize="off" required />
              <TextField label="Remote port" inputMode="numeric" pattern="[0-9]+" value={port} disabled={saving} onChange={event => { edited.current = true; setPort(event.target.value); }} required />
              <Button type="submit" variant={linked ? "secondary" : "primary"} disabled={saving || !host.trim() || !validPort}>{saving ? "Saving…" : tunnel ? "Reconnect" : "Connect"}</Button>
            </form>
            {!intro && stale && filled ? (
              <p className="connection-editor__muted">Connect saves the destination on this device and reloads the console.</p>
            ) : null}
            {offered.length ? (
              <div className="connection-editor__hosts" role="group" aria-label="Hosts from ~/.ssh/config">
                <span className="connection-editor__hosts-label">
                  From your ~/.ssh/config
                  {offered.length > 1 ? (
                    <button type="button" className="connection-editor__find" disabled={saving || probing || !validPort} onClick={() => void findBackend()}>
                      <Icon name="search" size={11} />
                      {probing ? "Looking…" : `Find the backend on port ${port.trim() || 8787}`}
                    </button>
                  ) : null}
                </span>
                <div className="connection-editor__host-list">
                  {offered.map(h => {
                    const probe = probes[h.alias];
                    const tag = probe ? PROBE_LABEL[probe] : h.forwardsViewer ? `forwards ${port || 8787}` : "";
                    return (
                      <button
                        key={h.alias}
                        type="button"
                        className={cx("connection-editor__host", h.alias === chosen && "is-selected", probe && `is-${probe}`)}
                        aria-pressed={h.alias === chosen}
                        disabled={saving} data-tip={probeNotes[h.alias] || undefined} aria-description={probeNotes[h.alias] || undefined}
                        onClick={() => { edited.current = true; setHost(h.alias); }}
                      >
                        <span className="connection-editor__host-alias">{h.alias}</span>
                        {tag ? <span className="connection-editor__host-tag">{tag}</span> : null}
                        <span className="connection-editor__host-meta">{h.hostName || h.user ? `${h.user ? `${h.user}@` : ""}${h.hostName ?? h.alias}` : ""}</span>
                        <span className="connection-editor__host-mark" aria-hidden="true">{h.alias === chosen ? <Icon name="check" size={11} /> : null}</span>
                      </button>
                    );
                  })}
                </div>
              </div>
            ) : hosts.length === 0 ? (
              <p className="connection-editor__muted">Enter an SSH alias or <code>user@machine</code>.</p>
            ) : null}
          </div>
        ) : (
          <div className="connection-editor__items">
            <ListItem as="div" leading="monitor" title={isDesktop ? "Direct connection" : "Browser connection"}
              detail={<code>{desktop?.status.detail || backendLabel}</code>} />
          </div>
        )}
        <ul className="connection-editor__checks" aria-live="polite">
          {isDesktop ? <Check state={tunnel ? "done" : link === "down" ? "failed" : link === "connecting" ? "busy" : "idle"} label={desktop?.direct ? "Backend address set" : "SSH tunnel open"} detail={down} note={staleNote} /> : null}
          <Check state={tunnel && answers ? "done" : tunnel || !isDesktop ? "busy" : "idle"} label="The backend answers" />
          <Check state={data ? "done" : tunnel && answers ? "busy" : "idle"} label="Snapshot received"
            note={data && waiting ? "No strategies reported yet. You can check the backend in Overview." : undefined} />
        </ul>
      </Card>
      {advice ? <Advice advice={advice} /> : null}
      {error ? <p className="connection-editor__error" role="alert">{error}</p> : null}
    </div>
  );
  return intro ? intro.render({ link, data, direct: !isDesktop || !!desktop?.direct }, panel) : panel;
}

/** What to do, with the command to run once offered to copy. */
function Advice({ advice }: { advice: SshAdvice }) {
  const [result, setResult] = useState("Copy");
  const timer = useRef<number | undefined>(undefined);
  useEffect(() => () => window.clearTimeout(timer.current), []);
  const copy = () => {
    if (!advice.command) return;
    const feedback = (label: string) => {
      window.clearTimeout(timer.current);
      setResult(label);
      timer.current = window.setTimeout(() => setResult("Copy"), 2000);
    };
    if (!navigator.clipboard) return feedback("Copy manually");
    void navigator.clipboard.writeText(advice.command).then(() => feedback("Copied"), () => feedback("Copy manually"));
  };
  return (
    <div className="connection-editor__advice" role="status">
      <p>{advice.text}</p>
      {advice.command ? (
        <div className="connection-editor__command">
          <code>{advice.command}</code>
          <Button size="sm" variant="ghost" onClick={copy}><span role="status">{result}</span></Button>
        </div>
      ) : null}
    </div>
  );
}

function Check({ state: now, label, detail, note }: { state: "idle" | "busy" | "done" | "failed"; label: string; detail?: string; note?: string }) {
  const icon = now === "done" ? "check" : now === "failed" ? "critical" : null;
  return (
    <li className={cx("connection-editor__check", `is-${now}`)}>
      <span className="connection-editor__check-mark" aria-hidden="true">{icon ? <Icon name={icon} size={14} /> : null}</span>
      <span>{label}<span className="sr-only">: {{ idle: "not yet", busy: "in progress", done: "done", failed: "failed" }[now]}</span>{detail ? <small>{detail}</small> : null}{note ? <small className="connection-editor__check-note">{note}</small> : null}</span>
    </li>
  );
}
