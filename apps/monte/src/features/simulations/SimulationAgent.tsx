import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { Button, IconButton, Modal, Notice } from "../../ds/index.ts";
import { isDesktop } from "../../lib/desktop.ts";
import { dataLive, state } from "../../lib/store.ts";
import { askAgent, running, type Answer, type Job, type Plan, type Runner } from "./jobs.ts";
import { PlanSummary } from "./Launch.tsx";
import { AgentLandscape, AgentMark } from "./AgentLandscape.tsx";
import { AgentComposer } from "./AgentComposer.tsx";
import "./agent.css";

interface Props {
  runner: Runner;
  job?: Job;
  onClose: () => void;
  onStart: (ticket: string, plan: Plan) => void;
}

type Exchange = Answer & { request: string };

function context(turn: Exchange) {
  const { plan, reply } = turn;
  const inputs = plan ? plan.instruments.join(", ") + " · " + plan.cases.join(" / ") + "\n" : "";
  return [turn.request, (inputs + reply).slice(0, 1600)];
}

function Question({ text }: { text: string }) {
  return <p className="agent-thread__question"><span className="sr-only">You said </span>{text}</p>;
}

function RunContext({ job }: { job: Job }) {
  return (
    <div className="agent-run">
      <strong>{job.plan.title}</strong>
      <ol>{job.plan.cases.map(name => <li key={name}>{name}</li>)}</ol>
    </div>
  );
}

export function SimulationAgent({ runner, job, onClose, onStart }: Props) {
  const [turns, setTurns] = useState<Exchange[]>([]);
  const [draft, setDraft] = useState(job ? "Compare the cases, explain the limitations and suggest a next experiment." : "");
  const [review, setReview] = useState(false);
  const [pending, setPending] = useState("");
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  const thread = useRef<HTMLDivElement>(null);
  const latestReply = useRef<HTMLDivElement>(null);
  const back = useCallback(() => setReview(false), []);
  const last = turns.at(-1);
  const proposal = turns.findLast(turn => turn.plan);
  const stale = proposal && proposal.ticket !== runner.ticket;
  const active = running(runner.jobs[0]);
  const expired = job && !runner.jobs.some(item => item.id === job.id);
  const welcome = !last && !job && !pending && !error;
  const reviewing = review && !stale && !active && proposal?.plan && proposal.ticket
    ? { plan: proposal.plan, ticket: proposal.ticket } : null;

  useEffect(() => () => request.current?.abort(), []);
  useEffect(() => {
    if (stale || active) back();
  }, [stale, active, back]);
  useLayoutEffect(() => {
    const log = thread.current;
    if (!log) return;
    // Keep the first line of a long reply in view.
    const reply = latestReply.current;
    if (reply && !pending && !error) {
      log.scrollTop += reply.getBoundingClientRect().top - log.getBoundingClientRect().top;
    } else log.scrollTop = log.scrollHeight;
  }, [last, pending, review, error]);

  async function send() {
    const question = draft.trim();
    if (request.current || !question || expired || !dataLive() || state.environment !== "Mock") return;
    const controller = new AbortController();
    request.current = controller;
    setError("");
    setPending(question);
    setDraft("");
    try {
      const result = await askAgent([...turns.slice(-4).flatMap(context), question], controller.signal, job?.id);
      if (!controller.signal.aborted) setTurns([...turns, { request: question, ...result }]);
    } catch (reason) {
      if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : "Could not reach the agent.");
      setDraft(question);
    } finally {
      request.current = null;
      setPending("");
    }
  }

  return (
    <Modal wide label={reviewing ? "Review plan" : "Research agent"} onClose={null} onEscape={reviewing ? back : null}
      className="sim-agent" draggableTitlebar={isDesktop}>
      <header className="agent-header" data-tauri-drag-region={isDesktop ? "" : undefined}>
        {reviewing
          ? <Button size="sm" variant="ghost" icon="arrowLeft" onClick={back} data-autofocus>Back to chat</Button>
          : <><AgentMark /><h2>Research agent</h2></>}
        <span className="agent-header__scope">Offline simulations</span>
        <IconButton icon="close" label="Close research agent" variant="ghost" onClick={onClose} />
      </header>
      {!runner.agent ? (
        <div className="agent-welcome agent-setup">
          <AgentLandscape />
          <h3>Set up the research agent</h3>
          <p>Sign in to Codex CLI, then restart the mock with the agent enabled.</p>
          <code>MONTE_SIMULATION_AGENT=codex monte</code>
          <p>Codex receives your messages and recording list. You approve each simulation before it starts.</p>
        </div>
      ) : reviewing ? (
        <>
          <div className="agent-review" tabIndex={0}>
            <h3>Review plan</h3>
            <PlanSummary plan={reviewing.plan} showTitle agent />
          </div>
          <footer className="agent-review__footer">
            <span>Runs locally. Keep the mock open until you save the results.</span>
            {reviewing.plan.available
              ? <Button variant="primary" icon="play" onClick={() => onStart(reviewing.ticket, reviewing.plan)}>
                  {reviewing.plan.demo ? "Start demo" : "Start simulation"}
                </Button>
              : <Button onClick={back}>Revise plan</Button>}
          </footer>
        </>
      ) : (
        <div className={welcome ? "agent-workspace agent-welcome" : "agent-workspace"}>
          {welcome ? <>
            <AgentLandscape />
            <h3>What would you like to test?</h3>
          </> : (
            <div className="agent-thread" ref={thread} tabIndex={0} role="log" aria-label="Conversation">
              {job && <RunContext job={job} />}
              {turns.map((turn, i) => <div key={i} className="agent-turn">
                <Question text={turn.request} />
                <div className="agent-turn__reply" ref={turn === last ? latestReply : undefined}>
                  <AgentMark />
                  <p><span className="sr-only">Agent replied </span>{turn.reply}</p>
                </div>
                {turn.plan && <div className="agent-proposal">
                  <div>
                    <strong>{turn.plan.title}</strong>
                    <p>{turn.plan.cases.join(" · ")}</p>
                  </div>
                  {turn === proposal && !stale && !pending && !expired &&
                    <Button size="sm" variant="primary" iconRight="arrowRight" disabled={active}
                      onClick={() => setReview(true)}>{active ? "Run in progress" : "Review plan"}</Button>}
                </div>}
              </div>)}
              {pending && <div className="agent-turn">
                <Question text={pending} />
                <div className="agent-turn__reply agent-thinking" role="status">
                  <AgentMark /><span>Thinking</span>
                </div>
              </div>}
              {expired && <Notice tone="warning">This run has expired. Start a new conversation.</Notice>}
              {stale && !pending && <Notice tone="warning">The run list changed. Ask for a new plan before starting.</Notice>}
              {error && <Notice tone="warning" live>{error}</Notice>}
            </div>
          )}
          {!expired && <AgentComposer draft={draft} setDraft={setDraft} welcome={welcome} analysis={!!job}
            pending={!!pending} send={send} stop={() => request.current?.abort()} />}
        </div>
      )}
    </Modal>
  );
}
