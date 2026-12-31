import { useId, useLayoutEffect, useRef, useState } from "react";
import { Button, Icon, IconButton, KeyCombo } from "../../ds/index.ts";
import { EASE, MOVE_MS, reducedMotion } from "../../ds/motion.ts";

const examples = [
  { icon: "sliders", label: "Compare fees", text: "Compare fees of 1, 2 and 3 bps on the synthetic demo." },
  { icon: "layers", label: "Explore recordings", text: "Which recordings can I use, and how long are they?" },
  { icon: "markets", label: "Test quote widths", text: "Build a Quoter for LIGHTER.MONUSDCP and compare two quote widths." },
] as const;

interface ComposerProps {
  draft: string;
  setDraft: (value: string) => void;
  welcome: boolean;
  analysis: boolean;
  pending: boolean;
  send: () => void;
  stop: () => void;
}

export function AgentComposer({ draft, setDraft, welcome, analysis, pending, send, stop }: ComposerProps) {
  const field = useRef<HTMLTextAreaElement>(null);
  const box = useRef<HTMLDivElement>(null);
  const from = useRef<number | null>(null);
  const [disclose, setDisclose] = useState(false);
  const info = useId();
  const remaining = 1200 - draft.length;
  const valid = !!draft.trim() && remaining >= 0;
  function size() {
    const input = field.current;
    if (!input) return;
    input.style.height = "auto";
    input.style.height = input.scrollHeight + "px";
  }
  useLayoutEffect(size, [draft, welcome]);
  // Follow the editor as it docks below the first exchange. Only the
  // translation moves, so text and controls keep their natural size.
  useLayoutEffect(() => {
    const top = from.current;
    from.current = null;
    const element = box.current;
    if (top == null || !element || reducedMotion()) return;
    const dy = top - element.getBoundingClientRect().top;
    const motion = element.animate([{ transform: `translateY(${dy}px)` }, { transform: "none" }],
      { duration: MOVE_MS, easing: EASE });
    return () => motion.cancel();
  }, [welcome]);
  useLayoutEffect(() => {
    const input = field.current!;
    let width = input.clientWidth;
    const observer = new ResizeObserver(entries => {
      if (entries[0].contentRect.width !== width) {
        width = entries[0].contentRect.width;
        size();
      }
    });
    observer.observe(input);
    return () => observer.disconnect();
  }, []);

  function pick(text: string) {
    setDraft(text);
    field.current?.focus();
  }

  return (
    <div className="agent-composer">
      <div className="agent-composer__box" ref={box}>
        <textarea data-autofocus ref={field} rows={1} value={draft} aria-label={welcome ? "Your request" : "Follow up"}
          aria-invalid={remaining < 0} readOnly={pending}
          placeholder={pending ? "Waiting for a reply…" : welcome ? "Describe an experiment or ask a question…" : "Ask a follow-up…"}
          onChange={event => setDraft(event.target.value)}
          onKeyDown={event => {
            if (event.key === "Enter" && (event.metaKey || event.ctrlKey) && !event.nativeEvent.isComposing) {
              event.preventDefault();
              if (valid && !pending && !event.repeat) send();
            }
          }} />
        <div className="agent-composer__tools">
          <button className="agent-composer__privacy" aria-expanded={disclose} aria-controls={info}
            onClick={() => setDisclose(!disclose)}>
            <Icon name="shield" size={14} /> Shared with Codex <Icon name={disclose ? "chevronUp" : "chevronDown"} size={12} />
          </button>
          {remaining < 120 && <span className={remaining < 0 ? "critical-text" : "muted"} role="status">
            {remaining < 0 ? `${-remaining} over limit` : remaining}
          </span>}
          {!pending && remaining >= 120 && <KeyCombo keys="mod+Enter" />}
          {pending
            ? <IconButton icon="stop" label="Stop waiting" onClick={() => { stop(); field.current?.focus(); }} />
            : <IconButton icon="arrowUp" variant="primary" label="Send" shortcut="mod+Enter"
              disabled={!valid} onClick={event => {
                field.current?.focus();
                if (welcome && event.detail && box.current) from.current = box.current.getBoundingClientRect().top;
                send();
              }} />}
        </div>
        <p id={info} hidden={!disclose} className="agent-composer__details">
          Codex receives your message, up to four previous exchanges and the recording list
          {analysis && ", plus run metrics, the replay window and any agent proposal"}.
          Keep sensitive details out. Closing clears this chat.
        </p>
      </div>
      {welcome && <div className="agent-composer__examples">
        {draft.trim() && !examples.some(example => example.text === draft)
          ? <span>Keep sensitive details out. You’ll review the plan before it runs.</span>
          : examples.map(example => <Button key={example.label} size="sm" icon={example.icon}
              data-tip={example.text} aria-pressed={draft === example.text}
              onClick={() => pick(draft === example.text ? "" : example.text)}>{example.label}</Button>)}
      </div>}
    </div>
  );
}
