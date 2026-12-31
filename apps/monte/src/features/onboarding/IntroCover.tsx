import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { Button } from "../../ds/index.ts";
import "./introCover.css";

/** Keep the console and its portals inert from the first paint. */
export function useIntroDialog() {
  const root = useRef<HTMLDialogElement>(null);
  useLayoutEffect(() => {
    const dialog = root.current!;
    const previous = document.activeElement;
    dialog.showModal();
    return () => {
      dialog.close();
      if (previous instanceof HTMLElement && previous.isConnected) previous.focus({ preventScroll: true });
    };
  }, []);
  return root;
}

/** Immediately opaque. Only show progress if startup actually takes time. */
export function IntroCover({ onSettings }: { onSettings?: () => void }) {
  const root = useIntroDialog();
  const [slow, setSlow] = useState(false);
  useEffect(() => {
    const timer = window.setTimeout(() => setSlow(true), 1000);
    return () => window.clearTimeout(timer);
  }, []);
  const message = onSettings ? "Checking connection settings…" : "Loading introduction…";
  return (
    <dialog ref={root} className="intro-surface intro-cover" aria-label={message} onCancel={event => event.preventDefault()}>
      {slow ? <>
        <p role="status">{message}</p>
        {onSettings ? <Button variant="secondary" onClick={onSettings}>Connection settings</Button> : null}
      </> : null}
    </dialog>
  );
}
