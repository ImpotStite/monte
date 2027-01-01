import { useEffect, useRef, useState } from "react";

/**
 * `value`, taken at most once every `ms`: for a figure large enough that each
 * of its changes catches the eye. Another `subject`, or a first value, is
 * shown at once: it is not a change of the one before.
 */
export function usePaced<T>(value: T, ms: number, subject: unknown): T {
  const [shown, setShown] = useState({ value, subject });
  const takenAt = useRef(0);
  const latest = useRef(value);
  latest.current = value;
  const other = shown.subject !== subject || shown.value == null || value == null;
  useEffect(() => {
    if (shown.subject === subject && Object.is(shown.value, value)) return;
    const take = () => {
      takenAt.current = performance.now();
      setShown({ value: latest.current, subject });
    };
    const wait = other ? 0 : takenAt.current + ms - performance.now();
    if (wait <= 0) {
      take();
      return;
    }
    const timer = setTimeout(take, wait);
    return () => clearTimeout(timer);
  }, [value, subject, ms, other, shown]);
  return other ? value : shown.value;
}
