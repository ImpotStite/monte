import { useLayoutEffect, useRef, useState, type ReactNode } from "react";

/**
 * A chart that takes the height its cell is given by the cards beside it. The
 * chart sits on top of the cell rather than inside its flow, so it never
 * makes the cell taller.
 */
export function FillHeight({ min, children }: { min: number; children: (height: number) => ReactNode }) {
  const ref = useRef<HTMLDivElement>(null);
  const [height, setHeight] = useState(min);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const measure = () => setHeight(Math.max(min, Math.floor(el.clientHeight)));
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => observer.disconnect();
  }, [min]);
  return (
    <div className="fill-height" ref={ref} style={{ minHeight: min }}>
      <div className="fill-height__inner">{children(height)}</div>
    </div>
  );
}
