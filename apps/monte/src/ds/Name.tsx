import { cx } from "./cx.ts";
import "./Name.css";

/** The end that tells one name from its neighbours: "_00019" in "lighter_hypeusdcp_00019". */
function tailOf(name: string): string {
  const cut = Math.max(name.lastIndexOf("_"), name.lastIndexOf("-"));
  const tail = cut > 0 ? name.slice(cut) : "";
  return tail.length > 1 && tail.length <= 8 ? tail : "";
}

/** A name that gives way in its middle, so what tells it from the others is always read. */
export function Name({ children, className }: { children: string; className?: string }) {
  const tail = tailOf(children);
  return (
    <span className={cx("ds-name", className)}>
      <span className="ds-name__head">{tail ? children.slice(0, -tail.length) : children}</span>
      {tail ? <span className="ds-name__tail">{tail}</span> : null}
    </span>
  );
}
