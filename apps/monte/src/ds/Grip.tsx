import type { ButtonHTMLAttributes } from "react";
import { cx } from "./cx.ts";
import { Icon } from "./Icon.tsx";
import "./Grip.css";

/**
 * The six dots a movable card is picked up by. Spread `useReorder`'s
 * `grip(index)` on it: it is also the keyboard's way in (Space, arrows,
 * Space). The header around it carries `handle(index)` and the class
 * `ds-movable`, so the whole header can be dragged.
 */
export function Grip({ className, ...rest }: ButtonHTMLAttributes<HTMLButtonElement>) {
  return (
    <button type="button" className={cx("ds-grip", className)} data-tip="Drag to move, or Space then arrows" {...rest}>
      <Icon name="grip" size={14} />
    </button>
  );
}
