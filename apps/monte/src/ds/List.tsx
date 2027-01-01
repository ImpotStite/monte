// A list of rows, each a leading tile, what it is (a title with its tags and
// a line or two under it) and, on the right, its control or action. Settings,
// the health panel and other lists of things share it, so they read alike.

import type { ReactNode } from "react";
import { cx } from "./cx.ts";
import { Icon, type IconName } from "./Icon.tsx";
import "./List.css";

/**
 * Rows divided by hairlines. `bordered` puts them in one rounded box, for a
 * list standing on its own; without it the list fills the card it sits in.
 */
export function List({ label, bordered, className, children }: {
  label?: string;
  bordered?: boolean;
  className?: string;
  children: ReactNode;
}) {
  return (
    <ul className={cx("ds-list", bordered && "ds-list--bordered", className)} aria-label={label}>
      {children}
    </ul>
  );
}

/**
 * One row. `leading` is an icon (drawn in a tile) or any node, such as a
 * logo. `addon` follows the title (tags); `detail` and `meta` are the lines
 * under it. `size="lg"` is for settings: roomier, its control centred and,
 * in a narrow container, moved under the text.
 */
export function ListItem({ leading, title, addon, detail, meta, action, size = "md", as: Tag = "li", className }: {
  leading?: IconName | ReactNode;
  title: ReactNode;
  addon?: ReactNode;
  detail?: ReactNode;
  meta?: ReactNode;
  action?: ReactNode;
  size?: "md" | "lg";
  as?: "li" | "div";
  className?: string;
}) {
  return (
    <Tag className={cx("ds-list-item", `ds-list-item--${size}`, className)}>
      {leading != null ? (
        <span className="ds-list-item__tile" aria-hidden>
          {typeof leading === "string" ? <Icon name={leading as IconName} size={16} /> : leading}
        </span>
      ) : null}
      <span className="ds-list-item__body">
        <span className="ds-list-item__title">{title}{addon}</span>
        {detail ? <span className="ds-list-item__detail">{detail}</span> : null}
        {meta ? <span className="ds-list-item__meta">{meta}</span> : null}
      </span>
      {action ? <span className="ds-list-item__action">{action}</span> : null}
    </Tag>
  );
}
