import type { HTMLAttributes, ReactNode } from "react";
import { cx } from "./cx.ts";
import { Grip } from "./Grip.tsx";
import "./Card.css";

export interface CardProps extends HTMLAttributes<HTMLElement> {
  flush?: boolean;
  sunken?: boolean;
  as?: "section" | "div" | "article";
}

export function Card({ flush, sunken, as: Tag = "section", className, ...rest }: CardProps) {
  return <Tag className={cx("ds-card", flush && "ds-card--flush", sunken && "ds-card--sunken", className)} {...rest} />;
}

export interface CardHeaderProps {
  title: ReactNode;
  subtitle?: ReactNode;
  actions?: ReactNode;
  children?: ReactNode;
  id?: string;
  /** Makes the header pick the card up, with six dots before the title (from `useReorder`). */
  reorder?: Reorderable;
}

/** What `useReorder` gives one card: the element to drag it by, and its keyboard grip. */
export interface Reorderable {
  handle: HTMLAttributes<HTMLElement>;
  grip: HTMLAttributes<HTMLButtonElement>;
}

export function CardHeader({ title, subtitle, actions, children, id, reorder }: CardHeaderProps) {
  return (
    <header className={cx("ds-card__header", reorder && "ds-movable")} {...reorder?.handle}>
      {reorder ? <Grip {...reorder.grip} /> : null}
      <div className="ds-card__titles">
        <h2 className="ds-card__title" id={id}>{title}</h2>
        {subtitle ? <span className="ds-card__subtitle">{subtitle}</span> : null}
      </div>
      {children}
      {actions ? <div className="ds-card__actions">{actions}</div> : null}
    </header>
  );
}

export function CardBody({ className, ...rest }: HTMLAttributes<HTMLDivElement>) {
  return <div className={cx("ds-card__body", className)} {...rest} />;
}
