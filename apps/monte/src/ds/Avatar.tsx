import type { CSSProperties, ReactNode } from "react";
import { cx } from "./cx.ts";
import "./Avatar.css";

function hue(text: string): number {
  let h = 0;
  for (const ch of text) h = (h * 31 + ch.charCodeAt(0)) % 360;
  return h;
}

export interface AvatarProps {
  /** Shown when there is no logo; its initials make the monogram. */
  name: string;
  logo?: ReactNode;
  size?: number;
  square?: boolean;
  title?: string;
}

/** A logo, or a monogram with a stable color derived from the name. */
export function Avatar({ name, logo, size = 20, square, title }: AvatarProps) {
  const style = { "--avatar-size": `${size}px`, "--avatar-hue": hue(name) } as CSSProperties;
  return (
    <span className={cx("ds-avatar", square && "ds-avatar--square", !logo && "ds-avatar--monogram")} style={style} data-tip={title ?? name} role="img" aria-label={title ?? name}>
      {logo ?? name.replace(/[^A-Za-z0-9]/g, "").slice(0, size >= 24 ? 2 : 1).toUpperCase()}
    </span>
  );
}

/** A main avatar with a smaller one in its corner, e.g. a token on its venue. */
export function AvatarPair({ main, badge }: { main: ReactNode; badge: ReactNode }) {
  return (
    <span className="ds-avatar-pair">
      {main}
      <span className="ds-avatar-pair__badge">{badge}</span>
    </span>
  );
}
