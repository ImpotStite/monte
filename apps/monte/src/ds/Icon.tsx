// One stroke icon set, drawn on a 24 grid with 1.75 strokes.

const PATHS = {
  overview: "M4 4h7v7H4zM13 4h7v4h-7zM13 10h7v10h-7zM4 13h7v7H4z",
  markets: "M7 4v16M17 4v16M4.5 8h5v7h-5zM14.5 7h5v6h-5z",
  strategy: "M4 18l5-6 4 3 7-9M15 6h5v5",
  search: "M11 18a7 7 0 1 0 0-14 7 7 0 0 0 0 14zM20 20l-4-4",
  sun: "M12 16a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4",
  moon: "M20 14.5A8 8 0 0 1 9.5 4 8 8 0 1 0 20 14.5z",
  chevronDown: "M6 9l6 6 6-6",
  chevronLeft: "M15 6l-6 6 6 6",
  chevronRight: "M9 6l6 6-6 6",
  chevronUp: "M6 15l6-6 6 6",
  arrowLeft: "M19 12H5M11 6l-6 6 6 6",
  arrowRight: "M5 12h14M13 6l6 6-6 6",
  close: "M6 6l12 12M18 6L6 18",
  plus: "M12 5v14M5 12h14",
  minus: "M5 12h14",
  info: "M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18zM12 11v5M12 8h.01",
  alert: "M12 3l9.5 16.5h-19zM12 10v4M12 17h.01",
  critical: "M8 3h8l5 5v8l-5 5H8l-5-5V8zM12 8v5M12 16h.01",
  check: "M5 12.5l4.5 4.5L19 7.5",
  more: "M5 12h.01M12 12h.01M19 12h.01",
  sidebar: "M4 5h16v14H4zM9.5 5v14",
  monitor: "M3 5h18v11H3zM8 20h8M12 16v4",
  panelRight: "M4 5h16v14H4zM14.5 5v14",
  keyboard: "M3 6.5h18v11H3zM7 10.5h.01M11 10.5h.01M15 10.5h.01M8 14h8",
  bell: "M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15zM10 20.5a2 2 0 0 0 4 0",
  grip: "M9 6h.01M15 6h.01M9 12h.01M15 12h.01M9 18h.01M15 18h.01",
  copy: "M9 9h11v11H9zM5 15V4h11",
  arrowUp: "M12 19V5M6 11l6-6 6 6",
  arrowDown: "M12 5v14M18 13l-6 6-6-6",
  stop: "M7 7h10v10H7z",
  target: "M12 4a8 8 0 1 0 0 16a8 8 0 1 0 0-16zM12 2v4M12 18v4M2 12h4M18 12h4M12 11.5v1",
  play: "M8 5l11 7-11 7z",
  flask: "M9.5 3h5M10.5 3v6.2L5.2 18.4A1.7 1.7 0 0 0 6.7 21h10.6a1.7 1.7 0 0 0 1.5-2.6L13.5 9.2V3M7.6 15h8.8",
  lock: "M6 11h12v9H6zM8.5 11V7.5a3.5 3.5 0 0 1 7 0V11",
  unlock: "M6 11h12v9H6zM8.5 11V7.5a3.5 3.5 0 0 1 6.8-1.2",
  shield: "M12 3l8 3v6c0 4.5-3.4 8.3-8 9-4.6-.7-8-4.5-8-9V6z",
  bolt: "M13 3L5 14h6l-1 7 8-11h-6z",
  layers: "M12 3l9 5-9 5-9-5zM3 13l9 5 9-5",
  log: "M5 5h14M5 10h14M5 15h9M5 20h6",
  sliders: "M4 7h10M18 7h2M4 17h4M12 17h8M16 5v4M10 15v4",
  orders: "M5 4h14v16H5zM9 9h6M9 13h6M9 17h3",
  chart: "M4 20V4M4 20h16M8 15l4-4 3 3 5-6",
  pulse: "M3 12h4l3-7 4 14 3-7h4",
  book: "M5 6h9M5 10h14M5 14h11M5 18h7",
  pin: "M9.5 4h5l-.8 5.5 3.3 3.3H7l3.3-3.3zM12 12.8V20",
  popout: "M14 4h6v6M20 4l-8.5 8.5M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5",
  undo: "M9 15L4 10l5-5M4 10h10.5a5.5 5.5 0 0 1 0 11H11",
  wallet: "M4 7.5A2.5 2.5 0 0 1 6.5 5H18v4M4 7.5V18a1 1 0 0 0 1 1h15V9H6.5A2.5 2.5 0 0 1 4 7.5zM16 14h.01",
} as const;

export type IconName = keyof typeof PATHS;

/** An icon's outline on its 24 grid, for drawing it elsewhere (a canvas). */
export function iconPath(name: IconName): string {
  return PATHS[name];
}

export interface IconProps {
  name: IconName;
  size?: number;
  className?: string;
  title?: string;
}

/**
 * Chevrons carry a hidden stem. Inside a button marked `ds-button--morph` the
 * chevron steps 2px forward on hover and the stem draws in, so it reads as an
 * arrow: this goes somewhere.
 */
const STEMS: Partial<Record<IconName, string>> = {
  chevronUp: "M12 8v11",
  chevronDown: "M12 16V5",
  chevronLeft: "M8 12h11",
  chevronRight: "M16 12H5",
};

/**
 * Every icon is drawn this much larger than the size asked for, so the whole
 * set grows with the type in one place instead of at each call.
 */
const ICON_SCALE = 1.2;

export function Icon({ name, size = 16, className, title }: IconProps) {
  const stem = STEMS[name];
  const px = Math.round(size * ICON_SCALE);
  return (
    <svg
      width={px}
      height={px}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth={1.75}
      strokeLinecap="round"
      strokeLinejoin="round"
      className={className ? `ds-icon ${className}` : "ds-icon"}
      data-icon={name}
      aria-hidden={title ? undefined : true}
      role={title ? "img" : undefined}
    >
      {title ? <title>{title}</title> : null}
      <path className={stem ? "ds-icon__head" : undefined} d={PATHS[name]} />
      {stem ? <path className="ds-icon__stem" d={stem} pathLength={1} /> : null}
    </svg>
  );
}
