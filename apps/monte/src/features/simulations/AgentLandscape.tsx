import { memo, useId } from "react";
import { GLYPH_PATH, GLYPH_VIEWBOX } from "../../app/BrandMark.tsx";

export function AgentMark({ shimmer = false }: { shimmer?: boolean }) {
  const id = useId();
  const size = shimmer ? 20 : 22;
  return (
    <svg className="agent-mark" width={size} height={size} viewBox={GLYPH_VIEWBOX} aria-hidden="true">
      <path d={GLYPH_PATH} fill="currentColor" />
      {shimmer && <>
        <defs>
          <clipPath id={id}><path d={GLYPH_PATH} /></clipPath>
          <linearGradient id={`${id}-light`} x1="15%" x2="85%" y2="20%">
            <stop stopColor="var(--color-text)" stopOpacity="0" />
            <stop offset=".5" stopColor="var(--color-text)" stopOpacity=".6" />
            <stop offset="1" stopColor="var(--color-text)" stopOpacity="0" />
          </linearGradient>
        </defs>
        <g clipPath={`url(#${id})`}>
          <rect className="agent-mark__light" width="100%" height="100%" fill={`url(#${id}-light)`} />
        </g>
      </>}
    </svg>
  );
}

// A pair of ridges in the same dot grain as the console. Each row is a
// single dashed curve. No canvas, frame loop or per-dot DOM nodes.
function contours() {
  return Array.from({ length: 32 }, (_, i) => {
    const t = i / 31;
    const floor = 88 + 65 * t;
    const crest = 18 + t * 105;
    const shift = 92 * t;
    return (
      <path key={i} opacity={0.95 - 0.88 * t} strokeWidth={1.85 - t * 0.75}
        strokeDashoffset={i % 2 ? 2.5 : 0}
        d={`M-12 ${floor} C120 ${floor + 42} 186 ${crest - 5} ${278 + shift} ${crest + 20}
            S${372 + shift} ${floor + 8} ${460 + shift} ${crest + 26}
            S660 ${floor + 18} 812 ${floor - 30}`} />
    );
  });
}

export const AgentLandscape = memo(function AgentLandscape() {
  const gradient = useId();
  return (
    <div className="agent-landscape" aria-hidden="true">
      <svg viewBox="0 0 800 164" preserveAspectRatio="none" fill="none">
        <defs>
          <linearGradient id={gradient}>
            <stop stopColor="currentColor" stopOpacity=".08" />
            <stop offset=".32" stopColor="currentColor" stopOpacity=".95" />
            <stop offset=".57" stopColor="var(--color-accent-strong)" />
            <stop offset=".8" stopColor="currentColor" stopOpacity=".58" />
            <stop offset="1" stopColor="currentColor" stopOpacity=".1" />
          </linearGradient>
        </defs>
        <g stroke={`url(#${gradient})`} strokeLinecap="round" strokeDasharray=".1 5">
          {contours()}
        </g>
      </svg>
    </div>
  );
});
