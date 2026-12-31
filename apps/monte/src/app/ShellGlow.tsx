// Render one still frame per size or theme. Never run a decorative loop
// alongside the market data stream.
import { memo, useEffect, useState } from "react";
import GradientASCII, { GLOW_COLORS } from "../ds/Backdrop.tsx";

/** Setting up the canvas can hold the main thread, so it lets the page and its first numbers in before. */
const START_MS = 400;

export default memo(function ShellGlow({ light }: { light: boolean }) {
  const [started, setStarted] = useState(false);
  useEffect(() => {
    const timer = setTimeout(() => setStarted(true), START_MS);
    return () => clearTimeout(timer);
  }, []);
  if (!started) return null;
  return (
    <GradientASCII
      className="shell__glow"
      aria-hidden="true"
      shape="rise"
      colors={GLOW_COLORS}
      cellSize={9}
      characters=" .:+x"
      grain={0}
      scale={1}
      lift={1.2}
      gradientOpacity={0}
      glyphOpacity={1}
      glow={0.04}
      still
      dpr={1}
      mouseInteraction={false}
      clickEffect="none"
      lightMode={light}
    />
  );
});
