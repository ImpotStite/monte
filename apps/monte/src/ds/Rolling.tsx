// Figures and short labels that roll to each new value instead of jumping:
// digits by decimal place, like an odometer, and labels letter by letter.
// Plain text at rest, so selection and screen readers see the real value.

import { forwardRef, type ComponentProps } from "react";
import { DetentNumber } from "@hayderkg/detent/number";
import { DetentText } from "@hayderkg/detent/text";
import { cx } from "./cx.ts";
import "./Rolling.css";

/** A number written as the console writes it (en-US grouping, fixed decimals), rolling between values. */
export function RollingNumber({ value, decimals = 2, signed = false, className }: {
  value: number | null | undefined;
  decimals?: number;
  /** A plus on gains, as PnL is written. */
  signed?: boolean;
  className?: string;
}) {
  if (value == null || !Number.isFinite(value)) return <span className={className}>—</span>;
  return (
    <DetentNumber
      className={cx("rolling", className)}
      value={value}
      locales="en-US"
      format={{ minimumFractionDigits: decimals, maximumFractionDigits: decimals, signDisplay: signed ? "exceptZero" : "auto" }}
    />
  );
}

/** A short label (a status, a mode, a section name) that rolls only the letters that change. */
export const RollingText = forwardRef<HTMLElement, ComponentProps<typeof DetentText>>(function RollingText({ className, ...rest }, ref) {
  return <DetentText ref={ref} className={cx("rolling", className)} {...rest} />;
});
