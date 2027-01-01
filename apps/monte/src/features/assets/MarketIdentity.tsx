// Logos for the assets and venues we trade, and the one way a market is
// named on screen: base logo with its venue in the corner, pair, venue, kind.
// Logos come from @web3icons, each a plain glyph on its brand's colour;
// anything without one gets a monogram.

import type { ComponentType } from "react";
import {
  ExchangeBinance, ExchangeBitget, ExchangeBybit, ExchangeCoinbase, ExchangeHyperliquid, ExchangeKraken, ExchangeOkx,
  ExchangeUniswap, ExchangeUpbit,
  TokenBNB, TokenBTC, TokenETH, TokenHYPE, TokenLIT, TokenMON, TokenNEAR, TokenSOL, TokenUSDC, TokenUSDT, TokenDAI,
  TokenWBTC, TokenXAUT, TokenXRP, TokenZEC,
} from "@web3icons/react";
import { Avatar, AvatarPair, Tag, cx } from "../../ds/index.ts";
import { parseMarket, venueName } from "../../lib/market.ts";
import "./assets.css";

type Logo = ComponentType<{ size?: number | string; variant?: "branded" | "mono" | "background" }>;

const TOKENS: Record<string, Logo> = {
  BTC: TokenBTC, WBTC: TokenWBTC, ETH: TokenETH, WETH: TokenETH, SOL: TokenSOL, MON: TokenMON, HYPE: TokenHYPE,
  BNB: TokenBNB, XRP: TokenXRP, NEAR: TokenNEAR, ZEC: TokenZEC, XAUT: TokenXAUT, LIT: TokenLIT,
  USDC: TokenUSDC, USDT: TokenUSDT, DAI: TokenDAI,
};

const VENUES: Record<string, Logo> = {
  COINBASE: ExchangeCoinbase, OKX: ExchangeOkx, HYPERLIQUID: ExchangeHyperliquid, BINANCE: ExchangeBinance,
  BYBIT: ExchangeBybit, BITGET: ExchangeBitget, KRAKEN: ExchangeKraken, UPBIT: ExchangeUpbit,
  UNIV3: ExchangeUniswap, UNIV4: ExchangeUniswap,
};

export function TokenLogo({ symbol, size = 20 }: { symbol: string; size?: number }) {
  const Logo = TOKENS[symbol.toUpperCase()];
  return <Avatar name={symbol} size={size} logo={Logo ? <Logo size={size} variant="background" /> : undefined} />;
}

export function VenueLogo({ venue, size = 16 }: { venue: string; size?: number }) {
  const Logo = VENUES[venue.toUpperCase()];
  return <Avatar name={venueName(venue)} size={size} logo={Logo ? <Logo size={size} variant="background" /> : undefined} />;
}

/** The base asset's logo with the venue's in its corner. */
export function MarketLogo({ instrument, size = 28 }: { instrument: string; size?: number }) {
  const market = parseMarket(instrument);
  const badge = Math.max(10, Math.round(size * 0.42));
  if (!market.venue) return <TokenLogo symbol={market.base} size={size} />;
  return <AvatarPair main={<TokenLogo symbol={market.base} size={size} />} badge={<VenueLogo venue={market.venue} size={badge} />} />;
}

/** "MON/USDC · Hyperliquid · Perp" with logos, in one of three sizes. */
export function MarketName({ instrument, size = "md", showKind = true, className }: {
  instrument: string;
  size?: "sm" | "md" | "lg";
  showKind?: boolean;
  className?: string;
}) {
  const market = parseMarket(instrument);
  const logo = size === "sm" ? 18 : size === "lg" ? 32 : 26;
  return (
    <span className={cx("market-name", `market-name--${size}`, className)} data-tip={instrument}>
      <MarketLogo instrument={instrument} size={logo} />
      <span className="market-name__text">
        <span className="market-name__pair">
          {market.pair}
          {showKind && market.perp ? <Tag caps tone="accent" className="market-name__kind">Perp</Tag> : null}
        </span>
        {size !== "sm" && market.venue ? <span className="market-name__venue">{venueName(market.venue)}</span> : null}
      </span>
    </span>
  );
}

/** Logos only, overlapping: the markets of a strategy at a glance. */
export function MarketStack({ instruments, max = 4 }: { instruments: string[]; max?: number }) {
  const shown = instruments.slice(0, max);
  return (
    <span className="market-stack" data-tip={instruments.join(", ")}>
      {shown.map(instrument => <MarketLogo key={instrument} instrument={instrument} size={18} />)}
      {instruments.length > max ? <span className="market-stack__more">+{instruments.length - max}</span> : null}
    </span>
  );
}
