// The chain a market trades on: where to look up its transactions and
// addresses, and what its gas is paid in.

export interface Chain {
  gas: string;
  /** Explorer pages, to be followed by a hash or an address. */
  tx?: string;
  address?: string;
}

const CHAINS: Record<string, Chain> = {
  1: { gas: "ETH", tx: "https://etherscan.io/tx/", address: "https://etherscan.io/address/" },
  137: { gas: "POL", tx: "https://polygonscan.com/tx/", address: "https://polygonscan.com/address/" },
  143: { gas: "MON", tx: "https://monadvision.com/tx/", address: "https://monadscan.com/address/" },
  999: { gas: "HYPE", tx: "https://hyperevmscan.io/tx/", address: "https://hyperevmscan.io/address/" },
  8453: { gas: "ETH", tx: "https://basescan.org/tx/", address: "https://basescan.org/address/" },
  42161: { gas: "ETH", tx: "https://arbiscan.io/tx/", address: "https://arbiscan.io/address/" },
  99901: { gas: "HYPE" },
};

/** Venues on one chain, whose markets do not name it. */
const VENUES: Record<string, number> = { KURU: 143, KURU1: 143, KURU2: 143, CRYSTAL: 143, HELLOTRADE: 143, TRAVIX: 143, POLYMARKET: 137 };

/** "UNIV3.8453.ETHUSDC_500" → Base. Null for an exchange, or a chain not known here: a wrong link is worse than none. */
export function chainOf(instrument: string | null | undefined): Chain | null {
  const [venue, id] = String(instrument ?? "").split(".");
  return CHAINS[VENUES[venue] ?? id] ?? null;
}

const link = (base: string | undefined, value: string | null | undefined, digits: number) =>
  (base && value && new RegExp(`^0x[0-9a-fA-F]{${digits}}$`).test(value) ? base + value : null);

export const txLink = (instrument: string | null | undefined, hash: string | null | undefined) => link(chainOf(instrument)?.tx, hash, 64);
/** Null too for an account that is not an address, as exchanges report theirs. */
export const addressLink = (instrument: string | null | undefined, address: string | null | undefined) => link(chainOf(instrument)?.address, address, 40);
