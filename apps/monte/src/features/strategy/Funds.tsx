// A strategy's funds: each wallet's deposit value and balances, what it
// holds for gas and how long that lasts. Balances are read by the strategy
// every 30 s; one that failed or is older than 90 s shows as unavailable
// rather than as a number that may no longer be true.

import { DataTable, EmptyState, Tag } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { addressLink, chainOf } from "../../lib/chains.ts";
import { walletState, wallets, type WalletState } from "../../lib/health.ts";
import { dataNow } from "../../lib/store.ts";
import type { Strategy, Wallet } from "../../lib/types.ts";
import { MarketName } from "../assets/MarketIdentity.tsx";
import "./funds.css";

function stateNote(wallet: Wallet, ws: WalletState): string {
  const at = Number(wallet.updated_unix_ms);
  if (ws.reason === "ok") return `Read ${f.clock(at)} UTC`;
  if (ws.reason === "waiting") return "Waiting for the first read";
  const last = ws.ageMs != null ? `last read ${f.age(ws.ageMs)}` : "never read";
  return ws.reason === "error" ? `Read failed: ${wallet.error} (${last})` : `Not read for over 90 s (${last})`;
}

function Amount({ ws, children }: { ws: WalletState; children: string }) {
  return ws.available ? <>{children}</> : <span className="funds__na" data-tip={`Last value ${children}`}>unavailable</span>;
}

/** Every wallet in full: for the Orders section. */
export function FundsCard({ strategy }: { strategy: Strategy }) {
  const list = wallets(strategy);
  const t = dataNow();
  if (!list.length) return <EmptyState icon="wallet" title="No wallet reported">Strategies without a signing key cannot report one.</EmptyState>;
  return (
    <div className="funds">
      {list.map(wallet => {
        const ws = walletState(wallet, t);
        const deposit = wallet.deposit_value;
        const explorer = addressLink(wallet.instrument, wallet.address);
        const gas = chainOf(wallet.instrument)?.gas ?? "Native";
        return (
          <section key={`${wallet.address}|${wallet.instrument ?? ""}`} className="funds__wallet">
            <dl className="funds__facts">
              <div>
                <dt>Wallet</dt>
                <dd>
                  {explorer ? (
                    <a className="mono" href={explorer} target="_blank" rel="noopener noreferrer" data-tip={wallet.address}>
                      {f.shortHash(wallet.address)}
                    </a>
                  ) : <span className="mono" data-tip={wallet.address}>{f.shortHash(wallet.address)}</span>}
                  {wallet.instrument ? <MarketName instrument={wallet.instrument} size="sm" /> : null}
                </dd>
              </div>
              {deposit ? (
                <div>
                  <dt>Deposit value</dt>
                  <dd><Amount ws={ws}>{`${f.fixed(deposit.amount, 2)} ${deposit.currency}`}</Amount></dd>
                </div>
              ) : null}
              {wallet.native_balance != null ? (
                <div>
                  <dt>{gas} for gas</dt>
                  <dd><Amount ws={ws}>{`${f.gasAmount(wallet.native_balance)} ${gas}`}</Amount></dd>
                </div>
              ) : null}
              <div>
                <dt>Balances</dt>
                <dd>{ws.available ? <span className="muted">{stateNote(wallet, ws)}</span> : <Tag tone="warning">{stateNote(wallet, ws)}</Tag>}</dd>
              </div>
            </dl>
            <DataTable
              label="Wallet balances"
              dense
              rows={wallet.balances ?? []}
              rowKey={b => `${b.asset}|${b.kind}`}
              empty={<EmptyState title="No balances reported" />}
              columns={[
                { key: "asset", header: "Asset", render: b => b.asset },
                { key: "kind", header: "Kind", render: b => <span className="muted">{String(b.kind ?? "").replace(/_/g, " ")}</span> },
                { key: "amount", header: "Amount", align: "right", render: b => <Amount ws={ws}>{f.fixed(b.amount, 2)}</Amount> },
              ]}
            />
          </section>
        );
      })}
      <p className="funds__note muted">
        Account balances, not funds set aside for this strategy. Deposit value is base deposits at the PnL mark plus quote
        deposits; on perpetual venues it is collateral only.
      </p>
    </div>
  );
}
