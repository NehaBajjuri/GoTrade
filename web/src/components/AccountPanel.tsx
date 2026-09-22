import type { Account, BookSnapshot } from '../types';
import { money, px, qty, size } from '../format';

export function AccountPanel({ account, books, lots }: { account?: Account; books: Record<string, BookSnapshot>; lots: Record<string, number> }) {
  if (!account) return <section className="panel"><h2>Account</h2><p className="empty">Loading…</p></section>;
  const l = account.limits;
  return (
    <section className="panel">
      <h2>Positions & risk · {account.account_id}</h2>
      <table>
        <thead>
          <tr><th>Symbol</th><th className="num">Net</th><th className="num">Avg cost</th><th className="num">Unrealized</th><th className="num">Realized</th></tr>
        </thead>
        <tbody>
          {account.positions.map((p) => {
            const mark = books[p.symbol]?.last_price ?? 0;
            const upnl = mark && p.net ? (mark - p.avg_cost) * p.net * (lots[p.symbol] ?? 1) : 0;
            return (
              <tr key={p.symbol}>
                <td>{p.symbol}</td>
                <td className={`num ${p.net > 0 ? 'up' : p.net < 0 ? 'down' : ''}`}>{size(p.net, lots[p.symbol])}</td>
                <td className="num">{px(p.avg_cost)}</td>
                <td className={`num ${upnl >= 0 ? 'up' : 'down'}`}>{money(upnl)}</td>
                <td className={`num ${p.realized_pnl >= 0 ? 'up' : 'down'}`}>{money(p.realized_pnl)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {!account.positions.length && <p className="empty">Flat.</p>}
      <dl className="limits">
        <div><dt>Trading</dt><dd className={l.trading_enabled ? 'up' : 'down'}>{l.trading_enabled ? 'Enabled' : 'Disabled'}</dd></div>
        <div><dt>Open orders</dt><dd>{account.open_orders} / {l.max_open_orders || '∞'}</dd></div>
        <div><dt>Max order qty</dt><dd>{l.max_order_qty ? qty(l.max_order_qty) : '∞'}</dd></div>
        <div><dt>Max notional</dt><dd>{l.max_order_notional ? money(l.max_order_notional) : '∞'}</dd></div>
        <div><dt>Max position</dt><dd>{l.max_position ? qty(l.max_position) : '∞'}</dd></div>
        <div><dt>Price band</dt><dd>{l.price_band_pct ? `±${l.price_band_pct}%` : 'Off'}</dd></div>
        <div><dt>Daily notional</dt><dd>{money(account.daily_notional)}{l.max_daily_notional ? ` / ${money(l.max_daily_notional)}` : ''}</dd></div>
      </dl>
    </section>
  );
}
