import type { Trade } from '../types';
import { px, size, time } from '../format';

export function TradeTape({ trades, lot }: { trades: Trade[]; lot: number }) {
  return (
    <section className="panel">
      <h2>Trades</h2>
      <div className="scroll">
        <table>
          <thead>
            <tr><th className="num">Price</th><th className="num">Size</th><th className="num">Time</th></tr>
          </thead>
          <tbody>
            {trades.map((t) => (
              <tr key={t.id} className={t.taker_side === 'BUY' ? 'up' : 'down'}>
                <td className="num price">{px(t.price)}</td>
                <td className="num">{size(t.quantity, lot)}</td>
                <td className="num dim">{time(t.timestamp)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {!trades.length && <p className="empty">No trades yet.</p>}
      </div>
    </section>
  );
}
