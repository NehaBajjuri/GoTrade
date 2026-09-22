import type { BookSnapshot, Trade } from '../types';
import { px, size } from '../format';

const W = 600;
const H = 160;

export function PriceChart({ symbol, trades, book, lot }: { symbol: string; trades: Trade[]; book?: BookSnapshot; lot: number }) {
  const pts = [...trades].reverse();
  const prices = pts.map((t) => t.price);
  const lo = Math.min(...prices);
  const hi = Math.max(...prices);
  const range = hi - lo || 1;
  const path = pts
    .map((t, i) => {
      const x = pts.length === 1 ? W : (i / (pts.length - 1)) * W;
      const y = H - 8 - ((t.price - lo) / range) * (H - 16);
      return `${i ? 'L' : 'M'}${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(' ');
  const change = book?.open ? ((book.last_price - book.open) / book.open) * 100 : 0;

  return (
    <section className="panel chart">
      <div className="quote">
        <span className="sym">{symbol}</span>
        <span className="big">{px(book?.last_price)}</span>
        <span className={change >= 0 ? 'up' : 'down'}>{change >= 0 ? '+' : ''}{change.toFixed(2)}%</span>
        <span className="stat">Bid <b>{px(book?.best_bid)}</b></span>
        <span className="stat">Ask <b>{px(book?.best_ask)}</b></span>
        <span className="stat">High <b>{px(book?.high)}</b></span>
        <span className="stat">Low <b>{px(book?.low)}</b></span>
        <span className="stat">Volume <b>{size(book?.volume ?? 0, lot)}</b></span>
      </div>
      {pts.length > 1 ? (
        <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" role="img" aria-label={`${symbol} recent trade prices`}>
          <path d={path} fill="none" stroke="var(--accent)" strokeWidth="1.5" vectorEffect="non-scaling-stroke" />
        </svg>
      ) : (
        <p className="empty chart-empty">Waiting for trades…</p>
      )}
    </section>
  );
}
