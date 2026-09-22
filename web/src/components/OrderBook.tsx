import type { BookSnapshot, PriceLevel } from '../types';
import { px, size } from '../format';

interface Props {
  book?: BookSnapshot;
  lot: number;
  onPick: (price: number) => void;
}

function Row({ level, side, max, lot, onPick }: { level: PriceLevel; side: 'bid' | 'ask'; max: number; lot: number; onPick: (p: number) => void }) {
  const width = `${Math.max(2, (level.quantity / max) * 100)}%`;
  return (
    <tr className={`level ${side}`} onClick={() => onPick(level.price)} title="Click to use this price">
      <td className="num price">{px(level.price)}</td>
      <td className="num">{size(level.quantity, lot)}</td>
      <td className="num dim">{level.orders}</td>
      <td className="depth-cell"><div className="depth-bar" style={{ width }} /></td>
    </tr>
  );
}

export function OrderBook({ book, lot, onPick }: Props) {
  const asks = [...(book?.asks ?? [])].reverse();
  const bids = book?.bids ?? [];
  const max = Math.max(1, ...asks.map((l) => l.quantity), ...bids.map((l) => l.quantity));
  return (
    <section className="panel">
      <h2>Order book</h2>
      <table className="book">
        <thead>
          <tr><th className="num">Price</th><th className="num">Size</th><th className="num">Orders</th><th /></tr>
        </thead>
        <tbody>
          {asks.map((l) => <Row key={`a${l.price}`} level={l} side="ask" max={max} lot={lot} onPick={onPick} />)}
          <tr className="spread-row">
            <td colSpan={4}>
              {book && book.spread > 0 ? <>Spread {px(book.spread)}</> : 'No two-sided market'}
              {book?.last_price ? <span className="last"> · Last {px(book.last_price)}</span> : null}
            </td>
          </tr>
          {bids.map((l) => <Row key={`b${l.price}`} level={l} side="bid" max={max} lot={lot} onPick={onPick} />)}
        </tbody>
      </table>
      {!asks.length && !bids.length && <p className="empty">No resting orders. Place one, or run the simulator.</p>}
    </section>
  );
}
