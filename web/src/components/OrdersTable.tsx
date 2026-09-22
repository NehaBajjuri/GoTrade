import { api } from '../api';
import type { Order } from '../types';
import { px, size, time } from '../format';

export function OrdersTable({ orders, lots, onChange }: { orders: Order[]; lots: Record<string, number>; onChange: () => void }) {
  const cancel = async (id: string) => {
    try {
      await api.cancelOrder(id);
    } finally {
      onChange();
    }
  };
  return (
    <section className="panel wide">
      <h2>My orders</h2>
      <div className="scroll">
        <table>
          <thead>
            <tr>
              <th>Time</th><th>Symbol</th><th>Side</th><th>Type</th>
              <th className="num">Price</th><th className="num">Filled / Qty</th><th className="num">Avg</th>
              <th>Status</th><th />
            </tr>
          </thead>
          <tbody>
            {orders.map((o) => {
              const open = o.status === 'NEW' || o.status === 'PARTIALLY_FILLED';
              return (
                <tr key={o.id}>
                  <td className="dim">{time(o.created_at)}</td>
                  <td>{o.symbol}</td>
                  <td className={o.side === 'BUY' ? 'up' : 'down'}>{o.side}</td>
                  <td>{o.type}</td>
                  <td className="num">{o.type === 'MARKET' ? 'MKT' : px(o.price)}</td>
                  <td className="num">{size(o.filled_quantity, lots[o.symbol])} / {size(o.quantity, lots[o.symbol])}</td>
                  <td className="num">{px(o.avg_fill_price)}</td>
                  <td>
                    <span className={`status ${o.status.toLowerCase()}`} title={o.reject_reason}>{o.status.replace('_', ' ')}</span>
                  </td>
                  <td>{open && <button className="link" onClick={() => cancel(o.id)}>Cancel</button>}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {!orders.length && <p className="empty">No orders for this account yet.</p>}
      </div>
    </section>
  );
}
