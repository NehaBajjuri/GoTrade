import { useEffect, useState } from 'react';
import { api, ApiError } from '../api';
import type { OrderType, Side } from '../types';
import { lotDecimals, size } from '../format';

interface Props {
  symbol: string;
  accountId: string;
  pickedPrice?: number;
  lot: number;
  onPlaced: () => void;
}

export function OrderEntry({ symbol, accountId, pickedPrice, lot, onPlaced }: Props) {
  const [side, setSide] = useState<Side>('BUY');
  const [type, setType] = useState<OrderType>('LIMIT');
  const [price, setPrice] = useState('');
  const defaultQty = lot === 1 ? '100' : String(Math.max(lot, 0.01));
  const [quantity, setQuantity] = useState(defaultQty);
  useEffect(() => setQuantity(defaultQty), [defaultQty]);
  const [busy, setBusy] = useState(false);
  const [msg, setMsg] = useState<{ ok: boolean; text: string } | null>(null);

  useEffect(() => {
    if (pickedPrice) setPrice(pickedPrice.toFixed(2));
  }, [pickedPrice]);

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setMsg(null);
    try {
      const o = await api.placeOrder({
        account_id: accountId,
        symbol,
        side,
        type,
        quantity: Math.round(Number(quantity) / lot),
        price: type === 'LIMIT' ? Number(price) : undefined,
        client_order_id: crypto.randomUUID(),
      });
      const filled = o.filled_quantity ? ` · filled ${size(o.filled_quantity, lot)} @ ${o.avg_fill_price.toFixed(2)}` : '';
      setMsg({ ok: true, text: `${o.status.replace('_', ' ')}${filled}` });
      onPlaced();
    } catch (err) {
      const e = err as ApiError;
      setMsg({ ok: false, text: e.code ? `${e.code}: ${e.message}` : e.message });
      onPlaced();
    } finally {
      setBusy(false);
    }
  };

  return (
    <section className="panel">
      <h2>New order · {symbol}</h2>
      <form onSubmit={submit} className="entry">
        <div className="seg">
          {(['BUY', 'SELL'] as Side[]).map((s) => (
            <button type="button" key={s} className={side === s ? `on ${s.toLowerCase()}` : ''} onClick={() => setSide(s)}>
              {s === 'BUY' ? 'Buy' : 'Sell'}
            </button>
          ))}
        </div>
        <div className="seg">
          {(['LIMIT', 'MARKET'] as OrderType[]).map((t) => (
            <button type="button" key={t} className={type === t ? 'on' : ''} onClick={() => setType(t)}>
              {t === 'LIMIT' ? 'Limit' : 'Market'}
            </button>
          ))}
        </div>
        <label>
          Price
          <input type="number" step="0.01" min="0.01" value={type === 'MARKET' ? '' : price}
            placeholder={type === 'MARKET' ? 'Market' : '0.00'} disabled={type === 'MARKET'}
            required={type === 'LIMIT'} onChange={(e) => setPrice(e.target.value)} />
        </label>
        <label>
          Quantity
          <input type="number" min={lot} step={lot} value={quantity} required
            title={lot === 1 ? 'Whole units' : `Multiples of ${lot.toFixed(lotDecimals(lot))}`}
            onChange={(e) => setQuantity(e.target.value)} />
        </label>
        <button type="submit" className={`submit ${side.toLowerCase()}`} disabled={busy || !accountId}>
          {busy ? 'Sending…' : `${side === 'BUY' ? 'Buy' : 'Sell'} ${symbol}`}
        </button>
        {msg && <p className={msg.ok ? 'msg ok' : 'msg err'}>{msg.text}</p>}
      </form>
    </section>
  );
}
