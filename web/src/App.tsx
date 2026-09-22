import { useCallback, useEffect, useMemo, useState } from 'react';
import { api } from './api';
import type { Account, Order } from './types';
import { useMarketStream } from './useMarketStream';
import { DEMO, demoBridge } from './demo';
import { OrderBook } from './components/OrderBook';
import { TradeTape } from './components/TradeTape';
import { PriceChart } from './components/PriceChart';
import { OrderEntry } from './components/OrderEntry';
import { OrdersTable } from './components/OrdersTable';
import { AccountPanel } from './components/AccountPanel';

export default function App() {
  const [symbols, setSymbols] = useState<string[]>([]);
  const [lots, setLots] = useState<Record<string, number>>({});
  const [symbol, setSymbol] = useState(() => localStorage.getItem('gotrade.symbol') ?? 'AAPL');
  const [accountId, setAccountId] = useState(() => localStorage.getItem('gotrade.account') ?? 'trader-1');
  const [orders, setOrders] = useState<Order[]>([]);
  const [account, setAccount] = useState<Account>();
  const [picked, setPicked] = useState<number>();
  const { books, trades, setTrades, orderUpdates, conn } = useMarketStream(accountId);

  useEffect(() => {
    api.instruments().then((list) => {
      const s = list.map((i) => i.symbol);
      setSymbols(s);
      setLots(Object.fromEntries(list.map((i) => [i.symbol, i.lot_size])));
      if (s.length && !s.includes(symbol)) setSymbol(s[0]);
    });
  }, []); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => localStorage.setItem('gotrade.symbol', symbol), [symbol]);
  useEffect(() => localStorage.setItem('gotrade.account', accountId), [accountId]);

  // Backfill the tape for the selected symbol; the stream keeps it current.
  useEffect(() => {
    api.trades(symbol).then((t) =>
      setTrades((prev) => {
        const seen = new Set((prev[symbol] ?? []).map((x) => x.id));
        return { ...prev, [symbol]: [...(prev[symbol] ?? []), ...t.filter((x) => !seen.has(x.id))].slice(0, 100) };
      }),
    );
  }, [symbol, setTrades]);

  const refresh = useCallback(() => {
    if (!accountId) return;
    api.orders(accountId).then(setOrders).catch(() => {});
    api.account(accountId).then(setAccount).catch(() => {});
  }, [accountId]);

  useEffect(() => {
    refresh();
    const t = setInterval(refresh, 3000);
    return () => clearInterval(t);
  }, [refresh]);

  // A fill or cancel on one of our orders changes positions; refresh promptly.
  useEffect(() => {
    if (!Object.keys(orderUpdates).length) return;
    const t = setTimeout(() => api.account(accountId).then(setAccount).catch(() => {}), 100);
    return () => clearTimeout(t);
  }, [orderUpdates, accountId]);

  // Merge live order updates from the stream over the last REST snapshot.
  const merged = useMemo(() => {
    const byId = new Map(orders.map((o) => [o.id, o]));
    for (const o of Object.values(orderUpdates)) {
      const cur = byId.get(o.id);
      if (o.account_id === accountId && (!cur || o.updated_at >= cur.updated_at)) byId.set(o.id, o);
    }
    return [...byId.values()].sort((a, b) => b.seq - a.seq).slice(0, 100);
  }, [orders, orderUpdates, accountId]);

  const lot = lots[symbol] ?? 1;

  return (
    <div className="app">
      <header>
        <h1>GoTrade</h1>
        <nav className="symbols">
          {symbols.map((s) => {
            const b = books[s];
            return (
              <button key={s} className={s === symbol ? 'on' : ''} onClick={() => setSymbol(s)}>
                <span>{s}</span>
                <small>{b?.last_price ? b.last_price.toFixed(2) : '—'}</small>
              </button>
            );
          })}
        </nav>
        <label className="acct">
          Account
          <input value={accountId} onChange={(e) => setAccountId(e.target.value.trim())} spellCheck={false} />
        </label>
        {DEMO && <DemoControls />}
        <span className={`conn ${conn}`} title={DEMO ? 'The Go engine is running in this tab as WebAssembly' : undefined}>{conn === 'live' ? (DEMO ? 'In-browser engine' : 'Live') : conn === 'connecting' ? 'Connecting…' : 'Disconnected'}</span>
      </header>

      <main>
        <PriceChart symbol={symbol} trades={trades[symbol] ?? []} book={books[symbol]} lot={lot} />
        <div className="grid">
          <OrderBook book={books[symbol]} lot={lot} onPick={setPicked} />
          <TradeTape trades={trades[symbol] ?? []} lot={lot} />
          <div className="stack">
            <OrderEntry symbol={symbol} accountId={accountId} pickedPrice={picked} lot={lot} onPlaced={refresh} />
            <AccountPanel account={account} books={books} lots={lots} />
          </div>
        </div>
        <OrdersTable orders={merged} lots={lots} onChange={refresh} />
      </main>
    </div>
  );
}

/** Simulator speed for the static demo, where the engine runs in the page. */
function DemoControls() {
  const [rate, setRate] = useState(40);
  useEffect(() => demoBridge().setRate(rate), [rate]);
  return (
    <label className="acct">
      Flow
      <select value={rate} onChange={(e) => setRate(Number(e.target.value))}>
        <option value={0}>Paused</option>
        <option value={10}>10 orders/s</option>
        <option value={40}>40 orders/s</option>
        <option value={200}>200 orders/s</option>
      </select>
      <a href="https://github.com/NehaBajjuri/gotrade" target="_blank" rel="noreferrer">Source</a>
    </label>
  );
}
