import { useEffect, useRef, useState } from 'react';
import { DEMO, demoBridge } from './demo';
import type { BookSnapshot, Order, StreamEvent, Trade } from './types';

const MAX_TRADES = 100;

export type ConnState = 'connecting' | 'live' | 'down';

/**
 * Subscribes to the GoTrade WebSocket stream and keeps the latest book per
 * symbol, a recent trade tape per symbol, and live updates for one account's
 * orders. Reconnects with backoff.
 */
export function useMarketStream(accountId: string) {
  const [books, setBooks] = useState<Record<string, BookSnapshot>>({});
  const [trades, setTrades] = useState<Record<string, Trade[]>>({});
  const [orderUpdates, setOrderUpdates] = useState<Record<string, Order>>({});
  const [conn, setConn] = useState<ConnState>('connecting');
  const accountRef = useRef(accountId);
  accountRef.current = accountId;

  useEffect(() => {
    let ws: WebSocket | null = null;
    let retry = 0;
    let timer: ReturnType<typeof setTimeout>;
    let closed = false;

    // Batch high-frequency updates into one render per animation frame.
    let pendingBooks: Record<string, BookSnapshot> = {};
    let pendingTrades: Trade[] = [];
    let pendingOrders: Record<string, Order> = {};
    let frame = 0;
    const flush = () => {
      frame = 0;
      const b = pendingBooks, t = pendingTrades, o = pendingOrders;
      pendingBooks = {}; pendingTrades = []; pendingOrders = {};
      if (Object.keys(b).length) setBooks((prev) => ({ ...prev, ...b }));
      if (t.length)
        setTrades((prev) => {
          const next = { ...prev };
          for (const tr of t) next[tr.symbol] = [tr, ...(next[tr.symbol] ?? [])].slice(0, MAX_TRADES);
          return next;
        });
      if (Object.keys(o).length) setOrderUpdates((prev) => ({ ...prev, ...o }));
    };
    const schedule = () => { if (!frame) frame = requestAnimationFrame(flush); };

    const handle = (ev: StreamEvent) => {
      if (ev.type === 'book') pendingBooks[ev.symbol] = ev.data;
      else if (ev.type === 'trade') pendingTrades.push(ev.data);
      else if (ev.type === 'order' && ev.data.account_id === accountRef.current) pendingOrders[ev.data.id] = ev.data;
    };

    if (DEMO) {
      // No socket: pull the engine's queued events a few times a second.
      setConn('live');
      const poll = setInterval(() => {
        const evs = JSON.parse(demoBridge().drain()) as StreamEvent[];
        if (!evs.length) return;
        evs.forEach(handle);
        schedule();
      }, 100);
      return () => { clearInterval(poll); cancelAnimationFrame(frame); };
    }

    const connect = () => {
      const proto = location.protocol === 'https:' ? 'wss' : 'ws';
      ws = new WebSocket(`${proto}://${location.host}/ws`);
      setConn('connecting');
      ws.onopen = () => { retry = 0; setConn('live'); };
      ws.onmessage = (msg) => {
        handle(JSON.parse(msg.data) as StreamEvent);
        schedule();
      };
      ws.onclose = () => {
        setConn('down');
        if (closed) return;
        timer = setTimeout(connect, Math.min(10_000, 500 * 2 ** retry++));
      };
    };
    connect();
    return () => {
      closed = true;
      clearTimeout(timer);
      cancelAnimationFrame(frame);
      ws?.close();
    };
  }, []);

  return { books, trades, setTrades, orderUpdates, conn };
}
