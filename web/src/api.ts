import { DEMO, demoBridge } from './demo';
import type { Account, Instrument, Limits, Order, OrderType, Side, Trade } from './types';

export class ApiError extends Error {
  constructor(message: string, public code?: string, public order?: Order) {
    super(message);
  }
}

async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
  if (DEMO) {
    // In-page engine: same REST handlers, called without a network hop.
    const r = demoBridge().request(method, path, body ? JSON.stringify(body) : undefined);
    const json = r.body ? JSON.parse(r.body) : {};
    if (r.status >= 400) throw new ApiError(json.error ?? `HTTP ${r.status}`, json.code, json.order);
    return json as T;
  }
  const res = await fetch(path, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  const json = await res.json().catch(() => ({}));
  if (!res.ok) throw new ApiError(json.error ?? res.statusText, json.code, json.order);
  return json as T;
}

export interface NewOrder {
  account_id: string;
  symbol: string;
  side: Side;
  type: OrderType;
  price?: number;
  quantity: number;
  client_order_id?: string;
}

export const api = {
  symbols: () => request<string[]>('GET', '/api/v1/symbols'),
  instruments: () => request<Instrument[]>('GET', '/api/v1/instruments'),
  placeOrder: (o: NewOrder) => request<Order>('POST', '/api/v1/orders', o),
  cancelOrder: (id: string) => request<Order>('DELETE', `/api/v1/orders/${encodeURIComponent(id)}`),
  orders: (accountId: string) =>
    request<Order[]>('GET', `/api/v1/orders?account_id=${encodeURIComponent(accountId)}&limit=100`),
  trades: (symbol: string) => request<Trade[]>('GET', `/api/v1/trades/${symbol}?limit=100`),
  account: (id: string) => request<Account>('GET', `/api/v1/accounts/${encodeURIComponent(id)}`),
  setLimits: (id: string, l: Partial<Limits>) =>
    request<Account>('PUT', `/api/v1/accounts/${encodeURIComponent(id)}/limits`, l),
};
