export type Side = 'BUY' | 'SELL';
export type OrderType = 'LIMIT' | 'MARKET';
export type OrderStatus = 'NEW' | 'PARTIALLY_FILLED' | 'FILLED' | 'CANCELLED' | 'REJECTED';

export interface Order {
  id: string;
  client_order_id?: string;
  account_id: string;
  symbol: string;
  side: Side;
  type: OrderType;
  price: number;
  quantity: number;
  filled_quantity: number;
  avg_fill_price: number;
  status: OrderStatus;
  reject_reason?: string;
  seq: number;
  created_at: string;
  updated_at: string;
}

export interface Trade {
  id: string;
  symbol: string;
  price: number;
  quantity: number;
  buy_order_id: string;
  sell_order_id: string;
  buy_account_id: string;
  sell_account_id: string;
  taker_side: Side;
  timestamp: string;
}

export interface PriceLevel {
  price: number;
  quantity: number;
  orders: number;
}

export interface BookSnapshot {
  symbol: string;
  bids: PriceLevel[];
  asks: PriceLevel[];
  best_bid: number;
  best_ask: number;
  spread: number;
  last_price: number;
  open: number;
  high: number;
  low: number;
  volume: number;
  trade_count: number;
  timestamp: string;
}

export interface Instrument {
  symbol: string;
  lot_size: number;
}

export interface Limits {
  max_order_qty: number;
  max_order_notional: number;
  max_position: number;
  max_open_orders: number;
  max_daily_notional: number;
  price_band_pct: number;
  trading_enabled: boolean;
}

export interface Position {
  symbol: string;
  net: number;
  open_buy: number;
  open_sell: number;
  avg_cost: number;
  realized_pnl: number;
}

export interface Account {
  account_id: string;
  limits: Limits;
  open_orders: number;
  daily_notional: number;
  positions: Position[];
}

export type StreamEvent =
  | { type: 'book'; symbol: string; data: BookSnapshot }
  | { type: 'trade'; symbol: string; data: Trade }
  | { type: 'order'; symbol: string; data: Order };
