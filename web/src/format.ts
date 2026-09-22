export const px = (n: number | undefined) => (n ? n.toFixed(2) : '—');
export const qty = (n: number) => n.toLocaleString();

/** Decimal places implied by a lot size: 0.00001 -> 5, 1 -> 0. */
export const lotDecimals = (lot: number) => (lot >= 1 ? 0 : Math.round(-Math.log10(lot)));

/** Formats a quantity in GoTrade units as an asset amount (e.g. 25000 units of 0.00001 -> 0.25). */
export const size = (units: number, lot = 1) =>
  lot === 1
    ? units.toLocaleString()
    : (units * lot).toLocaleString(undefined, { maximumFractionDigits: lotDecimals(lot) });
export const money = (n: number) =>
  n.toLocaleString(undefined, { style: 'currency', currency: 'USD', maximumFractionDigits: 2 });
export const time = (iso: string) =>
  new Date(iso).toLocaleTimeString(undefined, { hour12: false });
