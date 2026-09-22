// Demo mode: the Go engine is compiled to WebAssembly and runs inside the
// page, so the app works on static hosting (GitHub Pages) with no backend.
// Build with VITE_DEMO=1; see .github/workflows/pages.yml.

export const DEMO = import.meta.env.VITE_DEMO === '1';

interface GoTradeBridge {
  request(method: string, path: string, body?: string): { status: number; body: string };
  drain(): string;
  setRate(ordersPerSecond: number): void;
}

declare global {
  interface Window {
    gotrade?: GoTradeBridge;
    gotradeReady?: () => void;
    Go?: new () => { importObject: WebAssembly.Imports; run(i: WebAssembly.Instance): Promise<void> };
  }
}

function loadScript(src: string) {
  return new Promise<void>((resolve, reject) => {
    const s = document.createElement('script');
    s.src = src;
    s.onload = () => resolve();
    s.onerror = () => reject(new Error(`failed to load ${src}`));
    document.head.appendChild(s);
  });
}

/** Loads and starts the engine; resolves once the books are seeded. */
export async function bootDemo(): Promise<void> {
  const base = import.meta.env.BASE_URL;
  await loadScript(`${base}wasm_exec.js`);
  const go = new window.Go!();
  const ready = new Promise<void>((resolve) => (window.gotradeReady = resolve));
  const res = fetch(`${base}gotrade.wasm`);
  const { instance } = WebAssembly.instantiateStreaming
    ? await WebAssembly.instantiateStreaming(res, go.importObject)
    : await WebAssembly.instantiate(await (await res).arrayBuffer(), go.importObject);
  void go.run(instance);
  await ready;
}

export function demoBridge(): GoTradeBridge {
  if (!window.gotrade) throw new Error('engine not loaded');
  return window.gotrade;
}
