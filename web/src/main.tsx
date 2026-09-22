import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import App from './App';
import { DEMO, bootDemo } from './demo';
import './styles.css';

const root = document.getElementById('root')!;

async function start() {
  if (DEMO) {
    root.innerHTML = '<div class="boot">Starting the Go matching engine in your browser…</div>';
    try {
      await bootDemo();
    } catch (err) {
      root.innerHTML = `<div class="boot">Could not start the engine: ${String(err)}</div>`;
      return;
    }
    root.innerHTML = '';
  }
  createRoot(root).render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}

void start();
