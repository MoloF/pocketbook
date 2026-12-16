import { spawn } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, test } from 'vitest';

// AC-100013: an event loop kept busy for 6 s gives a line of level error, a
// file with the stack of the busy code and web_watchdog_stalls_total 1. The
// loop is kept busy in a process of its own, with the watchdog of the site
// at its defaults: 5 s without a tick is a stall.
test('a loop busy for 6 s gives an error line, a file naming the busy code and one stall', async () => {
  const script = `
    import { startWatchdog } from ${JSON.stringify(new URL('./watchdog.ts', import.meta.url).href)};
    const watchdog = startWatchdog(5000, 60000);
    function renderThatNeverYields(ms) { const end = Date.now() + ms; let n = 0; while (Date.now() < end) n++; return n; }
    setTimeout(() => {
      renderThatNeverYields(6000);
      setTimeout(() => { console.log(JSON.stringify({ stalls: watchdog.stalls() })); watchdog.stop(); }, 1500);
    }, 500);
  `;
  const file = join(mkdtempSync(join(tmpdir(), 'site-watchdog-')), 'busy.mjs');
  writeFileSync(file, script);
  const child = spawn(process.execPath, [file], { stdio: ['ignore', 'pipe', 'inherit'] });
  let out = '';
  child.stdout.on('data', (chunk) => (out += chunk));
  await new Promise((resolve) => child.on('exit', resolve));

  const lines = out.trim().split('\n').map((line) => JSON.parse(line));
  const stall = lines.find((line) => line.level === 'error');
  expect(stall).toMatchObject({ msg: 'the event loop has stalled', loop: 'event-loop' });
  expect(stall.stalled_ms).toBeGreaterThanOrEqual(5000);
  expect(readFileSync(stall.stack_file, 'utf8')).toContain('renderThatNeverYields');
  expect(lines.at(-1)).toEqual({ stalls: 1 });
}, 20_000);
