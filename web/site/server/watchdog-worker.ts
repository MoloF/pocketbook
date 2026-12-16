// The thread of the watchdog (watchdog.ts). When the loop of the main thread
// has not ticked for stallMs it writes a line of level error and counts the
// stall at once, from this thread: the main one is busy and would write
// neither. Then, at most once per reportEveryMs, it asks V8 for the stack
// of the main thread through the inspector (DEC-100176): Debugger.pause
// stops the busy JavaScript at its next check of the stack, the frames are
// written to watchdog-web-<time>.txt in the temporary directory, and the
// code goes on. A stall in the same period names the file of the last one.
// A loop caught in one long native call gives its line and its count at
// once and its file when the call returns: V8 pauses JavaScript only.
//
// Lines are written with writeSync to the descriptor of stdout: the stdout
// of a worker goes through the main thread, which is the one that hangs.

import { writeFileSync, writeSync } from 'node:fs';
import type { Debugger } from 'node:inspector';
import { Session } from 'node:inspector/promises';
import { join } from 'node:path';
import { workerData } from 'node:worker_threads';

type Data = { shared: SharedArrayBuffer; stallMs: number; reportEveryMs: number; dir: string };
const { shared, stallMs, reportEveryMs, dir } = workerData as Data;
const counters = new Int32Array(shared);

function line(level: 'info' | 'error', msg: string, fields: Record<string, string | number> = {}): void {
  writeSync(1, `${JSON.stringify({ time: new Date().toISOString(), level, msg, loop: 'event-loop', ...fields })}\n`);
}

let lastTick = Atomics.load(counters, 0);
let tickedAt = Date.now();
let stalled = false;
let lastReport = { at: 0, file: '' };

setInterval(() => {
  const now = Date.now();
  const tick = Atomics.load(counters, 0);
  if (tick !== lastTick) {
    if (stalled) {
      line('info', 'the event loop runs again', { stalled_ms: now - tickedAt });
    }
    lastTick = tick;
    tickedAt = now;
    stalled = false;
    return;
  }
  if (stalled || now - tickedAt < stallMs) {
    return;
  }
  stalled = true;
  Atomics.add(counters, 1, 1);
  if (now - lastReport.at < reportEveryMs) {
    line('error', 'the event loop has stalled', { stalled_ms: now - tickedAt, stack_file: lastReport.file });
    return;
  }
  const file = join(dir, `watchdog-web-${new Date(now).toISOString().replace(/[:.]/g, '-')}.txt`);
  lastReport = { at: now, file };
  line('error', 'the event loop has stalled', { stalled_ms: now - tickedAt, stack_file: file });
  void writeStack(file);
}, 500);

async function writeStack(file: string): Promise<void> {
  const session = new Session();
  session.connectToMainThread();
  try {
    // The frames name their scripts by id; enabling the debugger reports
    // every script with its address.
    const scripts = new Map<string, string>();
    session.on('Debugger.scriptParsed', (event) => scripts.set(event.params.scriptId, event.params.url));
    const paused = new Promise<Debugger.CallFrame[]>((resolve) => session.once('Debugger.paused', (event) => resolve(event.params.callFrames)));
    await session.post('Debugger.enable');
    await session.post('Debugger.pause');
    // A pause always comes: at once in busy JavaScript, after the return of
    // a long native call otherwise. Until it comes the thread waits, and
    // the code it paused must be resumed whenever that is.
    const frames = await paused;
    const text = frames
      .map((f) => `    at ${f.functionName || '(anonymous)'} (${scripts.get(f.location.scriptId) ?? '?'}:${f.location.lineNumber + 1}:${(f.location.columnNumber ?? 0) + 1})`)
      .join('\n');
    writeFileSync(file, `The stack of the main thread of the server of the site, stalled ${new Date().toISOString()}:\n${text}\n`);
  } catch (error) {
    line('error', 'the stack of the stalled event loop was not written', { error: String(error) });
  } finally {
    // Whatever happened above — a file that could not be written, say —,
    // the paused thread goes on: a pause left in place would hang the site
    // for good. Resuming a thread that is not paused does nothing; the
    // disconnect ends the debugger of the session.
    await session.post('Debugger.resume').catch(() => {});
    await session.post('Debugger.disable').catch(() => {});
    session.disconnect();
  }
}
