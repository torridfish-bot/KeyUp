import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Line } from '@/lib/api/types';
import { LineArt, type Style } from './text';

/** 記下每一個畫圖動作的畫布，用來比較分段畫和一次畫完。 */
type Fake = { width: number; height: number; log: unknown[]; getContext: () => unknown };
let made: Fake[] = [];
const canvas = (): Fake => {
  const log: unknown[] = [], state: Record<string, unknown> = {};
  const g = new Proxy({}, {
    get: (_, k: string) => (k === 'measureText' ? (t: string) => ({ width: t.length * 40 }) : k in state ? state[k] : (...a: unknown[]) => { log.push([k, ...a.map((x) => (typeof x === 'object' ? 'canvas' : x)), state.font, state.lineWidth, state.fillStyle, state.shadowBlur]); }),
    set: (_, k: string, v) => { state[k] = v; return true; },
  });
  const c = { width: 0, height: 0, log, getContext: () => g }; made.push(c); return c;
};
beforeEach(() => { made = []; vi.stubGlobal('document', { createElement: canvas }); });
afterEach(() => vi.unstubAllGlobals());

const line = { id: 'l', start_ms: 0, end_ms: 4000, part: 'a', background: false, tokens: [...'今天我想要唱一首很長的歌給你聽'].map((text, i) => ({ text, start_ms: i * 200, end_ms: i * 200 + 200, ruby: null, roman: null, confidence: 1 })), translations: { en: 'a long song for you' }, origin: 'manual', confidence: 1 } as unknown as Line;
const style: Style = { size: 60, max: 1600, stack: 'x', lang: 'zh', ruby: [], chinese: 'off' as Style['chinese'], roman: false, translation: 'en', idle: 0.6, outline: 2, color: '#fff', minRows: 2, align: 'left' };
const logs = (paint: (a: LineArt) => void) => { const a = new LineArt(line, style); made = []; paint(a); expect(a.painted).toBe(true); return made.map((c) => c.log); };

describe('painting a line in small steps', () => {
  it('gives the same picture as painting it at once', () => {
    let steps = 1; const slow = logs((a) => { while (!a.step()) { steps++; expect(a.painted).toBe(false); } }), once = logs((a) => a.paint());
    expect(slow).toEqual(once); expect(steps).toBeGreaterThan(15); expect(once.flat().filter((x) => (x as unknown[])[0] === 'fillText').length).toBeGreaterThan(40);
  });
  it('draws only a few characters per step', () => {
    const a = new LineArt(line, style), count = () => made.reduce((n, c) => n + c.log.filter((x) => /Text$/.test(String((x as unknown[])[0]))).length, 0); made = []; let before = 0;
    for (let done = false; !done;) { done = a.step(); expect(count() - before).toBeLessThanOrEqual(8); before = count(); }
  });
  it('finishes a line that is needed early', () => { const once = logs((a) => a.paint()); expect(logs((a) => { a.step(); a.step(); a.paint(); })).toEqual(once); });
  it('gives the memory back halfway and starts again', () => {
    const a = new LineArt(line, style); made = []; for (let i = 0; i < 5; i++) a.step(); expect(a.begun).toBe(true); a.free();
    expect(a.begun).toBe(false); expect(made.every((c) => c.width === 0 && c.height === 0)).toBe(true); a.paint(); expect(a.painted).toBe(true);
  });
});
