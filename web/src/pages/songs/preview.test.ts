import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Song } from '@/lib/api';

/** 只記得有沒有在跑的聲音路徑。 */
let ctx: Ctx | null = null;
class Ctx {
  state = 'running'; currentTime = 0; destination = {}; constructor() { ctx = this; }
  private node() { const p = () => ({ value: 1, cancelScheduledValues() {}, setValueAtTime() {}, linearRampToValueAtTime() {}, exponentialRampToValueAtTime() {} }), n = { gain: p(), frequency: p(), type: '', connect: (to: unknown) => to, disconnect() {} }; return n; }
  createGain() { return this.node(); } createBiquadFilter() { return this.node(); } createMediaElementSource() { return this.node(); }
  async suspend() { this.state = 'suspended'; } async resume() { this.state = 'running'; }
}
class Sound extends EventTarget { preload = ''; src = ''; paused = true; currentTime = 0; async play() { this.paused = false; } pause() { this.paused = true; } load() {} removeAttribute() {} }
const song = (id: string) => ({ id, duration_ms: 200_000, preview_ms: 0, readiness: { playable: true }, stems: { instrumental: { path: 'instrumental.flac' } } }) as unknown as Song;

describe('the sound of the preview', () => {
  beforeEach(() => { vi.useFakeTimers(); vi.stubGlobal('AudioContext', Ctx); vi.stubGlobal('Audio', Sound); vi.stubGlobal('document', Object.assign(new EventTarget(), { hidden: false })); });
  afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals(); });
  it('rests when nothing plays and wakes up for the next song', async () => {
    const { previewer } = await import('./preview.svelte');
    previewer.play(song('a')); await vi.advanceTimersByTimeAsync(1000); expect(previewer.heard).toBe('a'); expect(ctx!.state).toBe('running');
    // 換歌時不會中斷
    previewer.play(song('b')); await vi.advanceTimersByTimeAsync(1000); expect(previewer.heard).toBe('b'); expect(ctx!.state).toBe('running');
    previewer.stop(); expect(ctx!.state).toBe('running'); await vi.advanceTimersByTimeAsync(1000); expect(ctx!.state).toBe('suspended');
    previewer.play(song('a')); await vi.advanceTimersByTimeAsync(1000); expect(previewer.heard).toBe('a'); expect(ctx!.state).toBe('running');
  });
});
