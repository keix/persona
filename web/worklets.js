// mic: float32 -> PCM16, 20ms frames, with RMS for the local (measurement-only) VAD.
class MicProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.size = sampleRate / 50;
    this.reset();
  }
  reset() {
    this.buf = new Int16Array(this.size);
    this.n = 0;
    this.sum = 0;
  }
  process(inputs) {
    const ch = inputs[0][0];
    if (!ch) return true;
    for (let i = 0; i < ch.length; i++) {
      const s = Math.max(-1, Math.min(1, ch[i]));
      this.buf[this.n++] = s < 0 ? s * 0x8000 : s * 0x7fff;
      this.sum += s * s;
      if (this.n === this.size) {
        const rms = Math.sqrt(this.sum / this.n);
        this.port.postMessage({ pcm: this.buf.buffer, rms }, [this.buf.buffer]);
        this.reset();
      }
    }
    return true;
  }
}

// player: flushable queue of PCM16 chunks, tracking samples played per item for truncate.
class PlayerProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.q = [];
    this.off = 0;
    this.item = null;
    this.played = 0;
    this.playing = false;
    this.port.onmessage = (e) => {
      const m = e.data;
      if (m.type === 'chunk') {
        this.q.push(m);
      } else if (m.type === 'clear') {
        this.port.postMessage({ type: 'cleared', item: this.item, played: this.played });
        this.q = [];
        this.off = 0;
        this.item = null;
        this.played = 0;
      }
    };
  }
  process(_, outputs) {
    const out = outputs[0][0];
    let i = 0;
    while (i < out.length && this.q.length) {
      const c = this.q[0];
      if (c.item !== this.item) {
        this.item = c.item;
        this.played = 0;
        this.port.postMessage({ type: 'start', item: c.item });
      }
      const n = Math.min(out.length - i, c.pcm.length - this.off);
      for (let k = 0; k < n; k++) out[i + k] = c.pcm[this.off + k] / 0x8000;
      i += n;
      this.off += n;
      this.played += n;
      if (this.off >= c.pcm.length) {
        this.q.shift();
        this.off = 0;
      }
    }
    out.fill(0, i);
    const playing = i > 0;
    if (playing !== this.playing) {
      this.playing = playing;
      this.port.postMessage({ type: playing ? 'playing' : 'idle' });
    }
    return true;
  }
}

registerProcessor('mic', MicProcessor);
registerProcessor('player', PlayerProcessor);
