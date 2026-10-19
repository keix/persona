const SR = 24000;
const $ = (id) => document.getElementById(id);

let audio, stream, mic, player, transport;
let stats, playing, lastVoice, bargeInAt, startedAt, disconnects;
let vadMode = 'server'; // relay reports its mode in hello; direct always uses server VAD

function log(msg) {
  const t = new Date().toLocaleTimeString();
  $('log').textContent = `${t} ${msg}\n` + $('log').textContent;
}

function resetStats() {
  stats = { e2e: [], interrupt: [] };
  playing = false;
  lastVoice = bargeInAt = null;
  startedAt = performance.now();
  disconnects = 0;
}

function summary(v) {
  if (!v.length) return { n: 0 };
  const s = [...v].sort((a, b) => a - b);
  const q = (p) => Math.round(s[Math.ceil(p * s.length) - 1]);
  return { n: s.length, p50: q(0.5), p95: q(0.95), max: q(1) };
}

function render() {
  const show = (id, v) => {
    const s = summary(v);
    $(id).textContent = s.n ? `${s.p50}ms` : '—';
    $(`${id}-sub`).textContent = s.n ? `p50 · p95 ${s.p95}ms · max ${s.max}ms · n ${s.n}` : 'p50 · no samples yet';
  };
  show('e2e', stats.e2e);
  show('interrupt', stats.interrupt);
  const sec = Math.floor((performance.now() - startedAt) / 1000);
  $('elapsed').textContent = `${Math.floor(sec / 60)}:${String(sec % 60).padStart(2, '0')}`;
}

function setStatus(text, state) {
  $('status').textContent = text;
  $('status').dataset.state = state;
}

// --- playback / interruption, shared by both transports ---

const play = (item, pcm) => player.port.postMessage({ type: 'chunk', item, pcm });
const flush = () => player.port.postMessage({ type: 'clear' });

function onPlayer(m) {
  const now = performance.now();
  if (m.type === 'start' && lastVoice) {
    stats.e2e.push(now - lastVoice);
    lastVoice = null;
  } else if (m.type === 'cleared') {
    if (bargeInAt) {
      stats.interrupt.push(now - bargeInAt);
      bargeInAt = null;
    }
    if (m.item) transport.truncate(m.item, Math.floor((m.played * 1000) / SR));
  } else if (m.type === 'playing' || m.type === 'idle') {
    playing = m.type === 'playing';
  }
}

// Local energy VAD used only for measurement; the API's server VAD drives the conversation.
// Use headphones, otherwise the AI's own voice registers as barge-in.
function onMic({ pcm, rms }) {
  if (rms > Number($('th').value)) {
    const now = performance.now();
    if (playing) bargeInAt ??= now;
    else lastVoice = now;
  }
  transport.sendAudio(pcm);
}

// --- transports ---

function watch(ws) {
  ws.onopen = () => log('connected');
  ws.onclose = (e) => {
    log(`closed code=${e.code} ${e.reason}`);
    disconnects++;
    setStatus('disconnected', 'error');
  };
}

// relay: Go decides interruption; we just honour clear and gen.
function relayTransport() {
  const ws = new WebSocket(`ws://${location.host}/ws`);
  ws.binaryType = 'arraybuffer';
  watch(ws);
  let gen = 0;
  let item = null;
  ws.onmessage = (e) => {
    if (typeof e.data === 'string') {
      const m = JSON.parse(e.data);
      if (m.t === 'hello') {
        vadMode = m.vad;
        setStatus(`live · relay · vad=${m.vad}`, 'live');
      } else if (m.t === 'clear') {
        gen = m.gen;
        flush();
      } else if (m.t === 'item' && m.gen >= gen) {
        item = m.id;
      } else if (m.t === 'error') {
        log(`error: ${m.msg}`);
      }
      return;
    }
    if (new DataView(e.data).getUint32(0, true) < gen) return;
    play(item, new Int16Array(e.data, 4));
  };
  const send = (m) => ws.readyState === WebSocket.OPEN && ws.send(m);
  return {
    sendAudio: (b) => send(b),
    truncate: (item, ms) => send(JSON.stringify({ t: 'truncate', item, ms })),
    close: () => ws.close(),
  };
}

// direct: same interruption logic as session.go, but running in the browser.
async function directTransport() {
  const r = await fetch('/token', { method: 'POST' });
  if (!r.ok) throw new Error(await r.text());
  const { value, model } = await r.json();
  const ws = new WebSocket(`wss://api.openai.com/v1/realtime?model=${encodeURIComponent(model)}`, [
    'realtime',
    'openai-insecure-api-key.' + value,
  ]);
  watch(ws);
  let gen = 0;
  let active = false;
  const respGen = new Map();
  const send = (m) => ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(m));
  ws.onmessage = (e) => {
    const ev = JSON.parse(e.data);
    switch (ev.type) {
      case 'input_audio_buffer.speech_started':
        gen++;
        flush();
        if (active) send({ type: 'response.cancel' });
        break;
      case 'response.created':
        respGen.set(ev.response.id, gen);
        active = true;
        break;
      case 'response.done':
        respGen.delete(ev.response.id);
        active = false;
        break;
      case 'response.output_audio.delta':
        if (respGen.get(ev.response_id) === gen) play(ev.item_id, b64ToPCM(ev.delta));
        break;
      case 'error':
        log(`error: ${JSON.stringify(ev.error)}`);
        break;
    }
  };
  return {
    sendAudio: (b) => send({ type: 'input_audio_buffer.append', audio: pcmToB64(b) }),
    truncate: (item, ms) =>
      send({ type: 'conversation.item.truncate', item_id: item, content_index: 0, audio_end_ms: ms }),
    close: () => ws.close(),
  };
}

const pcmToB64 = (b) => btoa(String.fromCharCode(...new Uint8Array(b)));
const b64ToPCM = (s) => new Int16Array(Uint8Array.from(atob(s), (c) => c.charCodeAt(0)).buffer);

// --- lifecycle ---

async function start() {
  const mode = $('mode').value;
  resetStats();
  vadMode = 'server';
  audio = new AudioContext({ sampleRate: SR });
  await audio.audioWorklet.addModule('worklets.js');
  stream = await navigator.mediaDevices.getUserMedia({
    audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true },
  });
  mic = new AudioWorkletNode(audio, 'mic', { numberOfOutputs: 0 });
  player = new AudioWorkletNode(audio, 'player', { outputChannelCount: [1] });
  player.connect(audio.destination);
  player.port.onmessage = (e) => onPlayer(e.data);
  transport = mode === 'relay' ? relayTransport() : await directTransport();
  mic.port.onmessage = (e) => onMic(e.data);
  audio.createMediaStreamSource(stream).connect(mic);
  setStatus(`live · ${mode}`, 'live');
  $('start').disabled = $('mode').disabled = true;
  $('stop').disabled = false;
}

async function stop() {
  await report();
  transport?.close();
  stream?.getTracks().forEach((t) => t.stop());
  await audio?.close();
  setStatus('stopped', 'idle');
  $('start').disabled = $('mode').disabled = false;
  $('stop').disabled = true;
}

async function report() {
  const data = {
    mode: $('mode').value,
    vad: vadMode,
    duration_s: Math.round((performance.now() - startedAt) / 1000),
    e2e_ms: summary(stats.e2e),
    interrupt_ms: summary(stats.interrupt),
    disconnects,
    samples: stats,
    ua: navigator.userAgent,
  };
  await fetch('/report', { method: 'POST', body: JSON.stringify(data) });
  log(`reported: e2e ${JSON.stringify(data.e2e_ms)} interrupt ${JSON.stringify(data.interrupt_ms)}`);
}

$('start').onclick = () => start().catch((e) => log(`start failed: ${e.message}`));
$('stop').onclick = () => stop();
setInterval(() => stats && render(), 1000);
