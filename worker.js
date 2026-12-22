// Relay Cloudflare Workers + Durable Object. Tidak menyimpan data; hanya meneruskan HTTPS <-> WSS bot.
const MAX_BODY = 4_200_000;
const json = (status, error) => new Response(JSON.stringify({ error }), { status, headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' } });

async function sameSecret(a, b) {
  const [x, y] = await Promise.all([a, b].map(async (s) => new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(s)))));
  return x.reduce((diff, v, i) => diff | (v ^ y[i]), 0) === 0;
}

export class Relay {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.pending = new Map();
    this.seq = 0;
    this.timeoutMs = 100_000; // di bawah batas rewrite Vercel (120 dtk)
    // ping dijawab tanpa membangunkan objek yang sedang hibernasi
    if (globalThis.WebSocketRequestResponsePair) ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
  }

  async fetch(req) {
    const { pathname } = new URL(req.url);
    const auth = (req.headers.get('Authorization') ?? '').replace(/^Bearer /, '');
    if (pathname === '/bot') {
      const secret = this.env.RELAY_TOKEN ?? '';
      if (secret.length < 32 || !(await sameSecret(auth, secret))) return json(401, 'Token relay salah.');
      if (req.headers.get('Upgrade') !== 'websocket') return json(426, 'Butuh WebSocket.');
      const [client, server] = Object.values(new WebSocketPair());
      for (const old of this.ctx.getWebSockets()) { this.drop(old); old.close(4000, 'diganti'); }
      this.ctx.acceptWebSocket(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    if (req.method !== 'POST' || !/^\/api\/\w+$/.test(pathname)) return json(404, 'Tidak ditemukan.');
    if (Number(req.headers.get('Content-Length')) > MAX_BODY) return json(413, 'Permintaan terlalu besar.');
    const body = await req.text();
    if (body.length > MAX_BODY) return json(413, 'Permintaan terlalu besar.');
    return this.forward({ name: pathname.slice(5), auth, body });
  }

  forward(request) {
    const bot = this.ctx.getWebSockets().filter((s) => s.readyState === 1).at(-1);
    if (!bot) return json(503, 'Bot sedang offline. Coba lagi sebentar.');
    if (this.pending.size >= 32) return json(429, 'Server sibuk.');
    const id = (this.seq = (this.seq + 1) >>> 0);
    return new Promise((resolve) => {
      const job = { bot, resolve, stream: null };
      job.timer = setTimeout(() => this.fail(id, 504, 'Bot terlalu lama menjawab.'), this.timeoutMs);
      this.pending.set(id, job);
      try { bot.send(JSON.stringify({ t: 'req', id, ...request })); } catch { this.fail(id, 503, 'Koneksi ke bot terputus.'); }
    });
  }

  finish(id) {
    clearTimeout(this.pending.get(id)?.timer);
    this.pending.delete(id);
  }

  fail(id, status, message) {
    const job = this.pending.get(id);
    if (!job) return;
    this.finish(id);
    if (job.stream) job.stream.error(new Error(message));
    else job.resolve(json(status, message));
  }

  drop(socket) {
    for (const [id, job] of this.pending) if (job.bot === socket) this.fail(id, 503, 'Koneksi ke bot terputus.');
  }

  webSocketMessage(socket, data) {
    if (typeof data !== 'string') {
      const id = new DataView(data).getUint32(0);
      const job = this.pending.get(id);
      if (job?.bot === socket) job.stream?.enqueue(new Uint8Array(data, 4));
      return;
    }
    if (data === 'ping') return socket.send('pong');
    const msg = JSON.parse(data);
    const job = this.pending.get(msg.id);
    if (job?.bot !== socket) return;
    if (msg.t === 'res') {
      const body = new ReadableStream({ start: (c) => { job.stream = c; }, cancel: () => this.finish(msg.id) });
      job.resolve(new Response(body, { status: msg.status, headers: msg.headers }));
    } else if (msg.t === 'end') {
      job.stream?.close();
      this.finish(msg.id);
    }
  }

  webSocketClose(socket) {
    this.drop(socket);
    try { socket.close(); } catch { /* sudah tertutup */ }
  }

  webSocketError(socket) { this.drop(socket); }
}

export default {
  fetch: (req, env) => env.RELAY.get(env.RELAY.idFromName('main')).fetch(req),
};
