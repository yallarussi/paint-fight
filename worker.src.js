// خناقة البوية — online rooms (Cloudflare Worker + Durable Object)
// Serves the game at / and relays room traffic at /ws.

const MAX_MSG = 8192;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/ws') {
      const code = (url.searchParams.get('code') || '').toUpperCase().slice(0, 8);
      const role = url.searchParams.get('role') === 'host' ? 'host' : 'guest';
      if (!/^[A-Z0-9]{4,8}$/.test(code)) return json({ e: 'bad-code' }, 400);
      const stub = env.ROOMS.get(env.ROOMS.idFromName(code));
      return stub.fetch(request);
    }
    if (url.pathname === '/' || url.pathname === '/index.html') {
      return new Response(HTML, {
        headers: { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' },
      });
    }
    if (url.pathname === '/health') return json({ ok: true });
    return json({ e: 'not-found' }, 404);
  },
};

function json(obj, status) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: { 'content-type': 'application/json; charset=utf-8' },
  });
}

export class Room {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(req) {
    const upgrade = (req.headers.get('Upgrade') || '').toLowerCase();
    if (upgrade !== 'websocket') return json({ e: 'expected-websocket' }, 426);
    const role = new URL(req.url).searchParams.get('role') === 'host' ? 'host' : 'guest';
    const peers = this.ctx.getWebSockets();
    const roles = peers.map((s) => (s.deserializeAttachment() || {}).role);

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ role });

    if (peers.length >= 2) {
      server.send(JSON.stringify({ t: 'err', e: 'full' }));
      server.close(4001, 'full');
      return new Response(null, { status: 101, webSocket: client });
    }
    if (role === 'host' && roles.includes('host')) {
      server.send(JSON.stringify({ t: 'err', e: 'exists' }));
      server.close(4003, 'exists');
      return new Response(null, { status: 101, webSocket: client });
    }
    if (role === 'guest' && !roles.includes('host')) {
      server.send(JSON.stringify({ t: 'err', e: 'no-room' }));
      server.close(4002, 'no-room');
      return new Response(null, { status: 101, webSocket: client });
    }

    server.send(JSON.stringify({ t: 'hello', role }));
    for (const s of peers) {
      try { s.send(JSON.stringify({ t: 'peer', up: true })); } catch (e) {}
    }
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, msg) {
    if (typeof msg !== 'string' || msg.length > MAX_MSG) return;
    for (const s of this.ctx.getWebSockets()) {
      if (s === ws) continue;
      try { s.send(msg); } catch (e) {}
    }
  }

  async webSocketClose(ws, code, reason) {
    for (const s of this.ctx.getWebSockets()) {
      if (s === ws) continue;
      try { s.send(JSON.stringify({ t: 'peer', up: false })); } catch (e) {}
    }
    try { ws.close(code === 1006 ? 1000 : code, reason || ''); } catch (e) {}
  }

  async webSocketError(ws) {
    try { ws.close(1011, 'error'); } catch (e) {}
  }
}
