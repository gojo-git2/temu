// Multiplayer server for Skyloft Isles: saves worlds and relays players.
import { DurableObject } from "cloudflare:workers";

const PATH = /^(worlds\/w[a-z0-9]+(\/(chunks|chests)(\/[0-9_]+)?)?|data\/users\/[a-f0-9-]{36}\/w[a-z0-9]+)$/;

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname !== "/ws") return new Response("Not found", { status: 404 });
    if (request.headers.get("Upgrade") !== "websocket") return new Response("Expected WebSocket", { status: 426 });
    return env.HUB.get(env.HUB.idFromName("main")).fetch(request);
  },
};

export class Hub extends DurableObject {
  fetch() {
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ peer: crypto.randomUUID(), watch: [], w: "" });
    return new Response(null, { status: 101, webSocket: client });
  }

  send(ws, msg) { try { ws.send(JSON.stringify(msg)); } catch {} }

  others(ws) { return this.ctx.getWebSockets().filter((o) => o !== ws); }

  async webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > 400000) return;
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    const me = ws.deserializeAttachment();

    if (m.op === "presence") {
      const p = m.data;
      if (!p || JSON.stringify(p).length > 600) return;
      if (me.w !== p.w) ws.serializeAttachment({ ...me, w: String(p.w) });
      for (const o of this.others(ws))
        if (o.deserializeAttachment().w === p.w) this.send(o, { peer: me.peer, presence: p });
      return;
    }

    const reply = (extra) => this.send(ws, { id: m.id, ...extra });
    if (typeof m.path !== "string" || !PATH.test(m.path)) return reply({ error: "bad path" });
    const store = this.ctx.storage;

    if (m.op === "get") {
      const data = await store.get(m.path);
      return reply({ exists: data !== undefined, data });
    }
    if (m.op === "watch") {
      if (!/\/(chunks|chests)$/.test(m.path)) return reply({ error: "bad path" });
      if (!me.watch.includes(m.path)) {
        me.watch = [...me.watch, m.path].slice(-4);
        ws.serializeAttachment(me);
      }
      const all = await store.list({ prefix: m.path + "/" });
      return reply({ docs: [...all].map(([k, v]) => [k.split("/").pop(), v]) });
    }
    if (m.op === "set" || m.op === "update") {
      if (!m.data || typeof m.data !== "object") return reply({ error: "bad data" });
      let data = m.data;
      const old = await store.get(m.path);
      // A world's settings are written once, so nobody can reset someone else's world.
      if (/^worlds\/w[a-z0-9]+$/.test(m.path) && old !== undefined) return reply({ error: "exists" });
      if (m.op === "update") {
        if (old === undefined) return reply({ error: "missing" });
        data = { ...old, ...data };
      }
      await store.put(m.path, data);
      const cut = m.path.lastIndexOf("/");
      const folder = m.path.slice(0, cut);
      for (const o of this.others(ws))
        if (o.deserializeAttachment().watch.includes(folder))
          this.send(o, { watch: folder, docs: [[m.path.slice(cut + 1), data]] });
      return reply({});
    }
    reply({ error: "unknown" });
  }

  webSocketClose(ws) { this.leave(ws); }
  webSocketError(ws) { this.leave(ws); }
  leave(ws) {
    const { peer } = ws.deserializeAttachment();
    for (const o of this.others(ws)) this.send(o, { gone: peer });
  }
}
