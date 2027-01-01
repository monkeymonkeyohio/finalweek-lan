import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const match = url.pathname.match(/^\/v1\/lan\/([a-z0-9_-]{1,64})$/i);
    if (!match) return new Response("OK", { status: 200 });

    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }

    const roomName = match[1].toLowerCase();
    const id = env.LAN_ROOM.idFromName(roomName);
    return env.LAN_ROOM.get(id).fetch(request);
  }
};

export class LanRoom extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const ip = Number(url.searchParams.get("ip")) >>> 0;
    const key = url.searchParams.get("key") || "";

    if ((ip >>> 24) !== 10 || !key) {
      return new Response("Invalid params", { status: 400 });
    }

    for (const ws of this.ctx.getWebSockets()) {
      const meta = ws.deserializeAttachment();
      if (meta && meta.ip === ip) {
        try { ws.close(1000, "Duplicate IP"); } catch {}
      }
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ ip, key });

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(sender, message) {
    if (typeof message === "string") return;

    const meta = sender.deserializeAttachment();
    if (!meta) return;
    const srcIp = meta.ip >>> 0;

    const buf = message instanceof ArrayBuffer ? message : message.buffer;
    const d = new Uint8Array(buf);
    const v = new DataView(buf);
    const HEAD = 10;

    const sockets = this.ctx.getWebSockets();

    for (let o = 0; o + HEAD <= d.length;) {
      const n = v.getUint16(o + 8);
      if (o + HEAD + n > d.length) break;

      const dstIp = v.getUint32(o);
      const isBroadcast =
        dstIp === 0xffffffff ||
        dstIp === 0x0affffff ||
        (dstIp & 0xff) === 255;

      const frame = d.slice(o, o + HEAD + n);
      new DataView(frame.buffer).setUint32(0, srcIp);

      for (const peer of sockets) {
        if (peer === sender) continue;
        const peerMeta = peer.deserializeAttachment();
        if (!peerMeta) continue;
        if (isBroadcast || (peerMeta.ip >>> 0) === dstIp) {
          try { peer.send(frame); } catch {}
        }
      }

      o += HEAD + n;
    }
  }

  async webSocketClose(ws) {
    try { ws.close(); } catch {}
  }
}
