import crypto from "node:crypto";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { WebSocket, WebSocketServer } from "ws";
import { parseAndVerifyRelayPreimageAuth } from "./packages/relay/src/route-auth";

const LEGACY_RELAY_VERSION = "1";
const CURRENT_RELAY_VERSION = "2";
const MAX_ID_BYTES = 256;
const MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
const MAX_PENDING_FRAMES_PER_CONN = 128;
const PENDING_TTL_MS = 5 * 60 * 1000;
const CLEANUP_INTERVAL_MS = 5 * 60 * 1000;
const CONTROL_NUDGE_DELAY_MS = 10_000;
const CONTROL_RESET_DELAY_MS = 5_000;

type RelayVersion = typeof LEGACY_RELAY_VERSION | typeof CURRENT_RELAY_VERSION;
type RelayRole = "server" | "client";

interface PendingFrame {
  data: Buffer | string;
  isBinary: boolean;
  createdAt: number;
}

interface SocketMeta {
  serverId: string;
  role: RelayRole;
  version: RelayVersion;
  connectionId: string | null;
  tags: string[];
  createdAt: number;
}

class RelaySession {
  readonly key: string;
  readonly sockets = new Map<WebSocket, SocketMeta>();
  readonly pendingFrames = new Map<string, PendingFrame[]>();

  constructor(key: string) {
    this.key = key;
  }

  addSocket(ws: WebSocket, meta: SocketMeta): void {
    this.sockets.set(ws, meta);
  }

  removeSocket(ws: WebSocket): SocketMeta | undefined {
    const meta = this.sockets.get(ws);
    this.sockets.delete(ws);
    return meta;
  }

  getSocketsByTag(tag: string): WebSocket[] {
    const out: WebSocket[] = [];
    for (const [ws, meta] of this.sockets) {
      if (meta.tags.includes(tag) && ws.readyState === WebSocket.OPEN) {
        out.push(ws);
      }
    }
    return out;
  }

  listConnectedClientIds(): string[] {
    const out = new Set<string>();
    for (const [ws, meta] of this.sockets) {
      if (
        ws.readyState === WebSocket.OPEN &&
        meta.tags.includes("client") &&
        meta.connectionId
      ) {
        out.add(meta.connectionId);
      }
    }
    return Array.from(out);
  }

  bufferFrame(connectionId: string, data: Buffer | string, isBinary: boolean): void {
    let queue = this.pendingFrames.get(connectionId);
    if (!queue) {
      queue = [];
      this.pendingFrames.set(connectionId, queue);
    }
    if (queue.length >= MAX_PENDING_FRAMES_PER_CONN) {
      queue.shift();
    }
    queue.push({
      data: isBinary && Buffer.isBuffer(data) ? Buffer.from(data) : data,
      isBinary,
      createdAt: Date.now(),
    });
  }

  flushFrames(connectionId: string, target: WebSocket): void {
    const queue = this.pendingFrames.get(connectionId);
    if (!queue || queue.length === 0) return;
    this.pendingFrames.delete(connectionId);
    const now = Date.now();
    for (let i = 0; i < queue.length; i += 1) {
      const frame = queue[i];
      if (now - frame.createdAt > PENDING_TTL_MS) {
        continue;
      }
      try {
        target.send(frame.data, { binary: frame.isBinary });
      } catch {
        const remaining = queue.slice(i);
        this.pendingFrames.set(connectionId, remaining);
        safeClose(target, 1011, "Failed to flush pending frames");
        return;
      }
    }
  }

  pruneExpiredFrames(now: number): void {
    for (const [connId, queue] of this.pendingFrames) {
      const kept = queue.filter((f) => now - f.createdAt <= PENDING_TTL_MS);
      if (kept.length === 0) {
        this.pendingFrames.delete(connId);
      } else if (kept.length !== queue.length) {
        this.pendingFrames.set(connId, kept);
      }
    }
  }

  get size(): number {
    return this.sockets.size;
  }
}

const sessions = new Map<string, RelaySession>();
const wss = new WebSocketServer({
  noServer: true,
  maxPayload: MAX_PAYLOAD_BYTES,
});

const cleanupTimer = setInterval(() => {
  const now = Date.now();
  for (const [key, session] of sessions) {
    session.pruneExpiredFrames(now);
    if (session.size === 0 && session.pendingFrames.size === 0) {
      sessions.delete(key);
    }
  }
}, CLEANUP_INTERVAL_MS);
cleanupTimer.unref();

function resolveRelayVersion(rawValue: string | null): RelayVersion | null {
  if (rawValue == null) return LEGACY_RELAY_VERSION;
  const value = rawValue.trim();
  if (!value) return LEGACY_RELAY_VERSION;
  if (value === LEGACY_RELAY_VERSION || value === CURRENT_RELAY_VERSION) {
    return value;
  }
  return null;
}

function safeClose(ws: WebSocket, code: number, reason: string): void {
  try {
    ws.close(code, reason);
  } catch {
    // ignore
  }
}

function writeHttpError(
  socket: Duplex,
  status: number,
  reasonPhrase: string,
  body: string,
  extraHeaders?: Record<string, string>,
): void {
  const bodyBuf = Buffer.from(body, "utf8");
  const lines = [
    `HTTP/1.1 ${status} ${reasonPhrase}`,
    "Content-Type: text/plain; charset=utf-8",
    `Content-Length: ${bodyBuf.byteLength}`,
    "Connection: close",
  ];
  if (extraHeaders) {
    for (const [k, v] of Object.entries(extraHeaders)) {
      lines.push(`${k}: ${v}`);
    }
  }
  lines.push("", "");
  try {
    socket.write(lines.join("\r\n"));
    socket.write(bodyBuf);
  } catch {
    // ignore
  }
  socket.destroy();
}

function sessionKey(version: RelayVersion, serverId: string): string {
  return `relay-v${version}:${serverId}`;
}

function getOrCreateSession(version: RelayVersion, serverId: string): RelaySession {
  const key = sessionKey(version, serverId);
  let session = sessions.get(key);
  if (!session) {
    session = new RelaySession(key);
    sessions.set(key, session);
  }
  return session;
}

function notifyControls(session: RelaySession, payload: Record<string, unknown>): void {
  const text = JSON.stringify(payload);
  for (const ctrl of session.getSocketsByTag("server-control")) {
    try {
      ctrl.send(text, { binary: false });
    } catch {
      safeClose(ctrl, 1011, "Control send failed");
    }
  }
}

function nudgeOrResetControlForConnection(
  session: RelaySession,
  connectionId: string,
): void {
  const firstTimer = setTimeout(() => {
    if (session.getSocketsByTag(`client:${connectionId}`).length === 0) return;
    if (session.getSocketsByTag(`server:${connectionId}`).length > 0) return;
    notifyControls(session, {
      type: "sync",
      connectionIds: session.listConnectedClientIds(),
    });
    const secondTimer = setTimeout(() => {
      if (session.getSocketsByTag(`client:${connectionId}`).length === 0) return;
      if (session.getSocketsByTag(`server:${connectionId}`).length > 0) return;
      for (const ctrl of session.getSocketsByTag("server-control")) {
        safeClose(ctrl, 1011, "Control unresponsive");
      }
    }, CONTROL_RESET_DELAY_MS);
    secondTimer.unref();
  }, CONTROL_NUDGE_DELAY_MS);
  firstTimer.unref();
}

function attachSocketHandlers(
  ws: WebSocket,
  session: RelaySession,
  meta: SocketMeta,
): void {
  session.addSocket(ws, meta);

  ws.on("message", (rawData, isBinary) => {
    const data = isBinary
      ? Array.isArray(rawData)
        ? Buffer.concat(rawData)
        : rawData instanceof ArrayBuffer
          ? Buffer.from(rawData)
          : rawData
      : rawData.toString();

    if (meta.version === LEGACY_RELAY_VERSION) {
      const targetRole = meta.role === "server" ? "client" : "server";
      for (const target of session.getSocketsByTag(targetRole)) {
        try {
          target.send(data, { binary: isBinary });
        } catch (err) {
          console.error(`[Relay] Failed to forward to ${targetRole}:`, err);
        }
      }
      return;
    }

    const { role, connectionId } = meta;
    if (!connectionId) {
      if (!isBinary && typeof data === "string") {
        try {
          const parsed = JSON.parse(data) as { type?: unknown };
          if (parsed?.type === "ping") {
            ws.send(JSON.stringify({ type: "pong", ts: Date.now() }), {
              binary: false,
            });
          }
        } catch {
          // ignore non-JSON control payloads
        }
      }
      return;
    }

    if (role === "client") {
      const servers = session.getSocketsByTag(`server:${connectionId}`);
      const queued = session.pendingFrames.get(connectionId);
      if (servers.length === 0 || (queued && queued.length > 0)) {
        session.bufferFrame(connectionId, data, isBinary);
        return;
      }
      let delivered = false;
      for (const target of servers) {
        try {
          target.send(data, { binary: isBinary });
          delivered = true;
        } catch (err) {
          console.error(
            `[Relay] Failed to forward client->server(${connectionId}):`,
            err,
          );
        }
      }
      if (!delivered) {
        session.bufferFrame(connectionId, data, isBinary);
        for (const target of servers) {
          safeClose(target, 1011, "Delivery failed");
        }
      }
      return;
    }

    for (const target of session.getSocketsByTag(`client:${connectionId}`)) {
      try {
        target.send(data, { binary: isBinary });
      } catch (err) {
        console.error(
          `[Relay] Failed to forward server->client(${connectionId}):`,
          err,
        );
      }
    }
  });

  ws.on("close", (code, reasonBuf) => {
    const reason = reasonBuf?.toString("utf8") ?? "";
    console.log(
      `[Relay] v${meta.version}:${meta.role}${meta.connectionId ? `(${meta.connectionId})` : ""} disconnected from session ${meta.serverId} (${code}: ${reason})`,
    );
    session.removeSocket(ws);

    if (meta.version === CURRENT_RELAY_VERSION) {
      if (meta.role === "client" && meta.connectionId) {
        const cid = meta.connectionId;
        const remaining = session
          .getSocketsByTag(`client:${cid}`)
          .some((socket) => socket !== ws);
        if (!remaining) {
          session.pendingFrames.delete(cid);
          for (const serverWs of session.getSocketsByTag(`server:${cid}`)) {
            safeClose(serverWs, 1001, "Client disconnected");
          }
          notifyControls(session, { type: "disconnected", connectionId: cid });
        }
      } else if (meta.role === "server" && meta.connectionId) {
        for (const clientWs of session.getSocketsByTag(
          `client:${meta.connectionId}`,
        )) {
          safeClose(clientWs, 1012, "Server disconnected");
        }
      }
    }

    if (session.size === 0 && session.pendingFrames.size === 0) {
      sessions.delete(session.key);
    }
  });

  ws.on("error", (err) => {
    console.error(`[Relay] WebSocket error for ${meta.role}:`, err);
  });
}

export function getRelayStats(): { activeSessions: number; activeSockets: number } {
  let activeSockets = 0;
  for (const session of sessions.values()) {
    activeSockets += session.size;
  }
  return {
    activeSessions: sessions.size,
    activeSockets,
  };
}

export function handleRelayUpgrade(
  req: IncomingMessage,
  socket: Duplex,
  head: Buffer,
  url: URL,
): void {
  const serverId = url.searchParams.get("serverId")?.trim() ?? "";
  if (!serverId) {
    writeHttpError(socket, 400, "Bad Request", "Missing serverId parameter");
    return;
  }
  if (Buffer.byteLength(serverId, "utf8") > MAX_ID_BYTES) {
    writeHttpError(socket, 400, "Bad Request", "serverId parameter too long");
    return;
  }

  const version = resolveRelayVersion(url.searchParams.get("v"));
  if (!version) {
    writeHttpError(
      socket,
      400,
      "Bad Request",
      "Invalid v parameter (expected 1 or 2)",
    );
    return;
  }

  const role = url.searchParams.get("role");
  if (role !== "server" && role !== "client") {
    writeHttpError(
      socket,
      400,
      "Bad Request",
      "Missing or invalid role parameter",
    );
    return;
  }

  const rawConnId = url.searchParams.get("connectionId");
  const connectionId = typeof rawConnId === "string" ? rawConnId.trim() : "";
  if (connectionId && Buffer.byteLength(connectionId, "utf8") > MAX_ID_BYTES) {
    writeHttpError(socket, 400, "Bad Request", "connectionId parameter too long");
    return;
  }

  if (role === "server") {
    const authHeader =
      typeof req.headers.authorization === "string"
        ? req.headers.authorization
        : null;
    const auth = parseAndVerifyRelayPreimageAuth(serverId, authHeader);
    if (!auth.ok) {
      writeHttpError(socket, 403, "Forbidden", "Forbidden", {
        "x-paseo-relay-error": auth.reason,
      });
      return;
    }
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    const session = getOrCreateSession(version, serverId);

    if (version === LEGACY_RELAY_VERSION) {
      for (const existing of session.getSocketsByTag(role)) {
        safeClose(existing, 1008, "Replaced by new connection");
      }
      const meta: SocketMeta = {
        serverId,
        role,
        version: LEGACY_RELAY_VERSION,
        connectionId: null,
        tags: [role],
        createdAt: Date.now(),
      };
      attachSocketHandlers(ws, session, meta);
      console.log(`[Relay] v1:${role} connected to session ${serverId}`);
      return;
    }

    const resolvedConnectionId =
      role === "client" && !connectionId
        ? `conn_${crypto.randomUUID().replace(/-/g, "").slice(0, 16)}`
        : connectionId;
    const isServerControl = role === "server" && !resolvedConnectionId;
    const isServerData = role === "server" && Boolean(resolvedConnectionId);

    if (isServerControl) {
      for (const existing of session.getSocketsByTag("server-control")) {
        safeClose(existing, 1008, "Replaced by new connection");
      }
    } else if (isServerData) {
      for (const existing of session.getSocketsByTag(
        `server:${resolvedConnectionId}`,
      )) {
        safeClose(existing, 1008, "Replaced by new connection");
      }
    }

    const tags: string[] = [];
    if (role === "client") {
      tags.push("client", `client:${resolvedConnectionId}`);
    } else if (isServerControl) {
      tags.push("server-control");
    } else {
      tags.push("server", `server:${resolvedConnectionId}`);
    }

    const meta: SocketMeta = {
      serverId,
      role,
      version: CURRENT_RELAY_VERSION,
      connectionId: resolvedConnectionId || null,
      tags,
      createdAt: Date.now(),
    };
    attachSocketHandlers(ws, session, meta);

    console.log(
      `[Relay] v2:${role}${isServerControl ? "(control)" : ""}${isServerData ? `(data:${resolvedConnectionId})` : role === "client" ? `(${resolvedConnectionId})` : ""} connected to session ${serverId}`,
    );

    if (role === "client") {
      notifyControls(session, {
        type: "connected",
        connectionId: resolvedConnectionId,
      });
      nudgeOrResetControlForConnection(session, resolvedConnectionId);
    }

    if (isServerControl) {
      try {
        ws.send(
          JSON.stringify({
            type: "sync",
            connectionIds: session.listConnectedClientIds(),
          }),
          { binary: false },
        );
      } catch {
        // ignore
      }
    }

    if (isServerData && resolvedConnectionId) {
      session.flushFrames(resolvedConnectionId, ws);
    }
  });
}
