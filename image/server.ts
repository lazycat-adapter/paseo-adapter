import postgres from "postgres";
import { parseAndVerifyRelayPreimageAuth } from "./packages/relay/src/route-auth";

const LEGACY_RELAY_VERSION = "1";
const CURRENT_RELAY_VERSION = "2";
const MAX_ID_BYTES = 256;
const PENDING_TTL_INTERVAL = "5 minutes";
const CLEANUP_INTERVAL_MS = 5 * 60 * 1000;
const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

type RelayVersion = typeof LEGACY_RELAY_VERSION | typeof CURRENT_RELAY_VERSION;
type RelayRole = "server" | "client";

interface SocketAttachment {
  serverId: string;
  role: RelayRole;
  version: RelayVersion;
  connectionId: string | null;
  createdAt: number;
}

interface RelaySocketData {
  serverId: string;
  role: RelayRole;
  version: RelayVersion;
  connectionId: string;
  attachment?: SocketAttachment;
  tags?: string[];
}

type RelayWebSocket = Bun.ServerWebSocket<RelaySocketData>;

function resolveRelayVersion(rawValue: string | null): RelayVersion | null {
  if (rawValue == null) return LEGACY_RELAY_VERSION;
  const value = rawValue.trim();
  if (!value) return LEGACY_RELAY_VERSION;
  if (value === LEGACY_RELAY_VERSION || value === CURRENT_RELAY_VERSION) {
    return value;
  }
  return null;
}

function isWithinMaxBytes(value: string, maxBytes: number): boolean {
  return textEncoder.encode(value).byteLength <= maxBytes;
}

function toOwnedBytes(message: Buffer | ArrayBuffer | Uint8Array): Uint8Array {
  if (message instanceof ArrayBuffer) {
    return new Uint8Array(message.slice(0));
  }
  // Copy out of any pooled Buffer/ArrayBuffer view before async DB operations.
  return Uint8Array.from(message);
}

const DATABASE_URL =
  process.env.DATABASE_URL ?? "postgres://relay:relay@localhost:5432/relay";
const PORT = Number.parseInt(process.env.PORT ?? "8080", 10);

const sql = postgres(DATABASE_URL, {
  onnotice: () => {},
});

let dbReady = false;

async function initDb(): Promise<void> {
  await sql`
    CREATE TABLE IF NOT EXISTS pending_frames (
      id          SERIAL PRIMARY KEY,
      server_id   TEXT    NOT NULL,
      conn_id     TEXT    NOT NULL,
      payload     BYTEA   NOT NULL,
      is_text     BOOLEAN NOT NULL DEFAULT false,
      created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
    )
  `;
  await sql`
    CREATE INDEX IF NOT EXISTS idx_pending_frames_lookup
    ON pending_frames (server_id, conn_id)
  `;
  await sql`DELETE FROM pending_frames WHERE created_at < now() - interval '5 minutes'`;
  console.log("[DB] Schema initialized");
}

async function pruneExpiredFrames(): Promise<void> {
  if (!dbReady) return;
  try {
    await sql`DELETE FROM pending_frames WHERE created_at < now() - interval '5 minutes'`;
  } catch (err) {
    console.error(
      "[DB] Failed to prune expired frames:",
      err instanceof Error ? err.message : err,
    );
  }
}

const hasPendingBuffered = new Set<string>();
const connQueues = new Map<string, Promise<void>>();

function queueKey(serverId: string, connectionId: string): string {
  return `${serverId}\0${connectionId}`;
}

function enqueueForConnection(
  serverId: string,
  connectionId: string,
  task: () => Promise<void>,
): void {
  const key = queueKey(serverId, connectionId);
  const prev = connQueues.get(key) ?? Promise.resolve();
  const next = prev
    .catch(() => {})
    .then(task)
    .catch((err) => {
      console.error(
        `[Relay] Queue task failed for ${serverId}(${connectionId}):`,
        err instanceof Error ? err.message : err,
      );
    })
    .finally(() => {
      if (connQueues.get(key) === next) {
        connQueues.delete(key);
      }
    });
  connQueues.set(key, next);
}

async function bufferFrame(
  serverId: string,
  connectionId: string,
  message: string | Buffer | ArrayBuffer | Uint8Array,
): Promise<void> {
  const isText = typeof message === "string";
  const payload = isText ? textEncoder.encode(message) : toOwnedBytes(message);
  await sql`
    INSERT INTO pending_frames (server_id, conn_id, payload, is_text)
    VALUES (${serverId}, ${connectionId}, ${payload}, ${isText})
  `;
}

async function flushFrames(
  serverId: string,
  connectionId: string,
  serverWs: RelayWebSocket,
): Promise<void> {
  const key = queueKey(serverId, connectionId);
  const rows = await sql<
    { id: number; payload: Uint8Array; is_text: boolean }[]
  >`
    SELECT id, payload, is_text FROM pending_frames
    WHERE server_id = ${serverId} AND conn_id = ${connectionId}
    ORDER BY id ASC
  `;
  if (rows.length === 0) {
    hasPendingBuffered.delete(key);
    return;
  }
  const ids = rows.map((r) => r.id);
  await sql`DELETE FROM pending_frames WHERE id = ANY(${ids})`;
  for (let i = 0; i < rows.length; i += 1) {
    const row = rows[i];
    try {
      const bytes = new Uint8Array(
        row.payload.buffer,
        row.payload.byteOffset,
        row.payload.byteLength,
      );
      if (row.is_text) {
        serverWs.sendText(textDecoder.decode(bytes));
      } else {
        serverWs.sendBinary(bytes);
      }
    } catch {
      const remaining = rows.slice(i);
      for (const rem of remaining) {
        await sql`
          INSERT INTO pending_frames (server_id, conn_id, payload, is_text)
          VALUES (${serverId}, ${connectionId}, ${rem.payload}, ${rem.is_text})
        `;
      }
      hasPendingBuffered.add(key);
      try {
        serverWs.close(1011, "Failed to flush pending frames");
      } catch {
        // ignore
      }
      return;
    }
  }
  hasPendingBuffered.delete(key);
}

async function deleteFrames(
  serverId: string,
  connectionId: string,
): Promise<void> {
  const key = queueKey(serverId, connectionId);
  hasPendingBuffered.delete(key);
  await sql`DELETE FROM pending_frames WHERE server_id = ${serverId} AND conn_id = ${connectionId}`;
}

class Session {
  readonly key: string;
  readonly sockets = new Map<
    RelayWebSocket,
    { attachment: SocketAttachment; tags: string[] }
  >();

  constructor(key: string) {
    this.key = key;
  }

  addSocket(ws: RelayWebSocket, attachment: SocketAttachment, tags: string[]) {
    ws.data.attachment = attachment;
    ws.data.tags = tags;
    this.sockets.set(ws, { attachment, tags });
  }

  removeSocket(ws: RelayWebSocket) {
    this.sockets.delete(ws);
  }

  getSocketsByTag(tag: string): RelayWebSocket[] {
    const out: RelayWebSocket[] = [];
    for (const [ws, data] of this.sockets) {
      if (data.tags.includes(tag)) {
        out.push(ws);
      }
    }
    return out;
  }

  get size(): number {
    return this.sockets.size;
  }
}

const sessions = new Map<string, Session>();

function sessionKey(version: RelayVersion, serverId: string): string {
  return `relay-v${version}:${serverId}`;
}

function getOrCreateSession(version: RelayVersion, serverId: string): Session {
  const key = sessionKey(version, serverId);
  let session = sessions.get(key);
  if (!session) {
    session = new Session(key);
    sessions.set(key, session);
  }
  return session;
}

function hasServerDataSocket(session: Session, connectionId: string): boolean {
  return session.getSocketsByTag(`server:${connectionId}`).length > 0;
}

function hasClientSocket(session: Session, connectionId: string): boolean {
  return session.getSocketsByTag(`client:${connectionId}`).length > 0;
}

function listConnectedConnectionIds(session: Session): string[] {
  const out = new Set<string>();
  for (const ws of session.getSocketsByTag("client")) {
    const cid = ws.data.attachment?.connectionId;
    if (cid) out.add(cid);
  }
  return Array.from(out);
}

function notifyControls(session: Session, message: Record<string, unknown>) {
  const text = JSON.stringify(message);
  for (const ws of session.getSocketsByTag("server-control")) {
    try {
      ws.sendText(text);
    } catch {
      try {
        ws.close(1011, "Control send failed");
      } catch {
        // ignore
      }
    }
  }
}

function nudgeOrResetControlForConnection(
  session: Session,
  connectionId: string,
) {
  const initialDelayMs = 10_000;
  const secondDelayMs = 5_000;
  setTimeout(() => {
    if (!hasClientSocket(session, connectionId)) return;
    if (hasServerDataSocket(session, connectionId)) return;
    notifyControls(session, {
      type: "sync",
      connectionIds: listConnectedConnectionIds(session),
    });
    setTimeout(() => {
      if (!hasClientSocket(session, connectionId)) return;
      if (hasServerDataSocket(session, connectionId)) return;
      for (const ws of session.getSocketsByTag("server-control")) {
        try {
          ws.close(1011, "Control unresponsive");
        } catch {
          // ignore
        }
      }
    }, secondDelayMs);
  }, initialDelayMs);
}

function handleV1(ws: RelayWebSocket, role: RelayRole, serverId: string) {
  const session = getOrCreateSession(LEGACY_RELAY_VERSION, serverId);
  for (const existing of session.getSocketsByTag(role)) {
    try {
      existing.close(1008, "Replaced by new connection");
    } catch {
      // ignore
    }
  }
  const attachment: SocketAttachment = {
    serverId,
    role,
    version: LEGACY_RELAY_VERSION,
    connectionId: null,
    createdAt: Date.now(),
  };
  session.addSocket(ws, attachment, [role]);
  console.log(`[Relay] v1:${role} connected to session ${serverId}`);
}

function handleV2(
  ws: RelayWebSocket,
  role: RelayRole,
  serverId: string,
  connectionId: string,
) {
  const session = getOrCreateSession(CURRENT_RELAY_VERSION, serverId);
  const resolvedConnectionId =
    role === "client" && !connectionId
      ? `conn_${crypto.randomUUID().replace(/-/g, "").slice(0, 16)}`
      : connectionId;
  const isServerControl = role === "server" && !resolvedConnectionId;
  const isServerData = role === "server" && Boolean(resolvedConnectionId);

  if (isServerControl) {
    for (const existing of session.getSocketsByTag("server-control")) {
      try {
        existing.close(1008, "Replaced by new connection");
      } catch {
        // ignore
      }
    }
  } else if (isServerData) {
    for (const existing of session.getSocketsByTag(
      `server:${resolvedConnectionId}`,
    )) {
      try {
        existing.close(1008, "Replaced by new connection");
      } catch {
        // ignore
      }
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

  const attachment: SocketAttachment = {
    serverId,
    role,
    version: CURRENT_RELAY_VERSION,
    connectionId: resolvedConnectionId || null,
    createdAt: Date.now(),
  };
  session.addSocket(ws, attachment, tags);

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
      ws.sendText(
        JSON.stringify({
          type: "sync",
          connectionIds: listConnectedConnectionIds(session),
        }),
      );
    } catch {
      // ignore
    }
  }

  if (isServerData && resolvedConnectionId) {
    enqueueForConnection(serverId, resolvedConnectionId, () =>
      flushFrames(serverId, resolvedConnectionId, ws),
    );
  }
}

Bun.serve<RelaySocketData>({
  port: PORT,
  fetch(req, srv) {
    const url = new URL(req.url);

    if (url.pathname === "/health") {
      if (!dbReady) {
        return new Response(JSON.stringify({ status: "starting" }), {
          status: 503,
          headers: { "Content-Type": "application/json" },
        });
      }
      return new Response(JSON.stringify({ status: "ok" }), {
        headers: { "Content-Type": "application/json" },
      });
    }

    if (url.pathname === "/ws") {
      const serverId = url.searchParams.get("serverId")?.trim() ?? "";
      if (!serverId) {
        return new Response("Missing serverId parameter", { status: 400 });
      }
      if (!isWithinMaxBytes(serverId, MAX_ID_BYTES)) {
        return new Response("serverId parameter too long", { status: 400 });
      }

      const version = resolveRelayVersion(url.searchParams.get("v"));
      if (!version) {
        return new Response("Invalid v parameter (expected 1 or 2)", {
          status: 400,
        });
      }

      const role = url.searchParams.get("role");
      if (role !== "server" && role !== "client") {
        return new Response("Missing or invalid role parameter", {
          status: 400,
        });
      }

      const rawConnId = url.searchParams.get("connectionId");
      const connectionId = typeof rawConnId === "string" ? rawConnId.trim() : "";
      if (connectionId && !isWithinMaxBytes(connectionId, MAX_ID_BYTES)) {
        return new Response("connectionId parameter too long", { status: 400 });
      }

      if (role === "server") {
        const auth = parseAndVerifyRelayPreimageAuth(
          serverId,
          req.headers.get("authorization"),
        );
        if (!auth.ok) {
          return new Response("Forbidden", {
            status: 403,
            headers: { "x-paseo-relay-error": auth.reason },
          });
        }
      }

      const upgraded = srv.upgrade(req, {
        data: {
          serverId,
          role,
          version,
          connectionId,
        },
      });
      return upgraded
        ? undefined
        : new Response("WebSocket upgrade failed", { status: 500 });
    }

    return new Response("Not found", { status: 404 });
  },
  websocket: {
    idleTimeout: 120,
    maxPayloadLength: 16 * 1024 * 1024,
    open(ws) {
      const { serverId, role, version, connectionId } = ws.data;
      if (version === LEGACY_RELAY_VERSION) {
        handleV1(ws, role, serverId);
      } else {
        handleV2(ws, role, serverId, connectionId);
      }
    },
    message(ws, message) {
      const attachment = ws.data.attachment;
      if (!attachment) {
        console.error("[Relay] Message from WebSocket without attachment");
        return;
      }

      const version = attachment.version ?? LEGACY_RELAY_VERSION;
      const session = sessions.get(sessionKey(version, attachment.serverId));
      if (!session) return;

      if (version === LEGACY_RELAY_VERSION) {
        const targetRole = attachment.role === "server" ? "client" : "server";
        for (const target of session.getSocketsByTag(targetRole)) {
          try {
            target.send(message);
          } catch (error) {
            console.error(`[Relay] Failed to forward to ${targetRole}:`, error);
          }
        }
        return;
      }

      const { role, connectionId, serverId } = attachment;
      if (!connectionId) {
        if (typeof message === "string") {
          try {
            const parsed = JSON.parse(message) as { type?: unknown };
            if (parsed?.type === "ping") {
              try {
                ws.sendText(JSON.stringify({ type: "pong", ts: Date.now() }));
              } catch {
                // ignore
              }
            }
          } catch {
            // ignore non-JSON control payloads
          }
        }
        return;
      }

      if (role === "client") {
        const key = queueKey(serverId, connectionId);
        const servers = session.getSocketsByTag(`server:${connectionId}`);
        const hasQueue =
          hasPendingBuffered.has(key) || connQueues.has(key);
        if (servers.length === 0 || hasQueue) {
          hasPendingBuffered.add(key);
          const copy = typeof message === "string" ? message : toOwnedBytes(message);
          enqueueForConnection(serverId, connectionId, () =>
            bufferFrame(serverId, connectionId, copy),
          );
          return;
        }
        let delivered = false;
        for (const target of servers) {
          try {
            target.send(message);
            delivered = true;
          } catch (error) {
            console.error(
              `[Relay] Failed to forward client->server(${connectionId}):`,
              error,
            );
          }
        }
        if (!delivered) {
          hasPendingBuffered.add(key);
          const copy = typeof message === "string" ? message : toOwnedBytes(message);
          enqueueForConnection(serverId, connectionId, () =>
            bufferFrame(serverId, connectionId, copy),
          );
          for (const target of servers) {
            try {
              target.close(1011, "Delivery failed");
            } catch {
              // ignore
            }
          }
        }
        return;
      }

      for (const target of session.getSocketsByTag(`client:${connectionId}`)) {
        try {
          target.send(message);
        } catch (error) {
          console.error(
            `[Relay] Failed to forward server->client(${connectionId}):`,
            error,
          );
        }
      }
    },
    close(ws, code, reason) {
      const attachment = ws.data.attachment;
      if (!attachment) return;

      const version = attachment.version ?? LEGACY_RELAY_VERSION;
      const key = sessionKey(version, attachment.serverId);
      const session = sessions.get(key);
      console.log(
        `[Relay] v${version}:${attachment.role}${attachment.connectionId ? `(${attachment.connectionId})` : ""} disconnected from session ${attachment.serverId} (${code}: ${reason})`,
      );
      if (!session) return;

      session.removeSocket(ws);
      if (version === CURRENT_RELAY_VERSION) {
        if (attachment.role === "client" && attachment.connectionId) {
          const cid = attachment.connectionId;
          const remaining = session
            .getSocketsByTag(`client:${cid}`)
            .some((socket) => socket !== ws);
          if (!remaining) {
            enqueueForConnection(attachment.serverId, cid, () =>
              deleteFrames(attachment.serverId, cid),
            );
            for (const serverWs of session.getSocketsByTag(`server:${cid}`)) {
              try {
                serverWs.close(1001, "Client disconnected");
              } catch {
                // ignore
              }
            }
            notifyControls(session, {
              type: "disconnected",
              connectionId: cid,
            });
          }
        } else if (attachment.role === "server" && attachment.connectionId) {
          for (const clientWs of session.getSocketsByTag(
            `client:${attachment.connectionId}`,
          )) {
            try {
              clientWs.close(1012, "Server disconnected");
            } catch {
              // ignore
            }
          }
        }
      }

      if (session.size === 0) {
        sessions.delete(key);
      }
    },
  },
});

async function initWithRetry(maxRetries = 60, delayMs = 2000): Promise<void> {
  for (let attempt = 1; attempt <= maxRetries; attempt += 1) {
    try {
      await initDb();
      dbReady = true;
      setInterval(() => {
        void pruneExpiredFrames();
      }, CLEANUP_INTERVAL_MS);
      console.log(`[Relay] Ready and listening on port ${PORT}`);
      return;
    } catch (err) {
      console.error(
        `[Relay] DB init attempt ${attempt}/${maxRetries} failed:`,
        err instanceof Error ? err.message : err,
      );
      if (attempt < maxRetries) {
        await new Promise((r) => setTimeout(r, delayMs));
      }
    }
  }
  console.error("[Relay] Failed to initialize database after all retries");
  process.exit(1);
}

console.log(
  `[Relay] Starting Paseo Relay on port ${PORT} (ttl=${PENDING_TTL_INTERVAL})`,
);
void initWithRetry();
