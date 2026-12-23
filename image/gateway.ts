import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import path from "node:path";
import type { Duplex } from "node:stream";
import { fileURLToPath } from "node:url";
import { getRelayStats, handleRelayUpgrade } from "./relay";

const GATEWAY_PORT = Number.parseInt(process.env.GATEWAY_PORT ?? "6768", 10);
const DAEMON_HOST = process.env.DAEMON_HOST ?? "127.0.0.1";
const DAEMON_PORT = Number.parseInt(process.env.DAEMON_PORT ?? "6767", 10);
const PASEO_VERSION = process.env.PASEO_VERSION ?? "";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const RELAY_UI_PATH = path.join(__dirname, "relay-ui.html");
let relayUiHtml = "<h1>Paseo Relay</h1>";
try {
  relayUiHtml = fs.readFileSync(RELAY_UI_PATH, "utf8");
} catch (err) {
  console.error(`[Gateway] Failed to load ${RELAY_UI_PATH}:`, err);
}

function isLoopbackAddress(addr: string | undefined): boolean {
  if (!addr) return false;
  return addr === "127.0.0.1" || addr === "::1" || addr === "::ffff:127.0.0.1";
}

function hasAuthenticatedLazyCatUser(req: http.IncomingMessage): boolean {
  const uid = req.headers["x-hc-user-id"];
  if (typeof uid === "string") return uid.trim().length > 0;
  if (Array.isArray(uid)) return uid.some((v) => v.trim().length > 0);
  return false;
}

function probeDaemonHealth(): Promise<boolean> {
  return new Promise((resolve) => {
    const req = http.get(
      {
        hostname: DAEMON_HOST,
        port: DAEMON_PORT,
        path: "/api/health",
        timeout: 3000,
      },
      (res) => {
        res.resume();
        resolve(res.statusCode === 200);
      },
    );
    req.on("timeout", () => {
      req.destroy();
      resolve(false);
    });
    req.on("error", () => resolve(false));
  });
}

function proxyHttpToDaemon(
  req: http.IncomingMessage,
  res: http.ServerResponse,
): void {
  const headers: http.OutgoingHttpHeaders = { ...req.headers };
  const proxyReq = http.request(
    {
      hostname: DAEMON_HOST,
      port: DAEMON_PORT,
      method: req.method,
      path: req.url ?? "/",
      headers,
    },
    (proxyRes) => {
      res.writeHead(proxyRes.statusCode ?? 502, proxyRes.headers);
      proxyRes.pipe(res);
    },
  );
  proxyReq.on("error", (err) => {
    if (!res.headersSent) {
      res.writeHead(502, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          error: "daemon_unavailable",
          message: err instanceof Error ? err.message : String(err),
        }),
      );
    } else {
      res.destroy();
    }
  });
  req.on("aborted", () => proxyReq.destroy());
  req.pipe(proxyReq);
}

function writeRawResponse(
  socket: Duplex,
  status: number,
  reason: string,
  body: string,
): void {
  const bodyBuf = Buffer.from(body, "utf8");
  try {
    socket.write(
      `HTTP/1.1 ${status} ${reason}\r\n` +
        `Content-Type: text/plain; charset=utf-8\r\n` +
        `Content-Length: ${bodyBuf.byteLength}\r\n` +
        `Connection: close\r\n\r\n`,
    );
    socket.write(bodyBuf);
  } catch {
    // ignore
  }
  socket.destroy();
}

function proxyUpgradeToDaemon(
  req: http.IncomingMessage,
  socket: Duplex,
  head: Buffer,
): void {
  const upstream = net.connect(DAEMON_PORT, DAEMON_HOST);
  let settled = false;

  const cleanup = () => {
    if (settled) return;
    settled = true;
    upstream.destroy();
    socket.destroy();
  };

  upstream.on("error", () => {
    if (!settled) {
      settled = true;
      writeRawResponse(socket, 502, "Bad Gateway", "Daemon unavailable");
    }
  });
  socket.on("error", cleanup);
  socket.on("close", cleanup);
  upstream.on("close", cleanup);

  upstream.on("connect", () => {
    const reqLine = `${req.method ?? "GET"} ${req.url ?? "/"} HTTP/1.1\r\n`;
    let headerText = "";
    for (let i = 0; i < req.rawHeaders.length; i += 2) {
      const name = req.rawHeaders[i];
      const value = req.rawHeaders[i + 1];
      headerText += `${name}: ${value}\r\n`;
    }
    upstream.write(`${reqLine}${headerText}\r\n`);
    if (head && head.length > 0) {
      upstream.write(head);
    }
    upstream.pipe(socket);
    socket.pipe(upstream);
  });
}

const server = http.createServer(async (req, res) => {
  let url: URL;
  try {
    url = new URL(req.url ?? "/", "http://localhost");
  } catch {
    res.writeHead(400, { "Content-Type": "text/plain" });
    res.end("Bad Request");
    return;
  }

  if (url.pathname === "/health" && (req.method === "GET" || req.method === "HEAD")) {
    const daemonReady = await probeDaemonHealth();
    const status = daemonReady ? 200 : 503;
    res.writeHead(status, {
      "Content-Type": "application/json",
      "Cache-Control": "no-store",
    });
    if (req.method === "HEAD") {
      res.end();
      return;
    }
    res.end(
      JSON.stringify({
        status: daemonReady ? "ok" : "starting",
        relay: "ready",
        daemon: daemonReady ? "ready" : "starting",
      }),
    );
    return;
  }

  if (
    (url.pathname === "/relay" || url.pathname === "/relay/") &&
    (req.method === "GET" || req.method === "HEAD")
  ) {
    res.writeHead(200, {
      "Content-Type": "text/html; charset=utf-8",
      "Cache-Control": "no-store",
    });
    res.end(req.method === "HEAD" ? undefined : relayUiHtml);
    return;
  }

  if (
    url.pathname === "/relay/api/status" &&
    (req.method === "GET" || req.method === "HEAD")
  ) {
    res.writeHead(200, {
      "Content-Type": "application/json",
      "Cache-Control": "no-store",
    });
    if (req.method === "HEAD") {
      res.end();
      return;
    }
    res.end(
      JSON.stringify({
        status: "ok",
        version: PASEO_VERSION,
        relay: getRelayStats(),
      }),
    );
    return;
  }

  proxyHttpToDaemon(req, res);
});

server.on("upgrade", (req, socket, head) => {
  let url: URL;
  try {
    url = new URL(req.url ?? "/", "http://localhost");
  } catch {
    writeRawResponse(socket, 400, "Bad Request", "Invalid URL");
    return;
  }

  // Case A: Public Paseo Relay WebSocket (/ws with both serverId and role).
  // Protected by Paseo E2EE and upstream rt- preimage route-auth.
  if (
    url.pathname === "/ws" &&
    url.searchParams.has("serverId") &&
    url.searchParams.has("role")
  ) {
    handleRelayUpgrade(req, socket, head, url);
    return;
  }

  // Case B: Paseo Daemon WebSocket (/ws without serverId/role, or other paths).
  // STRICT SECURITY GATE: require authenticated LazyCat user header or loopback.
  if (!hasAuthenticatedLazyCatUser(req) && !isLoopbackAddress(req.socket.remoteAddress)) {
    writeRawResponse(socket, 401, "Unauthorized", "Unauthorized");
    return;
  }

  proxyUpgradeToDaemon(req, socket, head);
});

server.listen(GATEWAY_PORT, "0.0.0.0", () => {
  console.log(
    `[Gateway] Paseo Gateway + Relay listening on 0.0.0.0:${GATEWAY_PORT} (daemon=${DAEMON_HOST}:${DAEMON_PORT})`,
  );
});
