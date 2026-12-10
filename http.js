#!/usr/bin/env node
// tickstream-mcp (remote) — a multi-tenant Streamable-HTTP MCP server.
//
// Each user gets a personalised connector URL with their API key in the path:
//     https://mcp.tick-stream.xyz/<API_KEY>/mcp
// Paste it into Claude → Settings → Connectors → "Add custom connector".
//
// Stateless: a fresh MCP server + transport is built per request, scoped to the
// key in the URL. The tickstream gateway is the auth authority (it validates the
// key on the WebSocket), so this server stays dependency-light and tenant-safe.

import express from "express";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { z } from "zod";
import WebSocket from "ws";

const WS_URL = process.env.TICKSTREAM_WS_URL || "wss://stream.tick-stream.xyz/v1/stream";
const PORT = Number(process.env.PORT) || 8080;

const FUTURES = ["ES","NQ","YM","RTY","EMD","MES","MNQ","MYM","M2K","CL","MCL","NG","RB","HO","BZ","GC","MGC","SI","HG","ZN","ZB","ZF","ZT","UB","TN","ZQ","SR3","6E","6B","6J","6A","6C","6S","FDAX","FDXM","FESX","FSMI","FGBL"];
const OPTIONS = ["ES","NQ","SPX","XSP","NDX","RUT","VIX","SPY","QQQ","IWM","DIA"];
const CH_TYPE = { ticks: "tick", book: "book", options: "option" };

/** Open a short WS subscription scoped to `apiKey`, collect messages, resolve. */
function collect(apiKey, { channel, symbols, ms = 6000, until }) {
  return new Promise((resolve) => {
    if (!apiKey) return resolve({ error: "missing_key", message: "No API key in the connector URL" });
    const want = CH_TYPE[channel];
    const out = [];
    const sep = WS_URL.includes("?") ? "&" : "?";
    const ws = new WebSocket(`${WS_URL}${sep}key=${encodeURIComponent(apiKey)}`);
    let settled = false;
    const finish = (val) => { if (settled) return; settled = true; clearTimeout(timer); try { ws.close(); } catch {} resolve(val); };
    const timer = setTimeout(() => finish(out), ms);
    ws.on("open", () => ws.send(JSON.stringify({ op: "subscribe", channel, symbols })));
    ws.on("message", (d) => {
      let m; try { m = JSON.parse(d.toString()); } catch { return; }
      if (m.type === "ping") { ws.send(JSON.stringify({ op: "pong" })); return; }
      if (m.type === "error") {
        // The gateway sends error frames in TWO shapes: nested under `error` from its err()
        // helper, and FLAT for the ones that carry extra fields — too_many_connections
        // (with limit/current/upgrade_url) and symbol_limit_reached. Reading only the
        // nested shape turned the flat ones into the literal text "error: ", so a customer
        // who had simply hit his one-connection limit was told nothing at all.
        const e = m.error ?? m;
        return finish({ error: e.code || "error", message: e.message,
                        limit: e.limit, current: e.current, upgrade_url: e.upgrade_url });
      }
      if (m.type === want) { out.push(m); if (until && until(out)) finish(out); }
    });
    ws.on("error", (e) => finish({ error: "connection", message: String(e?.message || e) }));
  });
}

const ok = (obj) => ({ content: [{ type: "text", text: JSON.stringify(obj, null, 2) }] });
const fail = (msg) => ({ isError: true, content: [{ type: "text", text: String(msg) }] });
/** Never render an empty reason: if the frame carried no message, show the frame. */
const why = (r) => [r.error, r.message].filter(Boolean).join(": ")
  + (r.limit !== undefined ? ` (limit ${r.limit}${r.current !== undefined ? `, in use ${r.current}` : ""})` : "")
  + (r.upgrade_url ? ` — ${r.upgrade_url}` : "")
  || JSON.stringify(r);

/** Build an MCP server whose tools are scoped to one tickstream API key. */
function buildServer(apiKey) {
  const server = new McpServer({ name: "tickstream", version: "0.2.0" });

  server.tool(
    "get_quote",
    "Latest trade price for a futures or index symbol (e.g. ES, NQ, SPX).",
    { symbol: z.string().describe("Symbol, e.g. ES") },
    async ({ symbol }) => {
      const r = await collect(apiKey, { channel: "ticks", symbols: [symbol.toUpperCase()], ms: 8000, until: (o) => o.length >= 1 });
      if (r.error) return fail(why(r));
      const last = r[r.length - 1];
      return last ? ok(last) : fail(`no ticks for ${symbol} (market may be closed)`);
    }
  );

  server.tool(
    "stream_ticks",
    "Collect live ticks for a symbol over a few seconds — useful for sampling recent tape.",
    { symbol: z.string(), seconds: z.number().min(1).max(30).default(5) },
    async ({ symbol, seconds }) => {
      const r = await collect(apiKey, { channel: "ticks", symbols: [symbol.toUpperCase()], ms: seconds * 1000 });
      if (r.error) return fail(why(r));
      return ok({ symbol: symbol.toUpperCase(), count: r.length, ticks: r.slice(-200) });
    }
  );

  server.tool(
    "get_book",
    "Latest Level 2 order book snapshot for a symbol (Realtime + L2 or above).",
    { symbol: z.string() },
    async ({ symbol }) => {
      const r = await collect(apiKey, { channel: "book", symbols: [symbol.toUpperCase()], ms: 8000, until: (o) => o.length >= 1 });
      if (r.error) return fail(why(r));
      return r.length ? ok(r[r.length - 1]) : fail(`no book for ${symbol}`);
    }
  );

  server.tool(
    "get_options",
    "Sample the live option chain for an underlying with greeks (any options package). Returns the latest quote per strike seen.",
    { underlying: z.string(), seconds: z.number().min(1).max(20).default(6) },
    async ({ underlying, seconds }) => {
      const r = await collect(apiKey, { channel: "options", symbols: [underlying.toUpperCase()], ms: seconds * 1000 });
      if (r.error) return fail(why(r));
      const byStrike = new Map();
      for (const o of r) byStrike.set(`${o.expiry}:${o.strike}:${o.right}`, o);
      return ok({ underlying: underlying.toUpperCase(), contracts: [...byStrike.values()].slice(0, 300) });
    }
  );

  server.tool(
    "list_symbols",
    "List the markets tickstream covers (futures + option underlyings).",
    {},
    async () => ok({ futures: FUTURES, options: OPTIONS, note: "Request any other symbol via support@tick-stream.xyz" })
  );

  return server;
}

const app = express();
app.use(express.json({ limit: "1mb" }));

app.get("/health", (_req, res) => res.status(200).send("ok"));
app.get("/", (_req, res) =>
  res.status(200).type("text").send("tickstream MCP — add https://mcp.tick-stream.xyz/<YOUR_API_KEY>/mcp as a custom connector in Claude.")
);

// Stateless, key-scoped MCP endpoint.
app.post("/:key/mcp", async (req, res) => {
  const apiKey = req.params.key;
  const server = buildServer(apiKey);
  const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined });
  res.on("close", () => { try { transport.close(); } catch {} try { server.close(); } catch {} });
  try {
    await server.connect(transport);
    await transport.handleRequest(req, res, req.body);
  } catch (e) {
    if (!res.headersSent) res.status(500).json({ jsonrpc: "2.0", error: { code: -32603, message: "internal error" }, id: null });
  }
});

// Stateless mode does not support the SSE GET stream or session DELETE.
const noStream = (_req, res) =>
  res.status(405).json({ jsonrpc: "2.0", error: { code: -32000, message: "Method not allowed (stateless server)" }, id: null });
app.get("/:key/mcp", noStream);
app.delete("/:key/mcp", noStream);

app.listen(PORT, () => console.log(`tickstream-mcp (http) listening on :${PORT} → ${WS_URL}`));
