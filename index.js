#!/usr/bin/env node
// tickstream-mcp — live market-data tools for Claude Code & any MCP agent.
//
//   claude mcp add tickstream -- npx -y tickstream-mcp
//   (set TICKSTREAM_API_KEY in the environment)

import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";
import WebSocket from "ws";

const API_KEY = process.env.TICKSTREAM_API_KEY || "";
const WS_URL = process.env.TICKSTREAM_WS_URL || "wss://stream.tick-stream.xyz/v1/stream";

const FUTURES = ["ES","NQ","YM","RTY","EMD","MES","MNQ","MYM","M2K","CL","MCL","NG","RB","HO","BZ","GC","MGC","SI","HG","ZN","ZB","ZF","ZT","UB","TN","ZQ","SR3","6E","6B","6J","6A","6C","6S","FDAX","FDXM","FESX","FSMI","FGBL"];
const OPTIONS = ["ES","NQ","SPX","XSP","NDX","RUT","VIX","SPY","QQQ","IWM","DIA"];

const CH_TYPE = { ticks: "tick", book: "book", options: "option" };

/** Open a short WS subscription, collect messages, resolve when `until` or timeout. */
function collect({ channel, symbols, ms = 6000, until }) {
  return new Promise((resolve) => {
    if (!API_KEY) return resolve({ error: "TICKSTREAM_API_KEY is not set" });
    const want = CH_TYPE[channel];
    const out = [];
    const sep = WS_URL.includes("?") ? "&" : "?";
    const ws = new WebSocket(`${WS_URL}${sep}key=${encodeURIComponent(API_KEY)}`);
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

const server = new McpServer({ name: "tickstream", version: "0.2.0" });   // keep in step with package.json

server.tool(
  "get_quote",
  "Latest trade price for a futures or index symbol (e.g. ES, NQ, SPX).",
  { symbol: z.string().describe("Symbol, e.g. ES") },
  async ({ symbol }) => {
    const r = await collect({ channel: "ticks", symbols: [symbol.toUpperCase()], ms: 8000, until: (o) => o.length >= 1 });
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
    const r = await collect({ channel: "ticks", symbols: [symbol.toUpperCase()], ms: seconds * 1000 });
    if (r.error) return fail(why(r));
    return ok({ symbol: symbol.toUpperCase(), count: r.length, ticks: r.slice(-200) });
  }
);

server.tool(
  "get_book",
  "Latest Level 2 order book snapshot for a symbol (Realtime + L2 or above).",
  { symbol: z.string() },
  async ({ symbol }) => {
    const r = await collect({ channel: "book", symbols: [symbol.toUpperCase()], ms: 8000, until: (o) => o.length >= 1 });
    if (r.error) return fail(why(r));
    return r.length ? ok(r[r.length - 1]) : fail(`no book for ${symbol}`);
  }
);

server.tool(
  "get_options",
  "Sample the live option chain for an underlying with greeks (any options package). Returns the latest quote per strike seen.",
  { underlying: z.string(), seconds: z.number().min(1).max(20).default(6) },
  async ({ underlying, seconds }) => {
    const r = await collect({ channel: "options", symbols: [underlying.toUpperCase()], ms: seconds * 1000 });
    if (r.error) return fail(why(r));
    const byStrike = new Map();
    for (const o of r) byStrike.set(`${o.expiry}:${o.strike}:${o.right}`, o);
    return ok({ underlying: underlying.toUpperCase(), contracts: [...byStrike.values()].slice(0, 300) });
  }
);

server.tool(
  "list_symbols",
  "List the markets tickstream covers (futures + option underlyings). Request others via support@tick-stream.xyz.",
  {},
  async () => ok({ futures: FUTURES, options: OPTIONS, note: "Request any other symbol via support@tick-stream.xyz" })
);

const transport = new StdioServerTransport();
await server.connect(transport);
console.error("tickstream-mcp ready" + (API_KEY ? "" : " (warning: TICKSTREAM_API_KEY not set)"));
