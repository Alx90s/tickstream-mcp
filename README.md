# tickstream-mcp

Live market-data tools for **Claude Code** and any MCP agent — backed by [tickstream](https://tick-stream.xyz).

## Add it (one command)

```bash
claude mcp add tickstream -- npx -y tickstream-mcp
```

Set your key in the environment so the server can authenticate:

```bash
export TICKSTREAM_API_KEY=sk_live_…
```

Cursor / Windsurf (`mcp.json`):

```json
{
  "mcpServers": {
    "tickstream": {
      "command": "npx",
      "args": ["-y", "tickstream-mcp"],
      "env": { "TICKSTREAM_API_KEY": "sk_live_…" }
    }
  }
}
```

## Tools your agent gets

| Tool | What it does |
|------|--------------|
| `get_quote` | Latest trade price for a symbol (ES, NQ, SPX…) |
| `stream_ticks` | Sample live ticks over a few seconds |
| `get_book` | Latest Level 2 order-book snapshot (Realtime + L2 or above) |
| `get_options` | Live option chain with greeks (any options package) |
| `list_symbols` | Markets covered + how to request more |

Then just ask: *"What's ES trading at, and pull a few seconds of NQ ticks."*

Point at a local gateway with `TICKSTREAM_WS_URL=ws://127.0.0.1:8787/v1/stream`.

## Remote (no install)

Claude custom connector, Streamable HTTP: `https://mcp.tick-stream.xyz/<YOUR_API_KEY>/mcp`

## Links

- **MCP setup guide** — https://tick-stream.xyz/mcp
- **API reference** — https://tick-stream.xyz/docs
- **Pricing and plans** (free tier: 15-minute-delayed data, no payment information) — https://tick-stream.xyz/pricing
- **Free GEX levels** — https://tick-stream.xyz/free-gex-levels-realtime

Built by [tickstream](https://tick-stream.xyz) — CME futures, options chains,
Greeks and dealer gamma over one API.
