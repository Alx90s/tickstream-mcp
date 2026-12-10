# Remote tickstream MCP server (Streamable HTTP) for mcp.tick-stream.xyz
FROM node:22-slim

WORKDIR /app
ENV NODE_ENV=production

COPY package*.json ./
RUN npm ci --omit=dev

COPY http.js index.js ./

ENV PORT=8080
EXPOSE 8080
CMD ["node", "http.js"]
