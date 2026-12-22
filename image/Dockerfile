FROM oven/bun:1-slim AS builder
WORKDIR /build
COPY packages/relay/src/ /build/packages/relay/src/
COPY .cloner-image/package.json .cloner-image/server.ts /build/
RUN bun install --production
RUN bun build /build/server.ts --target=bun --outfile=/build/dist/server.js

FROM oven/bun:1-slim
WORKDIR /app
COPY --from=builder /build/dist/server.js /app/server.js
ENV PORT=8080
EXPOSE 8080
CMD ["bun", "/app/server.js"]
