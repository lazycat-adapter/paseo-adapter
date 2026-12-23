ARG SOURCE_VERSION

FROM oven/bun:1-slim AS relay-builder
WORKDIR /build
COPY packages/relay/src/ /build/packages/relay/src/
COPY .cloner-image/package.json .cloner-image/relay.ts .cloner-image/gateway.ts /build/
RUN bun install --production
RUN bun build /build/gateway.ts --target=node --outfile=/build/dist/gateway.mjs

FROM ghcr.io/getpaseo/paseo:${SOURCE_VERSION}
ARG SOURCE_VERSION
ENV PASEO_VERSION=${SOURCE_VERSION}
COPY --from=relay-builder /build/dist/gateway.mjs /opt/paseo-lazycat/gateway.mjs
COPY .cloner-image/relay-ui.html /opt/paseo-lazycat/relay-ui.html
COPY .cloner-image/entrypoint.sh /usr/local/bin/paseo-lazycat-entrypoint
RUN chmod 755 /usr/local/bin/paseo-lazycat-entrypoint /opt/paseo-lazycat/gateway.mjs \
  && chmod 644 /opt/paseo-lazycat/relay-ui.html
EXPOSE 6768
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/paseo-lazycat-entrypoint"]
