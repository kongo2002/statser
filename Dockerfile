FROM node:26-slim AS client

# elm uses the system trust store, unlike node which bundles its own
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# corepack is no longer bundled with recent node releases
RUN npm install -g corepack@0.37.0 && corepack enable

WORKDIR /build
COPY elm-client/package.json elm-client/pnpm-lock.yaml elm-client/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile

COPY elm-client/elm.json elm-client/index.html elm-client/vite.config.js ./
COPY elm-client/src src
RUN pnpm build


FROM erlang:29 AS server

WORKDIR /build
COPY rebar.config rebar.lock ./
RUN rebar3 as production get-deps

COPY src src
COPY include include
COPY config config
COPY --from=client /build/dist assets
RUN rebar3 as production release


# must match the debian release of the erlang build image for the bundled erts
FROM debian:trixie-slim

# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends libstdc++6 libtinfo6 \
    && rm -rf /var/lib/apt/lists/*

ENV LANG=C.UTF-8

RUN useradd --system --uid 10001 --home-dir /opt/statser statser

WORKDIR /opt/statser
COPY --from=server --chown=statser:statser /build/_build/production/rel/statser .
COPY --chown=statser:statser statser.yaml .
RUN install -d -o statser -g statser metrics

USER 10001
VOLUME /opt/statser/metrics
EXPOSE 2003 2005 8080 8125/udp

ENTRYPOINT ["/opt/statser/bin/statser", "foreground"]
