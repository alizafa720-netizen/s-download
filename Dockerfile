# --- bgutil PO-token provider server build (pinned, owner-approved) ---
# Version MUST match the pip plugin in requirements.txt.
FROM node:22-bookworm-slim AS potbuild
ARG BGUTIL_VERSION=2.0.2
RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates python3 make g++ \
    && rm -rf /var/lib/apt/lists/*
RUN git clone --single-branch --branch ${BGUTIL_VERSION} --depth 1 \
        https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /bgutil
WORKDIR /bgutil/server
RUN npm ci --no-audit --no-fund && npx tsc \
    && npm prune --omit=dev --no-audit --no-fund

FROM node:22-bookworm-slim AS nodebin

FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Node.js 22 runtime: yt-dlp JS runtime + runs the PO-token provider.
COPY --from=nodebin /usr/local/bin/node /usr/local/bin/node
# Built PO-token provider (server only; binds 127.0.0.1:4416 by default).
COPY --from=potbuild /bgutil/server/build /opt/bgutil/build
COPY --from=potbuild /bgutil/server/node_modules /opt/bgutil/node_modules
COPY --from=potbuild /bgutil/server/package.json /opt/bgutil/package.json

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py start.sh ./
COPY public ./public
RUN chmod +x start.sh

ENV PORT=8080
ENV POT_BASE_URL=http://127.0.0.1:4416
ENV POT_SERVER_CMD="node /opt/bgutil/build/main.js --host 127.0.0.1 --port 4416"
EXPOSE 8080
CMD ["./start.sh"]
