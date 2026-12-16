# --- bgutil PO-token provider server build (pinned, owner-approved) ---
# Version MUST match the pip plugin in requirements.txt.
# NOTE: max 2 build stages (SnapDeploy free Small limit).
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

FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates curl xz-utils \
    && rm -rf /var/lib/apt/lists/*

# Node.js 22 runtime: yt-dlp JS runtime + runs the PO-token provider.
# Installed from the official pinned tarball (no extra build stage),
# checksum-verified, arch-aware (amd64/arm64).
ARG NODE_VERSION=22.14.0
RUN set -eu; \
    arch="$(dpkg --print-architecture)"; \
    case "$arch" in \
        amd64) node_arch="x64"; \
            node_sha256="69b09dba5c8dcb05c4e4273a4340db1005abeafe3927efda2bc5b249e80437ec" ;; \
        arm64) node_arch="arm64"; \
            node_sha256="08bfbf538bad0e8cbb0269f0173cca28d705874a67a22f60b57d99dc99e30050" ;; \
        *) echo "Unsupported architecture: $arch" >&2; exit 1 ;; \
    esac; \
    tarball="node-v${NODE_VERSION}-linux-${node_arch}.tar.xz"; \
    curl -fsSLO "https://nodejs.org/dist/v${NODE_VERSION}/${tarball}"; \
    echo "${node_sha256}  ${tarball}" | sha256sum -c -; \
    tar -xJf "${tarball}" --strip-components=2 -C /usr/local/bin \
        "node-v${NODE_VERSION}-linux-${node_arch}/bin/node"; \
    rm -f "${tarball}"; \
    node --version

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
