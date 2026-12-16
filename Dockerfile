FROM node:22-slim AS nodebin

FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Node.js >=22 runtime (yt-dlp JS runtime; also runs the optional
# PO-token provider server when it is added).
COPY --from=nodebin /usr/local/bin/node /usr/local/bin/node

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py start.sh ./
COPY public ./public
RUN chmod +x start.sh

ENV PORT=8080
ENV POT_BASE_URL=http://127.0.0.1:4416
EXPOSE 8080
CMD ["./start.sh"]
