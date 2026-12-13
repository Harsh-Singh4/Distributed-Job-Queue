FROM mwader/static-ffmpeg:7.1.1 AS media
FROM node:22-bookworm-slim
WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci
COPY --from=media /ffmpeg /ffprobe /usr/local/bin/
COPY src/ ./src/
COPY public/ ./public/
COPY tsconfig.json ./

RUN install -d -o node -g node /var/cache/video-queue /tmp/video-queue
ENV DATA_DIR=/tmp/video-queue
USER node
CMD ["node", "--import", "tsx", "src/worker.ts"]
