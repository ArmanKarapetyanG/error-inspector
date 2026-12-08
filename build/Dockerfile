FROM node:26-alpine AS frontend
WORKDIR /src
COPY webui/frontend/package.json webui/frontend/package-lock.json ./
RUN npm ci
COPY webui/frontend/index.html webui/frontend/vite.config.ts webui/frontend/tsconfig.json webui/frontend/tailwind.config.js webui/frontend/postcss.config.js ./
COPY webui/frontend/src ./src
RUN npm run build

FROM golang:1.26.11-alpine AS backend
RUN mkdir /user && \
    printf 'inspector:x:10001:10001:inspector:/:\n' > /user/passwd && \
    printf 'inspector:x:10001:\n' > /user/group
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /app/error-inspector ./cmd/inspector && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /app/migrator ./cmd/migrator && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /app/seed ./cmd/seed

FROM scratch
WORKDIR /
COPY --from=backend /user/group /user/passwd /etc/
COPY --from=backend /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=backend /usr/local/go/lib/time/zoneinfo.zip /usr/share/zoneinfo.zip
ENV ZONEINFO=/usr/share/zoneinfo.zip
COPY --from=backend /app /app
COPY --from=frontend /src/dist /app/web
COPY config/local.yaml /app/config/config.yaml
ENV CONFIG_PATH=/app/config/config.yaml MIGRATOR_CONFIG_PATH=/app/config/config.yaml
USER inspector
EXPOSE 8082 9202
ENTRYPOINT ["/app/error-inspector"]
