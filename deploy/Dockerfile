# Multi-stage build producing one image with the control-plane server, the
# fleet worker, and the solo binary — plus the built dashboard. Select which to
# run via the command: `server`, `worker`, or `marathon` (solo).

# 1. Build the React dashboard.
FROM node:22-alpine AS web
WORKDIR /web
COPY web/package.json web/package-lock.json* ./
RUN npm install
COPY web/ ./
RUN npm run build

# 2. Build the Go binaries.
FROM golang:1.26-alpine AS build
WORKDIR /src
RUN apk add --no-cache git
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/server ./cmd/server \
 && CGO_ENABLED=0 go build -o /out/worker ./cmd/worker \
 && CGO_ENABLED=0 go build -o /out/marathon ./cmd/marathon

# 3. Final image.
FROM alpine:3.20
RUN adduser -D -u 10001 marathon
COPY --from=build /out/server /out/worker /out/marathon /usr/local/bin/
COPY --from=web /web/dist /app/web/dist
COPY configs /app/configs
WORKDIR /app
USER marathon
EXPOSE 8000
# Solo mode by default; the control plane serves the dashboard at /app.
CMD ["marathon"]
