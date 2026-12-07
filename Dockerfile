# syntax=docker/dockerfile:1

# Builder stage: compiles the minispanner binary.
#
# The task brief suggests golang:1.23 as the builder base, but this repo's
# go.mod declares `go 1.24.7` (go.mod is the source of truth for the module's
# minimum toolchain). Building this module with a golang:1.23 image would
# either fail outright or force an implicit toolchain download at build time,
# which defeats the point of pinning a builder image. golang:1.24 is used
# instead so the builder's Go toolchain already satisfies go.mod without any
# extra download.
FROM golang:1.24-bookworm AS builder

WORKDIR /src

# Copy go.mod/go.sum first so `go mod download` is cached independently of
# source changes. This repo currently has no go.sum (no external
# dependencies - see go.mod), so this is a no-op today but costs nothing and
# keeps the Dockerfile correct if a dependency is ever added.
COPY go.mod ./
RUN go mod download

# Copy the rest of the source and build a static binary.
COPY . .

# CGO_ENABLED=0 produces a statically linked binary with no libc dependency,
# which is what lets the runtime stage below be distroless/static instead of
# needing a full base image with a C runtime.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
    -o /out/minispanner ./cmd/minispanner

# Runtime stage: a minimal, non-root image with just the binary and the
# files it reads from disk at startup.
#
# distroless/static is used (not distroless/base, which the brief mentions
# as an alternative): the binary is CGO_ENABLED=0 and has no need of libc,
# and static is the smaller, more minimal of the two distroless images for a
# pure static Go binary.
FROM gcr.io/distroless/static-debian12:nonroot AS runtime

WORKDIR /app

# The binary.
COPY --from=builder /out/minispanner /app/minispanner

# internal/dashboard/static (index.html/app.js/styles.css) is already
# go:embed-ed into the binary at build time (see
# internal/dashboard/server.go's //go:embed static directive), so it does
# NOT need to be copied into the runtime image separately - embedding is
# exactly what makes the dashboard's static assets independent of the
# container's filesystem layout.
#
# report/latest.json DOES need to be present on disk at runtime: Task 16's
# dashboard reads it from disk per request (os.ReadFile), by design, so it
# always reflects the most recently committed report rather than a
# build-time snapshot baked into the binary. main.go's default -report flag
# value ("report/latest.json") is a path relative to the process's working
# directory, so it is copied here to that same relative path under /app -
# the same assumption that holds for `go run ./cmd/minispanner` from the
# repo root in local/dev use.
COPY report/latest.json /app/report/latest.json

# Matches the Go server's default listen address (main.go's -addr flag
# defaults to ":8080") and fly.toml's internal_port.
EXPOSE 8080

USER nonroot:nonroot

ENTRYPOINT ["/app/minispanner"]
