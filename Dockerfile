# syntax=docker/dockerfile:1

# Builder stage: compiles the minispanner binary. golang:1.24 matches the
# `go 1.24.7` in go.mod, so no toolchain download happens at build time.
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

# The runtime stage's distroless/static-debian12 base has no shell and no
# coreutils, so a /data directory for the nonroot runtime user can't be
# created or chowned there with a RUN step. It is created empty here, in the
# builder stage (which does have a shell), and copied into the runtime stage
# below with COPY --chown, which needs no shell on either side.
RUN mkdir -p /out/data

# Runtime stage: a minimal, non-root image with just the binary and the
# files it reads from disk at startup. distroless/static is enough because
# the binary is CGO_ENABLED=0 and needs no libc.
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
# report/latest.json is read from disk per request by the dashboard, so it
# is copied to the path main.go's -report flag defaults to (relative to the
# /app working directory).
COPY report/latest.json /app/report/latest.json

# /data holds each node's Raft state file (see the -data-dir flag in CMD).
# It is owned by nonroot because /app is root-owned and the process runs as
# nonroot, so persistence cannot write there.
COPY --from=builder --chown=nonroot:nonroot /out/data /data

# Matches the Go server's default listen address (main.go's -addr flag
# defaults to ":8080") and fly.toml's internal_port.
EXPOSE 8080

USER nonroot:nonroot

ENTRYPOINT ["/app/minispanner"]
# CMD supplies default flags to ENTRYPOINT's exec form (Docker appends CMD's
# args when ENTRYPOINT is exec-form); passing -data-dir here, rather than
# hardcoding /data as main.go's own flag default, keeps `go run
# ./cmd/minispanner` from the repo root (and every existing test) writing to
# the working directory as before, while the deployed container always gets
# the chowned, writable directory above. `docker run ... -data-dir=/other`
# still overrides it.
CMD ["-data-dir=/data"]
