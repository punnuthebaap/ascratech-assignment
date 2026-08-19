# syntax=docker/dockerfile:1

# --- Build stage -------------------------------------------------------------
# A multi-stage build keeps the Go toolchain (~800MB) out of the shipped image.
FROM golang:1.26-alpine AS build

WORKDIR /src

# Dependencies are copied and downloaded BEFORE the source. Docker caches this
# layer on go.mod/go.sum alone, so editing application code does not re-download
# the module graph on every build.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# CGO_ENABLED=0 produces a static binary with no libc dependency, which is what
# allows the final stage to be a distroless/scratch-style image.
# -trimpath strips local filesystem paths from the binary, so build-host
# directory names cannot leak through a panic trace.
# -s -w drop the symbol table and DWARF data, cutting binary size substantially.
ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
        -trimpath \
        -ldflags="-s -w -X main.version=${VERSION}" \
        -o /out/api ./cmd/api

# --- Runtime stage -----------------------------------------------------------
# Alpine rather than scratch: it provides CA certificates (needed the moment a
# real enrichment provider is called over TLS) and a shell for incident triage,
# at a cost of only a few megabytes.
FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata && \
    # Run as a non-root user. A container process running as root that is
    # compromised has a far larger blast radius, and nothing here needs
    # privileges.
    adduser -D -u 10001 -g '' appuser

COPY --from=build /out/api /usr/local/bin/api

USER appuser

EXPOSE 8080 9090

# No shell wrapper: exec form makes the binary PID 1, so it receives SIGTERM
# directly from the orchestrator. With a shell wrapper the signal goes to the
# shell and the graceful-shutdown path never runs, which turns every deploy into
# a burst of dropped requests.
ENTRYPOINT ["/usr/local/bin/api"]
