# ─────────────────────────────────────────────────────────────────────────────
# Stage 1 — Builder
#   Compiles a statically-linked binary so the runtime image needs no Go toolchain.
# ─────────────────────────────────────────────────────────────────────────────
FROM golang:1.25-alpine AS builder

# git  — some go modules resolve via VCS at build time
# ca-certificates — needed for go mod download over HTTPS
RUN apk add --no-cache git ca-certificates

WORKDIR /build

# Download dependencies in a separate layer so they are cached
# independently of source-code changes.
COPY go.mod go.sum ./
RUN go mod download && go mod verify

# Copy the full source tree (respects .dockerignore)
COPY . .

# Build a stripped, statically-linked binary.
#   CGO_ENABLED=0  → no libc dependency; runs in Alpine or scratch
#   -trimpath      → remove host path info from the binary
#   -ldflags "-w -s" → strip DWARF debug info and symbol table (~30% smaller)
RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-w -s" \
    -o /app/geonera-ch-sync \
    .

# ─────────────────────────────────────────────────────────────────────────────
# Stage 2 — Runtime
#   Minimal Alpine image: only the binary.
# ─────────────────────────────────────────────────────────────────────────────
FROM alpine:3.21

# ca-certificates — for outbound HTTPS to Cloudflare R2
# tzdata          — ensures time.LoadLocation("UTC") resolves correctly
RUN apk add --no-cache ca-certificates tzdata && \
    addgroup -S geonera && \
    adduser  -S -G geonera -h /app -s /sbin/nologin geonera

WORKDIR /app

COPY --from=builder /app/geonera-ch-sync ./geonera-ch-sync

USER geonera

ENV TZ=UTC

ENTRYPOINT ["/app/geonera-ch-sync"]
