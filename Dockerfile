############################
# STEP 0 build arguments
############################
# Go 1.26.11 — the first 1.26 patch release with the net/http fix for
# GO-2026-6859 (MaxBytesReader header race). Matches the `toolchain go1.26.11`
# in go.mod — move the two together (CI resolves its toolchain from go.mod;
# this pin is the only hand-maintained copy). The `go 1.26.0` directive stays
# the minimum language version.
ARG GO_VERSION=1.26.12
ARG BASE_VARIANT=trixie

############################
# STEP 1 build the binary
############################
# Runs on the build platform: CGO is off, so Go cross-compiles for the target
# and no emulation is needed.
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-${BASE_VARIANT} AS builder

LABEL org.opencontainers.image.title="bergrebase"
LABEL org.opencontainers.image.source="https://github.com/fairtier/bergrebase"
LABEL org.opencontainers.image.licenses="Apache-2.0"

WORKDIR /app

ENV GOOS=linux \
    CGO_ENABLED=0 \
    GOAMD64=v3
ARG TARGETARCH

COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOARCH=${TARGETARCH} go build -o /out/bergrb ./cmd/bergrb

############################
# STEP 2 distroless static
############################
FROM gcr.io/distroless/static:nonroot

COPY --from=builder /out/bergrb /bin/bergrb

USER nonroot:nonroot

ENTRYPOINT ["/bin/bergrb"]
