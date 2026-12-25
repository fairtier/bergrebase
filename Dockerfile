############################
# STEP 0 Go toolchain
############################
# Written literally in the builder FROM below, not held in an ARG: Dependabot's
# docker ecosystem cannot bump a version interpolated from a build argument,
# and with the literal tag it proposes the newest Go release.
# Go 1.27.5, the current stable patch release. Keep it equal to
# `toolchain go1.27.5` in go.mod: Dependabot's gomod ecosystem does not bump
# `go`/`toolchain` on its own, so finish a Dependabot bump of this FROM by
# raising the toolchain line in the same PR (CI resolves its toolchain from
# go.mod; its Lint job fails until the two match). The `go 1.27.0` directive
# stays the minimum language version. When the bump crosses a minor, the
# "Go 1.27" in README.md and CLAUDE.md moves too.

############################
# STEP 1 build the binary
############################
# Runs on the build platform: CGO is off, so Go cross-compiles for the target
# and no emulation is needed.
FROM --platform=$BUILDPLATFORM golang:1.27.5-trixie AS builder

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
