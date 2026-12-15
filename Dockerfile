# manteion image. Build from the repository root:
#   docker build -t manteion:dev .
# The build stage runs on the build host's platform and cross-compiles for
# the target. atropos-go and the other modules come from go.mod; a vendor/
# directory in the context is used instead when present.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS builder
ARG TARGETOS=linux
ARG TARGETARCH=amd64

WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    GOOS=${TARGETOS} GOARCH=${TARGETARCH} CGO_ENABLED=0 \
    go build -ldflags="-s -w" -o /manteion ./cmd/manteion

# Runtime stage
FROM alpine:3.21

RUN apk --no-cache add ca-certificates \
    && adduser -D -u 1000 manteion \
    && mkdir -p /var/cache/manteion \
    && chown manteion:manteion /var/cache/manteion

USER manteion
WORKDIR /home/manteion

COPY --from=builder /manteion /usr/local/bin/manteion

EXPOSE 8080

ENTRYPOINT ["manteion"]
