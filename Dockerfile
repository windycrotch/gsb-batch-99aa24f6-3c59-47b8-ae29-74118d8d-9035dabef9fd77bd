# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" \
    go build -trimpath -ldflags "-s -w -X main.version=$VERSION" \
    -o /out/naparnik-admin ./cmd/naparnik-admin

FROM alpine:3.23

RUN apk add --no-cache ca-certificates \
    && mkdir -m 0700 /data \
    && chown 10001:10001 /data
COPY --from=build /out/naparnik-admin /usr/local/bin/naparnik-admin
COPY LICENSE /usr/share/licenses/naparnik-admin/LICENSE
COPY --chown=10001:10001 --chmod=0600 deploy/config.docker.yaml /data/config.yaml

USER 10001:10001
WORKDIR /data
VOLUME ["/data"]
EXPOSE 47850 47851 47835

ENTRYPOINT ["/usr/local/bin/naparnik-admin"]
CMD ["-config", "/data/config.yaml", "serve"]
