# syntax=docker/dockerfile:1
# Multi-stage build: static binaries on an empty base image, running as a
# non-root user. Works with Docker Engine or Podman (both free).
# The default target is the gateway alone; the "mock" target is the mock
# provider that docker-compose.yml runs next to it.
# Go runs on the build machine and compiles for the image's platform, so an
# image for another processor type needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
ARG VERSION=dev TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/ ./cmd/modelmesh ./cmd/mockllm \
 && apk add --no-cache ca-certificates

FROM scratch AS mock
COPY --from=build /out/mockllm /usr/local/bin/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/mockllm"]

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/modelmesh /usr/local/bin/
COPY configs/ /etc/modelmesh/
USER 65532:65532
EXPOSE 8080 9090
# Healthy while /readyz answers 200. Change the URL if the config listens
# on another port or uses TLS.
HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=3 \
  CMD ["/usr/local/bin/modelmesh", "-probe", "http://127.0.0.1:8080/readyz"]
ENTRYPOINT ["/usr/local/bin/modelmesh"]
CMD ["-config", "/etc/modelmesh/compose.json"]
