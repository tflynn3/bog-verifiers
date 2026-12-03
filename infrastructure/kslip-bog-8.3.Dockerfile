# Build from the verifier repository root with this Dockerfile.
FROM --platform=$BUILDPLATFORM golang:1.27@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY infrastructure/kslip-v0.2.0-bog-8.3-ext4.patch /bog-8.3.patch
RUN git clone --depth 1 --branch v0.2.0 https://github.com/kslip-dev/kslip.git . \
    && test "$(git rev-parse HEAD)" = a16f4cfce3456ac58196869a72e9b4eecbd83c93 \
    && git apply /bog-8.3.patch
RUN go test ./internal/workflow -run '^TestBog83' -count=1 \
    && CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath \
        -ldflags '-s -w -X github.com/kslip-dev/kslip/cmd/controller/app.Version=v0.2.0-bog83 -X github.com/kslip-dev/kslip/cmd/controller/app.Commit=a16f4cfce3456ac58196869a72e9b4eecbd83c93' \
        -o /kslip-controller ./cmd/controller

FROM ghcr.io/kslip-dev/kslip:v0.2.0@sha256:605567cd101fa7922b96440aa5421b62ab20d8814bf7b82758f3a58c5b7ac15b
COPY --from=build /kslip-controller /kslip-controller
