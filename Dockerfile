# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG VERSION=dev
ARG COMMIT=""
ARG DATE=""

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath \
    -ldflags "-s -w -X github.com/stellar-optics/stellar-prism/internal/cli.Version=${VERSION} -X github.com/stellar-optics/stellar-prism/internal/cli.Commit=${COMMIT} -X github.com/stellar-optics/stellar-prism/internal/cli.Date=${DATE}" \
    -o /out/prism ./cmd/prism

FROM gcr.io/distroless/static-debian12:nonroot

LABEL org.opencontainers.image.title="prism" \
      org.opencontainers.image.description="Tail, filter and decode live Stellar and Soroban data" \
      org.opencontainers.image.source="https://github.com/stellar-optics/stellar-prism" \
      org.opencontainers.image.licenses="Apache-2.0"

COPY --from=builder /out/prism /usr/local/bin/prism

USER 65532:65532

EXPOSE 8080 9090

ENTRYPOINT ["/usr/local/bin/prism"]
