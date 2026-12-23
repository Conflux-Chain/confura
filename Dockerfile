FROM golang:1.26.11-alpine AS builder
WORKDIR /build
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /confura .

FROM alpine:3.23
RUN apk --no-cache add ca-certificates
COPY --from=builder /confura /confura
COPY config/config.yml /config.yml
ENTRYPOINT ["/confura"]
CMD ["--help"]
