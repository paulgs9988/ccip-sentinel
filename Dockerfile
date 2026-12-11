FROM golang:1.26.12-alpine3.25 AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown
RUN CGO_ENABLED=0 go build -trimpath \
    -ldflags "-s -w -X github.com/paulgs9988/ccip-sentinel/internal/buildinfo.version=${VERSION} -X github.com/paulgs9988/ccip-sentinel/internal/buildinfo.commit=${COMMIT} -X github.com/paulgs9988/ccip-sentinel/internal/buildinfo.date=${BUILD_DATE}" \
    -o /out/sentinel ./cmd/sentinel

FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /out/sentinel /sentinel
USER 65532:65532
ENTRYPOINT ["/sentinel"]
