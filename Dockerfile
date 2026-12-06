# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=none
ARG DATE=unknown

RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags "-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${DATE}" \
    -o /out/tinytunnel ./cmd/tinytunnel

FROM alpine:3.20

RUN apk add --no-cache ca-certificates \
 && addgroup -S -g 10001 tinytunnel \
 && adduser -S -D -H -u 10001 -G tinytunnel tinytunnel \
 && mkdir -p /data \
 && chown tinytunnel:tinytunnel /data

COPY --from=build /out/tinytunnel /usr/local/bin/tinytunnel

USER tinytunnel

EXPOSE 8080
VOLUME ["/data"]

ENV TINYTUNNEL_ADDR=:8080 \
    TINYTUNNEL_DATA_DIR=/data \
    TINYTUNNEL_LOG_FORMAT=json

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD ["tinytunnel", "health"]

ENTRYPOINT ["tinytunnel"]
CMD ["serve"]
