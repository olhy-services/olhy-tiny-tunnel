SHELL := /bin/bash

BINARY   := tinytunnel
BIN_DIR  := bin
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT   ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE     ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS  := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)
GOFILES  := $(shell find . -name '*.go' -not -path './vendor/*')
IMAGE    ?= olhy-tinytunnel:$(VERSION)

.PHONY: all build run test test-race vet fmt fmt-check lint cover tidy clean docker-build docker-run help

all: build

build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) ./cmd/tinytunnel

run: build
	./$(BIN_DIR)/$(BINARY) serve

test:
	go test ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w $(GOFILES)

fmt-check:
	@out="$$(gofmt -l $(GOFILES))"; \
	if [ -n "$$out" ]; then echo "gofmt needed in:"; echo "$$out"; exit 1; fi

lint: fmt-check vet

cover:
	go test -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

tidy:
	go mod tidy

clean:
	rm -rf $(BIN_DIR) coverage.out

docker-build:
	docker build --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) --build-arg DATE=$(DATE) -t $(IMAGE) .

docker-run: docker-build
	docker run --rm -p 8080:8080 -v tt-data:/data $(IMAGE)

help:
	@grep -E '^[a-zA-Z_-]+:' Makefile | cut -d: -f1 | sort -u
