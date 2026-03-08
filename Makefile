.PHONY: build build-import run clean tidy test

MODULE := github.com/yutiansut/alpha-market-service
BINARY := bin/mdgateway
IMPORT_BINARY := bin/mdimport

build:
	go build -o $(BINARY) ./cmd/mdgateway

build-import:
	go build -o $(IMPORT_BINARY) ./cmd/mdimport

build-all: build build-import

run: build
	./$(BINARY) -config config/example.toml

tidy:
	go mod tidy

test:
	go test ./pkg/... -v -count=1

clean:
	rm -rf bin/ data/
