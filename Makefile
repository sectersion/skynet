DATABASE_URL ?= postgres://skynet:skynet@127.0.0.1:5432/skynet?sslmode=disable
SKYNET_ADDR ?= 127.0.0.1:8080
SKYNET_INGEST_URL ?= http://127.0.0.1:8080

.PHONY: build test vet migrate serve worker clean

build:
	go build -o bin/skynetd ./cmd/skynetd

test:
	go test ./...

vet:
	go vet ./...

migrate: build
	./bin/skynetd migrate

serve: build
	./bin/skynetd serve

worker: build
	./bin/skynetd worker

clean:
	rm -rf bin
