.PHONY: all build test fmt vet run clean

all: build

build:
	@mkdir -p bin
	go build -o bin/tessera ./kv

test:
	go test ./raft/ -run '2A' -count=1
	go test ./kv/... -count=1

fmt:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)

vet:
	go vet ./...

run: build
	./bin/tessera -addr 127.0.0.1:20160 -path /tmp/tessera

clean:
	rm -rf bin
