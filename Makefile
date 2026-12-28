.PHONY: build test race vet
build:
	mkdir -p bin
	CGO_ENABLED=0 go build -buildvcs=false -trimpath -ldflags='-s -w' -o bin/db-gateway ./cmd/db-gateway
test:
	go test -count=1 -v ./...
race:
	go test -race -count=1 ./...
vet:
	go vet ./...
