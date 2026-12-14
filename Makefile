BINARY := bin/xplane
IMAGE ?= ghcr.io/liu-cong/xplane:v0.1.0

.PHONY: all build test test-race vet fmt fmt-check check docker clean

all: check build

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(BINARY) ./cmd/xplane

test:
	go test -count=1 ./...

test-race:
	go test -race -count=1 -v ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

fmt-check:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted Go files:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

check: fmt-check vet test-race

docker:
	docker build -t $(IMAGE) .

clean:
	rm -rf bin/ coverage.out coverage.html
