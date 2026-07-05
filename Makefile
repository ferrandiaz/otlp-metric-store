.PHONY: build run test test-integration test-all fmt vet lint tidy clean up down smoke

build:
	go build ./...

run:
	go run ./cmd/server

test:
	go test -race -count=1 ./...

test-integration:
	go test -tags integration -count=1 -v ./...

test-all: test test-integration

fmt:
	go fmt ./...

vet:
	go vet ./...

lint: vet
	@if command -v staticcheck >/dev/null 2>&1; then \
		staticcheck ./...; \
	else \
		echo "staticcheck not installed, skipping (go install honnef.co/go/tools/cmd/staticcheck@latest)"; \
	fi

tidy:
	go mod tidy

clean:
	go clean ./...

up:
	docker compose up --build -d

down:
	docker compose down -v

# Send smoke-test metrics (multiple services and series) to a running stack
# (make up first).
smoke:
	go run ./cmd/sendmetrics
