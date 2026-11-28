.PHONY: kafka topic api worker delivery aggregation check smoke

kafka:
	sh scripts/kafka.sh

topic:
	sh scripts/topics.sh

api:
	go run ./cmd/engine-api

worker:
	go run ./cmd/engine-worker

delivery:
	go run ./cmd/engine-delivery

aggregation:
	go run ./cmd/engine-aggregation

check:
	go test -race ./...
	go vet ./...
	npm run build --prefix web

smoke:
	go build -o .local/bin/ ./cmd/...
	python3 tests/smoke.py
