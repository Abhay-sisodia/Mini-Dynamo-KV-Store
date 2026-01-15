SHELL := /bin/sh

.PHONY: up down test bench chaos

up:
	docker compose -f deploy/docker-compose.yml up -d

down:
	docker compose -f deploy/docker-compose.yml down

test:
	go test ./...

bench:
	@echo "bench target: add k6 scripts and compose wiring"

chaos:
	@echo "chaos target: add toxiproxy and node kill scripts"