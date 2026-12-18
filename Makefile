.PHONY: help build test docker-build up down clean topics summary generate check topology logs

P ?= eos
G ?= exactly_once

help:
	@go run ./cmd/app -describe

build:
	go build ./...

test:
	go test ./...

docker-build:
	docker compose build app

up:
	docker compose up -d --wait

down:
	docker compose down

clean:
	docker compose --profile app down -v

topics:
	docker compose run --rm tools create-topics.sh $(P)

summary:
	docker compose run --rm tools generate.sh --summary

generate:
	docker compose run --rm tools generate.sh

check:
	docker compose run --rm tools check.sh $(P)

topology:
	OUTPUT_PREFIX=$(P) GUARANTEE=$(G) go run ./cmd/app -describe | tee results/$(P)/topology.txt

logs:
	docker compose logs app
