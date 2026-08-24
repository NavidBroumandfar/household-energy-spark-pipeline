SHELL := /bin/sh

.PHONY: check-env build test up ingest transform deliver verify pipeline status logs down reset

check-env:
	@test -f .env || (echo "Missing .env. Run: cp .env.example .env" && exit 1)

build: check-env
	docker compose build ingest transform deliver verify unit-test spark-test

test: check-env
	docker compose build unit-test spark-test
	docker compose run --rm unit-test
	docker compose run --rm spark-test

up: check-env
	docker compose up -d db

ingest: up
	docker compose run --rm ingest

transform: up
	docker compose run --rm transform

deliver: up
	docker compose run --rm deliver

verify: up
	docker compose run --rm verify

pipeline: build ingest transform deliver verify

status: check-env
	docker compose ps
	docker compose run --rm verify

logs: check-env
	docker compose logs --tail=200

down: check-env
	docker compose down --remove-orphans

reset: check-env
	@echo "Deleting the project database volume and generated delivery files."
	docker compose down --volumes --remove-orphans
	rm -rf ./output/deliveries
	rm -f ./output/LATEST
