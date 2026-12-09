.PHONY: up down seed seed-small test explain bench bench-write bench-read logs reset

up:            ## start db + migrations + API on :8000
	docker compose up -d --build --wait api

down:
	docker compose down

reset:         ## drop all data (volume)
	docker compose down -v

seed:          ## 50M events, 5,000 tenants, 180 days
	docker compose --profile tools run --build --rm seed $(ARGS)

seed-small:    ## 1M events, for a quick look
	docker compose --profile tools run --build --rm seed --events 1000000 --tenants 500 --reset

test:
	docker compose --profile tools run --build --rm test

explain:       ## query plans for the hot read paths
	docker compose exec -T db psql -U usage -d usage < bench/explain.sql

bench:         ## mixed read + write load (override WRITE_RPS, BATCH, READ_RPS, DURATION, NAME)
	docker compose --profile tools run --rm \
	  -e WRITE_RPS=$${WRITE_RPS:-200} -e BATCH=$${BATCH:-100} -e READ_RPS=$${READ_RPS:-300} \
	  -e DURATION=$${DURATION:-60s} -e NAME=$${NAME:-mixed} \
	  k6 run --quiet /bench/k6/load.js

logs:
	docker compose logs -f api
