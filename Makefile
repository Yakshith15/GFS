.PHONY: proto up down wipe logs put get ls

# Regenerate Go code from the .proto files. Rerun after any .proto change.
proto:
	protoc -I=proto \
		--go_out=proto --go_opt=paths=source_relative \
		--go-grpc_out=proto --go-grpc_opt=paths=source_relative \
		proto/*.proto

up:
	docker compose up -d --build

down:
	docker compose --profile cli down

wipe:
	docker compose --profile cli down -v

logs:
	docker compose logs -f -t $(SERVICE) | grep --line-buffered -v "INFO:"

put:
	docker compose run --rm gfs put "/data/$(or $(SRC),$(error usage: make put SRC=small.txt DST=/small.txt))" "$(or $(DST),$(error usage: make put SRC=small.txt DST=/small.txt))"

get:
	docker compose run --rm gfs get "$(or $(SRC),$(error usage: make get SRC=/small.txt DST=small.out))" "/data/$(or $(DST),$(error usage: make get SRC=/small.txt DST=small.out))"

ls:
	docker compose run --rm gfs ls
