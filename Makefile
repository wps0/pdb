CARGO ?= cargo
DOCKER_IMAGE ?= isbd-mimuw-db:latest

.PHONY: all test clean docker

all:
	$(CARGO) build --release --locked

test:
	$(CARGO) test --locked

clean:
	$(CARGO) clean

docker:
	docker build -t $(DOCKER_IMAGE) .