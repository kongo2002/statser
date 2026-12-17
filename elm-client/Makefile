SRCS    := $(wildcard src/* public/*) index.html vite.config.js
DEPS    := package.json pnpm-lock.yaml elm.json
TARGETS := dist/index.html

.PHONY:	all build clean rebuild

all: build

build: $(TARGETS)

$(TARGETS): $(SRCS) $(DEPS)
	pnpm install --frozen-lockfile
	pnpm build

clean:
	@rm -rf dist

rebuild: clean build
