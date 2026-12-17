SRCS    := $(wildcard src/*)
DEPS    := package.json pnpm-lock.yaml elm.json
TARGETS := dist/app.js

.PHONY:	all build clean rebuild

all: build

build: $(TARGETS)

$(TARGETS): $(SRCS) $(DEPS)
	pnpm install --frozen-lockfile
	pnpm build

clean:
	@rm -f $(TARGETS)

rebuild: clean build
