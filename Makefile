# Native helpers and the Rust process ship as a single versioned unit.
SOURCES := $(shell find src -type f) Cargo.toml Cargo.lock
POPPLER ?= $(firstword $(wildcard /opt/homebrew/opt/poppler /usr/local/opt/poppler))
RUFF := uvx ruff@0.17.8
BUN := bun
ifneq ($(wildcard $(HOME)/.bunfig.toml),)
BUN += --config="$(HOME)/.bunfig.toml"
else
FMT_DEFAULTS := --print-width=200 --prose-wrap=never
endif
BUN_FMT := $(BUN) fmt --no-script $(FMT_DEFAULTS)
BIN := build/tao build/tao-watch build/tao-pages
SIGN = codesign --force --sign - $@.next && codesign --verify --strict $@.next && mv $@.next $@
.PHONY: all check test verify format format-check lint types test-release audit verify-all clean
all: $(BIN)

build:
	mkdir -p $@

build/tao: $(SOURCES) Makefile | build
	cargo build --workspace --locked --release --target-dir target
	cp target/release/tao $@.next
	$(SIGN)

build/tao-watch: native/watch.c Makefile | build
	xcrun clang -std=c11 -Os -Wall -Wextra -Werror -framework CoreServices -framework CoreFoundation $< -o $@.next
	strip -x $@.next
	$(SIGN)

build/tao-pages: native/pages.mm native/vision_pool.hpp Makefile | build
	@test -d "$(POPPLER)/include/poppler/cpp" || { echo 'Set POPPLER to the Homebrew Poppler prefix.' >&2; exit 1; }
	xcrun clang++ -std=c++17 -O2 -fobjc-arc -Wall -Wextra -Werror -Wl,-dead_strip \
	    -isystem "$(POPPLER)/include/poppler/cpp" -L"$(POPPLER)/lib" -lpoppler-cpp \
	    -framework Foundation -framework CoreGraphics -framework Vision -framework ImageIO $< -o $@.next
	strip -x $@.next
	$(SIGN)

format:
	$(BUN_FMT) .
	cargo fmt --all
	$(RUFF) format scripts tests

format-check:
	$(BUN_FMT) --check .
	cargo fmt --all --check
	$(RUFF) format --check scripts tests

lint:
	$(BUN) lint --no-script --ignore-path=.gitignore --no-error-on-unmatched-pattern .
	cargo clippy --workspace --locked --all-targets --all-features -- -D warnings
	$(RUFF) check scripts tests
	shellcheck tao scripts/*.sh

types:
	cargo check --workspace --locked --all-targets --all-features

check: format-check lint types

test: all
	TAO_PAGES="$(CURDIR)/build/tao-pages" cargo test --workspace --locked
	PYTHONDONTWRITEBYTECODE=1 uv run --python 3.15 -m unittest discover -s tests

test-release: all
	TAO_PAGES="$(CURDIR)/build/tao-pages" cargo test --workspace --locked --release

audit:
	cargo audit

verify: check test
	for file in $(BIN); do codesign --verify --strict "$$file" || exit 1; done

verify-all: verify test-release audit
	@echo "Tao verified. CLI, page extractor and watcher are in build/."

# Restrict cleanup to the checkout. Leave installed binaries and indexes alone.
clean:
	@test ! -L target && test ! -L build && test ! -L .ruff_cache
	cargo clean --target-dir target
	rm -f $(BIN) $(addsuffix .next,$(BIN))
	rm -rf .ruff_cache
