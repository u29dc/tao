BLOOD ?= $(if $(wildcard .local/bin/blood),.local/bin/blood,blood)
SOURCES := $(wildcard src/*.blood) package.blood
BIN := build/tao
.PHONY: all bootstrap check test asan verify
ifeq ($(shell uname -s),Darwin)
WATCH := build/tao-watch
POPPLER ?= $(firstword $(wildcard /opt/homebrew/opt/poppler /usr/local/opt/poppler))
ifneq ($(POPPLER),)
PAGES := build/tao-pages
endif
endif
all: $(BIN) $(PAGES) $(WATCH)
build/tao-watch: native/watch.c Makefile
	mkdir -p build
	xcrun clang -std=c11 -Os -Wall -Wextra -Werror -framework CoreServices -framework CoreFoundation $< -o $@.next
	strip -x $@.next && codesign --force --sign - $@.next
	mv $@.next $@
build/tao-pages: native/pages.mm Makefile
	mkdir -p build
	xcrun clang++ -std=c++17 -Os -fobjc-arc -Wall -Wextra -Werror -Wl,-dead_strip -isystem $(POPPLER)/include/poppler/cpp -L$(POPPLER)/lib -lpoppler-cpp -framework Foundation -framework CoreGraphics -framework Vision -framework ImageIO $< -o $@.next
	strip -x $@.next && codesign --force --sign - $@.next
	mv $@.next $@
bootstrap:
	./scripts/bootstrap.sh
check:
	$(BLOOD) check --all-errors
	$(BLOOD) lint
$(BIN): $(SOURCES) Makefile
	mkdir -p build
	$(BLOOD) build --release --opt z --lto full -o $@.next
	if [ "$$(uname -s)" = Darwin ]; then strip $@.next && codesign --force --sign - $@.next; fi
	mv $@.next $@
test: check all
	$(BLOOD) test --release
	python3 -B -m unittest discover -s tests
asan:
	$(BLOOD) test --release --asan

verify: test
	$(BLOOD) test --guard
	$(BLOOD) test --release --asan
	$(BLOOD) test --release --ubsan
	ruff check scripts tests
	ruff format --check scripts tests
	shellcheck tao scripts/bootstrap.sh
ifeq ($(shell uname -s),Darwin)
	for file in $(BIN) $(WATCH) $(PAGES); do codesign --verify --strict "$$file" || exit 1; done
endif
