BLOOD ?= blood
PYTHON ?= python3
PREFIX ?= $(HOME)/.local

.PHONY: all build check check-mount install

all: build

build:
	cd blood && $(BLOOD) build --release -o ghfs

check: build
	cd blood && $(BLOOD) check && $(BLOOD) lint && $(BLOOD) test --release
	$(PYTHON) -B blood/tests/cache.py
	$(PYTHON) -B blood/tests/remote.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/filenames.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/ranges.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/refs.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/system.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/conserve.py --binary blood/ghfs

# Uses a private temporary directory and a loopback origin on each platform.
check-mount: build
	$(PYTHON) -B blood/tests/mount.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/ranges.py --binary blood/ghfs --mount
	$(PYTHON) -B blood/tests/refs.py --binary blood/ghfs --mount
	$(PYTHON) -B blood/tests/scan.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/ignore.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/codec.py --binary blood/ghfs
	$(PYTHON) -B blood/tests/conserve.py --binary blood/ghfs --mount
ifeq ($(shell uname -s),Linux)
	$(PYTHON) -B blood/tests/filenames.py --binary blood/ghfs --mount
	$(PYTHON) -B blood/tests/http_pool.py --binary blood/ghfs
endif

install: build
	install -d "$(DESTDIR)$(PREFIX)/bin"
	install -m 0755 blood/ghfs "$(DESTDIR)$(PREFIX)/bin/ghfs"
