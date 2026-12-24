CC ?= gcc
CFLAGS ?= -O2 -fPIC -Wall -Wextra
LDFLAGS ?= -shared -Wl,-z,nodelete -lpthread

SQLITE_YEAR ?= 2024
SQLITE_VERSION ?= 3450100
SQLITE_DIR := build/sqlite-amalgamation-$(SQLITE_VERSION)
SQLITE_ZIP := build/sqlite-amalgamation-$(SQLITE_VERSION).zip

.PHONY: all fetch-sqlite test test-smoke test-classic test-vfs-features bench-sim snapshot clean

all: netvfs.so

fetch-sqlite: $(SQLITE_DIR)/sqlite3.h

$(SQLITE_DIR)/sqlite3.h:
	mkdir -p build
	curl -sSL -o $(SQLITE_ZIP) https://www.sqlite.org/$(SQLITE_YEAR)/sqlite-amalgamation-$(SQLITE_VERSION).zip
	python3 -c "import zipfile; zipfile.ZipFile('$(SQLITE_ZIP)').extractall('build')"

netvfs.so: src/netvfs.c $(SQLITE_DIR)/sqlite3.h $(SQLITE_DIR)/sqlite3ext.h
	$(CC) $(CFLAGS) -I$(SQLITE_DIR) -o $@ src/netvfs.c $(LDFLAGS)

test: netvfs.so test-smoke test-classic test-vfs-features

test-smoke: netvfs.so
	NETVFS_SO=$(CURDIR)/netvfs.so python3 tests/test_smoke.py

test-classic: netvfs.so
	NETVFS_SO=$(CURDIR)/netvfs.so python3 tests/test_classic.py --json-out benchmarks/results/test_classic.json

test-vfs-features: netvfs.so
	NETVFS_SO=$(CURDIR)/netvfs.so python3 tests/test_vfs_features.py

bench-sim: netvfs.so
	mkdir -p work/results
	NETVFS_SO=$(CURDIR)/netvfs.so NETVFS_RESULTS=$(CURDIR)/work/results python3 scripts/bench.py
	NETVFS_SO=$(CURDIR)/netvfs.so NETVFS_RESULTS=$(CURDIR)/work/results python3 scripts/crash.py
	NETVFS_SO=$(CURDIR)/netvfs.so NETVFS_RESULTS=$(CURDIR)/work/results python3 scripts/crash_multi.py

snapshot: netvfs.so
	mkdir -p work/results
	NETVFS_SO=$(CURDIR)/netvfs.so NETVFS_RESULTS=$(CURDIR)/work/results python3 scripts/snapshot.py

clean:
	rm -rf build netvfs.so work
