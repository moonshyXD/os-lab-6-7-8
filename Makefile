CC = cc
CFLAGS = -std=c11 -D_POSIX_C_SOURCE=200809L -Wall -Wextra -Wpedantic -O2
LDLIBS = -lrabbitmq -pthread
all: build/manager build/worker
build:
	mkdir -p build
build/manager: src/manager.c src/bus.c src/common.h | build
	$(CC) $(CFLAGS) $(filter %.c,$^) -o $@ $(LDLIBS)
build/worker: src/worker.c src/kmp.c src/bus.c src/common.h | build
	$(CC) $(CFLAGS) $(filter %.c,$^) -o $@ $(LDLIBS)
run: all
	./build/manager
report:
	$(MAKE) -C report
clean:
	rm -rf build
.PHONY: all run report clean
