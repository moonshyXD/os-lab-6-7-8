CFLAGS = -std=c11 -D_POSIX_C_SOURCE=200809L -Wall -Wextra -Wpedantic -O2

all: build/manager build/worker

build:
	mkdir -p build

build/manager: src/manager.c src/bus.c src/common.h | build
	cc $(CFLAGS) src/manager.c src/bus.c -o build/manager -lrabbitmq -pthread

build/worker: src/worker.c src/kmp.c src/bus.c src/common.h | build
	cc $(CFLAGS) src/worker.c src/kmp.c src/bus.c -o build/worker -lrabbitmq -pthread

run: all
	./build/manager

strace: all
	strace -f -o build/trace.txt ./build/manager

report:
	$(MAKE) -C report

clean:
	rm -rf build

.PHONY: all run strace report clean
