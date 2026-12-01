#pragma once

#include <amqp.h>
#include <stddef.h>
#include <stdint.h>

#define CHUNK 65536
#define LIMIT 100000000u
#define NAME 96
#define DEPTH 40

typedef struct {
    uint64_t token;
    uint32_t seq, size, hops, next;
    int route[DEPTH];
    char kind, reply[NAME];
} Header;

typedef struct {
    amqp_connection_state_t conn;
    char inbox[NAME];
} Bus;

int open_bus(Bus *b, const char *queue);
int publish(Bus *b, const char *queue, const Header *h, const void *data,
            size_t len);
int receive(Bus *b, amqp_envelope_t *msg, int seconds);
void queue_name(char *name, int pid);
void close_bus(Bus *b);

void buildSP(const char *pattern, uint32_t m, uint32_t *sp);
size_t kmp(const char *text, size_t n, const char *pattern, uint32_t m,
           const uint32_t *sp, uint32_t *matched, uint32_t offset,
           uint32_t *hits);
