#include "common.h"
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <unistd.h>

typedef struct {
    uint64_t token;
    uint32_t seq, size, loaded, matched, offset;
    uint32_t *sp;
    char *pattern;
} Search;

static int begin_search(Search *s, const Header *h, size_t len) {
    free(s->sp);
    free(s->pattern);

    *s = (Search){.token = h->token, .size = h->size};
    if (!s->size || s->size > LIMIT || len || h->seq) {
        return 0;
    }

    s->sp = malloc(sizeof *s->sp * s->size);
    s->pattern = malloc(s->size);
    return s->sp && s->pattern;
}

static int handle(Search *s, Header *h, char *data, size_t len, uint32_t *hits,
                  size_t *count) {
    if (h->kind == 'P') {
        return !len;
    }
    if (h->kind == 'B') {
        return begin_search(s, h, len);
    }

    if (h->token != s->token || h->seq != ++s->seq || !s->sp || !s->pattern) {
        return 0;
    }

    if (h->kind == 'K' && len <= s->size - s->loaded) {
        memcpy(s->pattern + s->loaded, data, len);
        s->loaded += len;
        if (s->loaded == s->size) {
            buildSP(s->pattern, s->size, s->sp);
        }
        return 1;
    }

    if (h->kind != 'T' || s->loaded != s->size || len > LIMIT - s->offset) {
        return 0;
    }

    *count = kmp(data, len, s->pattern, s->size, s->sp, &s->matched, s->offset,
                 hits);
    s->offset += len;
    return 1;
}

static void process_message(Bus *b, Search *s, amqp_bytes_t body) {
    if (body.len < sizeof(Header) || body.len > sizeof(Header) + CHUNK) {
        return;
    }

    Header h;
    memcpy(&h, body.bytes, sizeof h);
    if (!memchr(h.reply, 0, NAME) || h.hops > DEPTH || h.next >= h.hops ||
        h.route[h.next] != getpid()) {
        return;
    }

    char *data = (char *)body.bytes + sizeof h;
    size_t len = body.len - sizeof h;
    if (++h.next < h.hops) {
        char queue[NAME];
        queue_name(queue, h.route[h.next]);
        publish(b, queue, &h, data, len);
        return;
    }

    uint32_t hits[CHUNK];
    size_t count = 0;
    h.kind = handle(s, &h, data, len, hits, &count) ? 'A' : 'E';
    publish(b, h.reply, &h, hits, count * sizeof *hits);
}

int main(int argc, char **argv) {
    if (argc != 2 || prctl(PR_SET_PDEATHSIG, SIGTERM) ||
        getppid() != atoi(argv[1])) {
        return 1;
    }

    Bus b = {0};
    char queue[NAME];
    queue_name(queue, getpid());
    if (!open_bus(&b, queue)) {
        return 1;
    }

    if (write(STDOUT_FILENO, "R", 1) != 1) {
        return 1;
    }
    close(STDOUT_FILENO);

    Search s = {0};
    amqp_envelope_t msg;
    while (receive(&b, &msg, 0)) {
        process_message(&b, &s, msg.message.body);
        amqp_destroy_envelope(&msg);
    }

    free(s.pattern);
    free(s.sp);
    close_bus(&b);
    return 1;
}
