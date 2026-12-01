#include "common.h"
#include <amqp_tcp_socket.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>

void queue_name(char *name, int pid) {
    snprintf(name, NAME, "lab47.%s.%d", getenv("LAB47_SESSION"), pid);
}

static int connect_broker(Bus *b) {
    b->conn = amqp_new_connection();
    if (!b->conn) {
        return 0;
    }

    struct timeval timeout = {5, 0};
    amqp_socket_t *s = amqp_tcp_socket_new(b->conn);
    if (!s || amqp_socket_open_noblock(s, "127.0.0.1", 5672, &timeout)) {
        return 0;
    }

    amqp_set_rpc_timeout(b->conn, &timeout);
    if (amqp_login(b->conn, "/", 0, 131072, 0, AMQP_SASL_METHOD_PLAIN, "guest",
                   "guest")
            .reply_type != AMQP_RESPONSE_NORMAL) {
        return 0;
    }

    amqp_channel_open(b->conn, 1);
    return amqp_get_rpc_reply(b->conn).reply_type == AMQP_RESPONSE_NORMAL;
}

int open_bus(Bus *b, const char *queue) {
    if (!connect_broker(b)) {
        return 0;
    }

    int exclusive = !*queue;
    amqp_table_entry_t ttl = {
        .key = amqp_cstring_bytes("x-expires"),
        .value = {.kind = AMQP_FIELD_KIND_I32, .value.i32 = 60000}};
    amqp_table_t args = {1, &ttl};

    amqp_queue_declare_ok_t *q =
        amqp_queue_declare(b->conn, 1, amqp_cstring_bytes(queue), 0, 0,
                           exclusive, exclusive, args);
    if (amqp_get_rpc_reply(b->conn).reply_type != AMQP_RESPONSE_NORMAL || !q ||
        q->queue.len >= NAME) {
        return 0;
    }

    memcpy(b->inbox, q->queue.bytes, q->queue.len);
    b->inbox[q->queue.len] = 0;

    amqp_basic_consume(b->conn, 1, amqp_cstring_bytes(b->inbox),
                       amqp_empty_bytes, 0, 1, 0, amqp_empty_table);
    return amqp_get_rpc_reply(b->conn).reply_type == AMQP_RESPONSE_NORMAL;
}

int publish(Bus *b, const char *queue, const Header *h, const void *data,
            size_t len) {
    char *p = malloc(sizeof *h + len);
    if (!p) {
        return 0;
    }

    memcpy(p, h, sizeof *h);
    if (len) {
        memcpy(p + sizeof *h, data, len);
    }

    amqp_bytes_t body = {sizeof *h + len, p};
    int status =
        amqp_basic_publish(b->conn, 1, amqp_empty_bytes,
                           amqp_cstring_bytes(queue), 0, 0, NULL, body);

    free(p);
    return status == AMQP_STATUS_OK;
}

int receive(Bus *b, amqp_envelope_t *msg, int seconds) {
    struct timeval limit = {seconds, 0};
    amqp_maybe_release_buffers(b->conn);
    return amqp_consume_message(b->conn, msg, seconds ? &limit : NULL, 0)
               .reply_type == AMQP_RESPONSE_NORMAL;
}

void close_bus(Bus *b) {
    if (b->conn) {
        amqp_destroy_connection(b->conn);
    }
}
