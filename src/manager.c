#define _GNU_SOURCE
#include "common.h"
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <spawn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

extern char **environ;

typedef struct {
    int id;
    pid_t pid;
    pthread_mutex_t search;
} Node;

static Node **nodes;
static size_t used;
static uint64_t serial;
static unsigned active;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t idle = PTHREAD_COND_INITIALIZER;

static Header table_route(Node **table, size_t slot) {
    Header h = {.token = ++serial};

    for (size_t level = 1; level <= slot; level *= 2) {
        size_t index = level + (slot & (level - 1));
        h.route[h.hops++] = table[index - 1]->pid;
    }

    return h;
}

static int exchange(Bus *b, Header *h, const void *data, size_t len, FILE *out,
                    int *found) {
    char queue[NAME];
    queue_name(queue, h->route[0]);
    strcpy(h->reply, b->inbox);

    amqp_envelope_t msg;
    if (!publish(b, queue, h, data, len) || !receive(b, &msg, 5)) {
        return 0;
    }

    amqp_bytes_t body = msg.message.body;
    int ok = 0;
    if (body.len >= sizeof *h &&
        body.len <= sizeof *h + CHUNK * sizeof(uint32_t)) {
        Header answer;
        memcpy(&answer, body.bytes, sizeof answer);
        size_t bytes = body.len - sizeof answer;
        ok = answer.kind == 'A' && answer.token == h->token &&
             answer.seq == h->seq && bytes % sizeof(uint32_t) == 0 &&
             (!bytes || out);

        for (size_t i = 0; ok && i < bytes; i += sizeof(uint32_t)) {
            uint32_t pos;
            memcpy(&pos, (char *)body.bytes + sizeof answer + i, sizeof pos);
            ok = fprintf(out, "%s%u", *found ? ";" : "", pos) > 0;
            *found = 1;
        }
    }

    amqp_destroy_envelope(&msg);
    h->seq++;
    return ok;
}

static int probe(Header h) {
    Bus b = {0};
    h.kind = 'P';

    int ok = open_bus(&b, "") && exchange(&b, &h, NULL, 0, NULL, NULL);

    close_bus(&b);
    return ok;
}

static int ping(size_t slot) { return probe(table_route(nodes, slot)); }

typedef struct {
    Node *node;
    Header h;
    char *text, *pattern;
} Job;

static int chunks(Bus *b, Header *h, char kind, const char *s, FILE *out,
                  int *found) {
    h->kind = kind;
    size_t n = strlen(s);

    for (size_t i = 0; i < n; i += CHUNK) {
        size_t len = n - i < CHUNK ? n - i : CHUNK;
        if (!exchange(b, h, s + i, len, out, found)) {
            return 0;
        }
    }
    return 1;
}

static int run_search(Job *j, FILE *result, int *found) {
    Bus b = {0};
    pthread_mutex_lock(&j->node->search);

    j->h.kind = 'B';
    j->h.size = strlen(j->pattern);

    int ok = open_bus(&b, "") && exchange(&b, &j->h, NULL, 0, NULL, NULL) &&
             chunks(&b, &j->h, 'K', j->pattern, NULL, NULL) &&
             chunks(&b, &j->h, 'T', j->text, result, found);

    close_bus(&b);
    pthread_mutex_unlock(&j->node->search);
    return ok;
}

static void print_result(int id, FILE *result, int ok, int found) {
    flockfile(stdout);
    if (ok && found && fflush(result) == 0 && fseek(result, 0, SEEK_SET) == 0) {
        printf("Ok:%d:", id);
        char buf[8192];
        size_t n;
        while ((n = fread(buf, 1, sizeof buf, result))) {
            fwrite(buf, 1, n, stdout);
        }
        putchar('\n');
    } else if (ok && !found) {
        printf("Ok:%d: -1\n", id);
    } else {
        printf("Error:%d: Node is unavailable\n", id);
    }

    funlockfile(stdout);
}

static void *search(void *arg) {
    Job *j = arg;
    int found = 0;
    FILE *result = tmpfile();

    int ok = result && run_search(j, result, &found);
    print_result(j->node->id, result, ok, found);

    if (result) {
        fclose(result);
    }
    free(j->text);
    free(j->pattern);
    free(j);

    pthread_mutex_lock(&lock);
    active--;
    pthread_cond_signal(&idle);
    pthread_mutex_unlock(&lock);
    return NULL;
}

static void drain(void) {
    pthread_mutex_lock(&lock);
    while (active) {
        pthread_cond_wait(&idle, &lock);
    }
    pthread_mutex_unlock(&lock);
}

static pid_t launch(void) {
    int fd[2];
    if (pipe2(fd, O_CLOEXEC)) {
        return -1;
    }

    char parent[32];
    snprintf(parent, sizeof parent, "%d", getpid());
    char *args[] = {"./build/worker", parent, NULL};

    posix_spawn_file_actions_t a;
    posix_spawn_file_actions_init(&a);
    posix_spawn_file_actions_adddup2(&a, fd[1], STDOUT_FILENO);
    pid_t pid;
    int err = posix_spawn(&pid, args[0], &a, NULL, args, environ);
    posix_spawn_file_actions_destroy(&a);
    close(fd[1]);

    struct pollfd p = {fd[0], POLLIN, 0};
    char ready;
    int ok = !err && poll(&p, 1, 8000) > 0 && read(fd[0], &ready, 1) == 1 &&
             ready == 'R';
    close(fd[0]);

    if (!err && !ok) {
        kill(pid, SIGTERM);
        waitpid(pid, NULL, 0);
    }
    return ok ? pid : -1;
}

static size_t parent_slot(size_t slot) {
    size_t level = 1;
    while (level <= slot / 2) {
        level *= 2;
    }

    size_t half = level / 2;
    return half + (slot & (half - 1));
}

static void create(int id) {
    size_t slot = used + 1;
    if (slot > 1 && !ping(parent_slot(slot))) {
        puts("Error: Parent is unavailable");
        return;
    }

    Node **larger = realloc(nodes, slot * sizeof *nodes);
    if (!larger) {
        puts("Error: Out of memory");
        return;
    }
    nodes = larger;

    Node *n = calloc(1, sizeof *n);
    if (!n) {
        puts("Error: Out of memory");
        return;
    }

    n->pid = launch();
    if (n->pid < 0) {
        free(n);
        puts("Error: Worker startup failed");
        return;
    }

    n->id = id;
    pthread_mutex_init(&n->search, NULL);
    nodes[used++] = n;
    printf("Ok: %d\n", n->pid);
}

static void remove_slot(size_t i) {
    Node *n = nodes[i];
    kill(n->pid, SIGKILL);
    waitpid(n->pid, NULL, 0);

    pthread_mutex_destroy(&n->search);
    free(n);
    nodes[i] = nodes[--used];
}

static int exited(pid_t pid) {
    siginfo_t info = {0};
    return waitid(P_PID, pid, &info, WEXITED | WNOHANG | WNOWAIT) == 0 &&
           info.si_pid != 0;
}

static void move_dead_to_leaves(Node **table, size_t end) {
    for (size_t i = 0; i < end; i++) {
        if (!exited(table[i]->pid)) {
            continue;
        }

        while (end > i && exited(table[end - 1]->pid)) {
            end--;
        }

        if (end > i) {
            Node *live = table[--end];
            table[end] = table[i];
            table[i] = live;
        }
    }
}

static void remove_node(size_t i) {
    if (!ping(i + 1)) {
        puts("Error: Node is unavailable");
        return;
    }

    Node **next = malloc(used * sizeof *next);
    if (!next) {
        puts("Error: Out of memory");
        return;
    }

    memcpy(next, nodes, used * sizeof *next);
    next[i] = next[used - 1];
    move_dead_to_leaves(next, used - 1);

    for (size_t j = 0; j < used - 1; j++) {
        if (next[j] != nodes[j] && !exited(next[j]->pid) &&
            !probe(table_route(next, j + 1))) {
            free(next);
            puts("Error: Replacement is unavailable");
            return;
        }
    }

    remove_slot(i);
    free(nodes);
    nodes = next;
    puts("Ok");
}

static char *line(void) {
    char *s = NULL;
    size_t cap = 0;
    ssize_t n = getline(&s, &cap, stdin);
    if (n < 0) {
        free(s);
        return NULL;
    }

    while (n && (s[n - 1] == '\n' || s[n - 1] == '\r')) {
        s[--n] = 0;
    }
    return s;
}

static int valid(const char *s) {
    return s && strlen(s) <= LIMIT &&
           strspn(s,
                  "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456"
                  "789") == strlen(s);
}

static int start_search(size_t i, char *text, char *pattern) {
    Job *job = malloc(sizeof *job);
    if (!job) {
        puts("Error: Out of memory");
        return 0;
    }

    *job = (Job){nodes[i], table_route(nodes, i + 1), text, pattern};

    pthread_t thread;

    pthread_mutex_lock(&lock);
    int started = pthread_create(&thread, NULL, search, job) == 0;
    if (started) {
        active++;
        pthread_detach(thread);
    } else {
        free(job);
        puts("Error: Cannot start search");
    }
    pthread_mutex_unlock(&lock);
    return started;
}

static void exec_command(size_t i, int id) {
    char *text = line(), *pattern = line();

    if (i == used) {
        printf("Error:%d: Not found\n", id);
    } else if (!valid(text) || !valid(pattern) || !*pattern) {
        printf("Error:%d: Invalid input\n", id);
    } else if (start_search(i, text, pattern)) {
        return;
    }

    free(text);
    free(pattern);
}

static void dispatch(const char *op, int id) {
    size_t i = 0;
    while (i < used && nodes[i]->id != id) {
        i++;
    }

    if (!strcmp(op, "exec")) {
        exec_command(i, id);
    } else if (!strcmp(op, "create")) {
        if (i < used) {
            puts("Error: Already exists");
        } else {
            create(id);
        }
    } else if (!strcmp(op, "ping") || !strcmp(op, "remove")) {
        if (i == used) {
            puts("Error: Not found");
        } else if (!strcmp(op, "ping")) {
            printf("Ok: %d\n", ping(i + 1));
        } else {
            drain();
            remove_node(i);
        }
    } else {
        puts("Error: Invalid command");
    }
}

static int read_command(char *cmd) {
    char *op = strtok(cmd, " \t");
    if (!op) {
        return 1;
    }
    if (!strcmp(op, "quit")) {
        return 0;
    }

    char *arg = strtok(NULL, " \t"), *end = NULL;
    errno = 0;
    long id = arg ? strtol(arg, &end, 10) : 0;
    if (!arg || *end || errno || id < INT_MIN || id > INT_MAX) {
        puts("Error: Invalid command");
    } else {
        dispatch(op, id);
    }
    return 1;
}

static void start_session(void) {
    char session[64];
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    snprintf(session, sizeof session, "%d-%ld", getpid(), now.tv_nsec);
    setenv("LAB47_SESSION", session, 1);

    setvbuf(stdout, NULL, _IOLBF, 0);
}

int main(void) {
    start_session();

    char *cmd;
    while ((cmd = line())) {
        int keep_reading = read_command(cmd);
        free(cmd);
        if (!keep_reading) {
            break;
        }
    }

    drain();
    while (used) {
        remove_slot(used - 1);
    }
    free(nodes);
    return 0;
}
