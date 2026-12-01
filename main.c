/* Based on the TCP echo server by Prof. Daniel Batista (27 August 2023). */
#define _GNU_SOURCE
#include "program.h"
#include "start.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define MAX_CLIENTS 128
#define SOCKET_IO_TIMEOUT_SECONDS 30

struct server;

struct client {
    struct server *server;
    int fd;
};

struct server {
    struct broker broker;
    pthread_mutex_t lock;
    pthread_cond_t empty;
    size_t active;
    struct client clients[MAX_CLIENTS];
};

static bool parse_port(const char *text, uint16_t *port)
{
    if (text[0] == '\0' || text[strspn(text, "0123456789")] != '\0')
        return false;
    errno = 0;
    unsigned long value = strtoul(text, NULL, 10);
    if (errno || value == 0 || value > UINT16_MAX)
        return false;
    *port = (uint16_t)value;
    return true;
}

static int listen_on(const struct sockaddr_in *address)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return -1;

    const int reuse = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) == 0 &&
        bind(fd, (const struct sockaddr *)address, sizeof(*address)) == 0 &&
        listen(fd, MAX_CLIENTS) == 0)
        return fd;

    int error = errno;
    close(fd);
    errno = error;
    return -1;
}

static int shutdown_events(void)
{
    struct sigaction action = { .sa_handler = SIG_IGN };
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGPIPE, &action, NULL) < 0)
        return -1;

    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    int error = pthread_sigmask(SIG_BLOCK, &signals, NULL);
    if (error != 0) {
        errno = error;
        return -1;
    }
    return signalfd(-1, &signals, SFD_CLOEXEC);
}

static void *serve_client(void *data)
{
    struct client *client = data;
    struct server *server = client->server;
    start(client->fd, &server->broker);

    pthread_mutex_lock(&server->lock);
    close(client->fd);
    client->fd = -1;
    if (--server->active == 0)
        pthread_cond_signal(&server->empty);
    pthread_mutex_unlock(&server->lock);
    return NULL;
}

static void launch_client(struct server *server, int fd, const pthread_attr_t *attributes)
{
    const int no_delay = 1;
    const struct timeval timeout = { .tv_sec = SOCKET_IO_TIMEOUT_SECONDS };
    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &no_delay, sizeof(no_delay)) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0) {
        perror("configure client socket");
        close(fd);
        return;
    }

    pthread_mutex_lock(&server->lock);
    for (size_t i = 0; i < MAX_CLIENTS; i++) {
        struct client *client = &server->clients[i];
        if (client->fd >= 0)
            continue;
        *client = (struct client){ .server = server, .fd = fd };
        pthread_t thread;
        int error = pthread_create(&thread, attributes, serve_client, client);
        if (error == 0) {
            server->active++;
            pthread_mutex_unlock(&server->lock);
            return;
        }
        client->fd = -1;
        fprintf(stderr, "Create client thread: %s\n", strerror(error));
        break;
    }
    pthread_mutex_unlock(&server->lock);
    close(fd);
}

static int accept_clients(struct server *server, int listener, int signals,
                          const pthread_attr_t *attributes)
{
    struct pollfd events[] = {
        { .fd = listener, .events = POLLIN },
        { .fd = signals, .events = POLLIN },
    };
    for (;;) {
        if (poll(events, 2, -1) < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (events[1].revents & POLLIN)
            return 0;
        if (!(events[0].revents & POLLIN)) {
            errno = EIO;
            return -1;
        }

        int fd = accept4(listener, NULL, NULL, SOCK_CLOEXEC);
        if (fd >= 0) {
            launch_client(server, fd, attributes);
        } else if (errno != EAGAIN && errno != EWOULDBLOCK &&
                   errno != EINTR && errno != ECONNABORTED) {
            return -1;
        }
    }
}

static void stop_clients(struct server *server)
{
    pthread_mutex_lock(&server->lock);
    for (size_t i = 0; i < MAX_CLIENTS; i++) {
        if (server->clients[i].fd >= 0)
            shutdown(server->clients[i].fd, SHUT_RDWR);
    }
    while (server->active != 0)
        pthread_cond_wait(&server->empty, &server->lock);
    pthread_mutex_unlock(&server->lock);
}

static int run_server(const struct sockaddr_in *address, const char *host)
{
    struct server server = {
        .lock = PTHREAD_MUTEX_INITIALIZER,
        .empty = PTHREAD_COND_INITIALIZER,
    };
    for (size_t i = 0; i < MAX_CLIENTS; i++)
        server.clients[i].fd = -1;

    int signals = shutdown_events();
    if (signals < 0) {
        perror("configure shutdown signals");
        return -1;
    }
    int listener = listen_on(address);
    if (listener < 0) {
        perror("start TCP listener");
        close(signals);
        return -1;
    }
    if (broker_open(&server.broker) < 0) {
        perror("open queue storage at ./filas");
        close(listener);
        close(signals);
        return -1;
    }

    int result = -1;
    pthread_attr_t attributes;
    int error = pthread_attr_init(&attributes);
    if (error == 0) {
        error = pthread_attr_setdetachstate(&attributes, PTHREAD_CREATE_DETACHED);
        if (error == 0) {
            printf("AMQP broker listening on %s:%u\n", host, (unsigned int)ntohs(address->sin_port));
            fflush(stdout);
            result = accept_clients(&server, listener, signals, &attributes);
            if (result < 0)
                perror("accept clients");
        }
        pthread_attr_destroy(&attributes);
    }
    if (error != 0)
        fprintf(stderr, "Configure client threads: %s\n", strerror(error));

    close(listener);
    close(signals);
    stop_clients(&server);
    broker_close(&server.broker);
    pthread_cond_destroy(&server.empty);
    pthread_mutex_destroy(&server.lock);
    return result;
}

int main(int argc, char **argv)
{
    uint16_t port;
    if (argc < 2 || argc > 3 || !parse_port(argv[1], &port)) {
        fprintf(stderr, "Usage: %s <port 1-65535> [bind-ipv4]\n", argv[0]);
        return EXIT_FAILURE;
    }
    const char *host = argc == 3 ? argv[2] : "127.0.0.1";
    struct sockaddr_in address = { .sin_family = AF_INET, .sin_port = htons(port) };
    if (inet_pton(AF_INET, host, &address.sin_addr) != 1) {
        fprintf(stderr, "Invalid IPv4 address: %s\n", host);
        return EXIT_FAILURE;
    }
    return run_server(&address, host) == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
