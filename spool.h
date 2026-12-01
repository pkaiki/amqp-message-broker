#pragma once

#include <stdbool.h>
#include <stdint.h>

#define BROKER_MAX_BODY_SIZE (1024U * 1024U)
/* Leave room for the fixed header and framing in a 4096-byte AMQP frame. */
#define BROKER_MAX_PROPERTIES_SIZE 4076U

struct message_content {
    /* Encoded AMQP properties, if present, followed by the body. */
    uint8_t *bytes;
    uint32_t properties_size;
    uint32_t body_size;
};

struct stored_message {
    struct stored_message *next;
    uint64_t serial;
    uint32_t body_size;
    uint32_t properties_size;
    bool redelivered;
};

/* The queue lock must be held when changing spool state. */
struct spool {
    int fd;
    struct stored_message *head;
    struct stored_message *tail;
    uint64_t last_serial;
    uint64_t bytes;
    uint32_t count;
    uint32_t ready;
};

int spool_open(struct spool *spool, int root, const char *name, bool create);
void spool_close(struct spool *spool);
int spool_publish(struct spool *spool, const struct message_content *content);
struct stored_message *spool_take(struct spool *spool);
void spool_requeue(struct spool *spool, struct stored_message *message);
int spool_read(const struct spool *spool, const struct stored_message *message,
               uint8_t *bytes);
int spool_ack(struct spool *spool, struct stored_message *message);
