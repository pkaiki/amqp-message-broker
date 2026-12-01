#pragma once

#include "spool.h"

#include <pthread.h>
#include <stddef.h>

#define BROKER_QUEUE_NAME_MAX 255U

struct broker_queue;

struct broker {
    int root;
    pthread_mutex_t lock;
    struct broker_queue *queues;
    size_t queue_count;
};

struct broker_queue_info {
    uint32_t ready;
    uint32_t consumers;
};

struct broker_consumer {
    struct broker_queue *queue;
    struct broker_consumer *next;
    struct stored_message *message;
    int notify_fd;
    int client_fd;
};

struct broker_delivery {
    struct message_content content;
    bool redelivered;
};

int broker_open(struct broker *broker);
void broker_close(struct broker *broker);
int broker_declare(struct broker *broker, const char *name, bool create,
                   struct broker_queue_info *info);
int broker_publish(struct broker *broker, const char *name,
                   const struct message_content *content);
int broker_subscribe(struct broker *broker, const char *name, int client_fd,
                     struct broker_consumer *consumer);
int broker_receive(struct broker *broker, struct broker_consumer *consumer,
                   struct broker_delivery *delivery);
int broker_ack(struct broker *broker, struct broker_consumer *consumer);
void broker_unsubscribe(struct broker *broker, struct broker_consumer *consumer,
                        bool keep_delivery);
