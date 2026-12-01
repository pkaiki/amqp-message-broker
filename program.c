#include "program.h"
#include "operations.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#define MAX_OPEN_QUEUES 128U
#define QUEUE_ROOT "filas"

struct broker_queue {
    struct broker_queue *next;
    struct spool spool;
    struct broker_consumer *first_waiting;
    struct broker_consumer *last_waiting;
    uint32_t consumers;
    char name[];
};

int broker_open(struct broker *broker)
{
    if (mkdir(QUEUE_ROOT, 0700) < 0 && errno != EEXIST)
        return -1;
    int root = open(QUEUE_ROOT, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (root < 0)
        return -1;

    int error = flock(root, LOCK_EX | LOCK_NB) < 0 ? errno :
        pthread_mutex_init(&broker->lock, NULL);
    if (error != 0) {
        close(root);
        errno = error;
        return -1;
    }
    broker->root = root;
    broker->queues = NULL;
    broker->queue_count = 0;
    return 0;
}

void broker_close(struct broker *broker)
{
    while (broker->queues) {
        struct broker_queue *queue = broker->queues;
        broker->queues = queue->next;
        spool_close(&queue->spool);
        free(queue);
    }
    pthread_mutex_destroy(&broker->lock);
    close(broker->root);
}

static bool valid_queue_name(const char *name)
{
    if (name[0] == '\0' || strlen(name) > BROKER_QUEUE_NAME_MAX ||
        strcmp(name, ".") == 0 || strcmp(name, "..") == 0)
        return false;
    for (const unsigned char *ch = (const unsigned char *)name; *ch; ch++) {
        if (*ch == '/' || *ch < 32 || *ch == 127)
            return false;
    }
    return true;
}

/* The broker lock protects queue state and assignments to consumers. */
static struct broker_queue *get_queue(struct broker *broker, const char *name, bool create)
{
    if (!valid_queue_name(name)) {
        errno = create ? EINVAL : ENOENT;
        return NULL;
    }
    for (struct broker_queue *queue = broker->queues; queue; queue = queue->next) {
        if (strcmp(queue->name, name) == 0)
            return queue;
    }
    if (broker->queue_count >= MAX_OPEN_QUEUES) {
        errno = ENOSPC;
        return NULL;
    }

    struct broker_queue *queue = calloc(1, sizeof(*queue) + strlen(name) + 1);
    if (!queue)
        return NULL;
    if (spool_open(&queue->spool, broker->root, name, create) < 0) {
        free(queue);
        return NULL;
    }
    strcpy(queue->name, name);
    queue->next = broker->queues;
    broker->queues = queue;
    broker->queue_count++;
    return queue;
}

static void add_waiting(struct broker_queue *queue, struct broker_consumer *consumer)
{
    consumer->next = NULL;
    if (queue->last_waiting)
        queue->last_waiting->next = consumer;
    else
        queue->first_waiting = consumer;
    queue->last_waiting = consumer;
}

static void remove_waiting(struct broker_queue *queue, struct broker_consumer *consumer)
{
    struct broker_consumer **link = &queue->first_waiting;
    struct broker_consumer *previous = NULL;
    while (*link && *link != consumer) {
        previous = *link;
        link = &previous->next;
    }
    if (*link) {
        *link = consumer->next;
        if (queue->last_waiting == consumer)
            queue->last_waiting = previous;
        consumer->next = NULL;
    }
}

static void dispatch(struct broker_queue *queue)
{
    while (queue->first_waiting && queue->spool.ready != 0) {
        struct broker_consumer *consumer = queue->first_waiting;
        remove_waiting(queue, consumer);

        /* The reader takes the broker lock before reading the assignment. */
        const uint64_t wake = 1;
        if (write_exact(consumer->notify_fd, &wake, sizeof(wake)) < 0) {
            perror("notify consumer");
            shutdown(consumer->client_fd, SHUT_RDWR);
            continue;
        }
        consumer->message = spool_take(&queue->spool);
    }
}

int broker_declare(struct broker *broker, const char *name, bool create,
                   struct broker_queue_info *info)
{
    pthread_mutex_lock(&broker->lock);
    struct broker_queue *queue = get_queue(broker, name, create);
    if (queue) {
        info->ready = queue->spool.ready;
        info->consumers = queue->consumers;
    }
    pthread_mutex_unlock(&broker->lock);
    return queue ? 0 : -1;
}

int broker_publish(struct broker *broker, const char *name,
                   const struct message_content *content)
{
    pthread_mutex_lock(&broker->lock);
    struct broker_queue *queue = get_queue(broker, name, false);
    int status = queue ? spool_publish(&queue->spool, content) : -1;
    if (status == 0)
        dispatch(queue);
    pthread_mutex_unlock(&broker->lock);
    return status;
}

int broker_subscribe(struct broker *broker, const char *name, int client_fd,
                     struct broker_consumer *consumer)
{
    int notify = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (notify < 0)
        return -1;

    pthread_mutex_lock(&broker->lock);
    struct broker_queue *queue = get_queue(broker, name, false);
    int error = errno;
    if (queue) {
        *consumer = (struct broker_consumer){
            .queue = queue,
            .notify_fd = notify,
            .client_fd = client_fd,
        };
        queue->consumers++;
        add_waiting(queue, consumer);
        dispatch(queue);
    }
    pthread_mutex_unlock(&broker->lock);

    if (queue)
        return 0;
    close(notify);
    errno = error;
    return -1;
}

int broker_receive(struct broker *broker, struct broker_consumer *consumer,
                   struct broker_delivery *delivery)
{
    uint64_t wake;
    if (read_exact(consumer->notify_fd, &wake, sizeof(wake)) < 0)
        return -1;

    pthread_mutex_lock(&broker->lock);
    const struct stored_message *message = consumer->message;
    pthread_mutex_unlock(&broker->lock);
    if (!message) {
        errno = EIO;
        return -1;
    }

    /* The consumer owns this record until it acknowledges or disconnects. */
    uint32_t size = message->properties_size + message->body_size;
    uint8_t *bytes = size != 0 ? malloc(size) : NULL;
    if (size != 0 && !bytes)
        return -1;
    if (spool_read(&consumer->queue->spool, message, bytes) < 0) {
        free(bytes);
        return -1;
    }
    *delivery = (struct broker_delivery){
        .content = {
            .bytes = bytes,
            .properties_size = message->properties_size,
            .body_size = message->body_size,
        },
        .redelivered = message->redelivered,
    };
    return 0;
}

int broker_ack(struct broker *broker, struct broker_consumer *consumer)
{
    pthread_mutex_lock(&broker->lock);
    struct broker_queue *queue = consumer->queue;
    int status = spool_ack(&queue->spool, consumer->message);
    if (status == 0) {
        consumer->message = NULL;
        if (consumer->notify_fd >= 0) {
            add_waiting(queue, consumer);
            dispatch(queue);
        } else {
            consumer->queue = NULL;
        }
    }
    pthread_mutex_unlock(&broker->lock);
    return status;
}

void broker_unsubscribe(struct broker *broker, struct broker_consumer *consumer,
                        bool keep_delivery)
{
    struct broker_queue *queue = consumer->queue;
    if (!queue)
        return;

    pthread_mutex_lock(&broker->lock);
    int notify = consumer->notify_fd;
    if (notify >= 0) {
        remove_waiting(queue, consumer);
        queue->consumers--;
        consumer->notify_fd = -1;
    }
    if (!keep_delivery) {
        if (consumer->message)
            spool_requeue(&queue->spool, consumer->message);
        consumer->message = NULL;
        consumer->queue = NULL;
    }
    dispatch(queue);
    pthread_mutex_unlock(&broker->lock);

    if (notify >= 0)
        close(notify);
}
