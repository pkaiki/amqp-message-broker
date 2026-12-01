#define _GNU_SOURCE
#include "spool.h"
#include "operations.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define MAX_MESSAGES_PER_QUEUE 4096U
#define MAX_BYTES_PER_QUEUE (64U * 1024U * 1024U)
#define SERIAL_DIGITS 20
#define MESSAGE_SUFFIX ".msg"
#define MESSAGE_NAME_SIZE (SERIAL_DIGITS + sizeof(MESSAGE_SUFFIX))
#define SPOOL_DIR "messages"
#define IMPORT_DIR "messages.import"
#define PENDING_FILE ".pending"
#define DIRECTORY_FLAGS (O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)

static void message_name(char name[MESSAGE_NAME_SIZE], uint64_t serial,
                         uint32_t properties_size)
{
    snprintf(name, MESSAGE_NAME_SIZE, "%020" PRIu64 "%s", serial,
             properties_size == 0 ? "" : MESSAGE_SUFFIX);
}

static uint64_t message_serial(const char *name)
{
    size_t length = strlen(name);
    if (length != SERIAL_DIGITS &&
        (length != MESSAGE_NAME_SIZE - 1 || strcmp(name + SERIAL_DIGITS, MESSAGE_SUFFIX) != 0))
        return 0;

    uint64_t serial = 0;
    for (size_t i = 0; i < SERIAL_DIGITS; i++) {
        if (name[i] < '0' || name[i] > '9')
            return 0;
        unsigned int digit = (unsigned int)(name[i] - '0');
        if (serial > (UINT64_MAX - digit) / 10)
            return 0;
        serial = serial * 10 + digit;
    }
    return serial;
}

static int open_record(int directory, const char *name)
{
    int fd = openat(directory, name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0)
        return -1;

    struct stat status;
    int error = 0;
    if (fstat(fd, &status) < 0)
        error = errno;
    else if (!S_ISREG(status.st_mode))
        error = EPROTO;
    if (error == 0)
        return fd;

    close(fd);
    errno = error;
    return -1;
}

static void sync_directory(int directory)
{
    /* A completed rename or unlink still counts after a failed directory sync. */
    if (fsync(directory) < 0)
        perror("sync queue directory");
}

static int write_message(int directory, uint64_t serial,
                         const struct message_content *content)
{
    char name[MESSAGE_NAME_SIZE];
    const uint32_t properties = content->properties_size;
    message_name(name, serial, properties);
    int fd = openat(directory, PENDING_FILE,
                    O_WRONLY | O_CLOEXEC | O_CREAT | O_EXCL, 0600);
    if (fd < 0)
        return -1;

    int error = 0;
    const uint8_t header[2] = { (uint8_t)(properties >> 8), (uint8_t)properties };
    if ((properties != 0 && write_exact(fd, header, sizeof(header)) < 0) ||
        write_exact(fd, content->bytes, properties + content->body_size) < 0 ||
        fsync(fd) < 0)
        error = errno;
    if (close(fd) < 0 && error == 0)
        error = errno;
    if (error == 0 && renameat(directory, PENDING_FILE, directory, name) < 0)
        error = errno;
    if (error != 0) {
        unlinkat(directory, PENDING_FILE, 0);
        errno = error;
        return -1;
    }
    return 0;
}

static int import_legacy_messages(int queue, int destination)
{
    int counter = open_record(queue, "queue_size");
    if (counter < 0) {
        if (errno != ENOENT)
            return -1;
        /* A queue file without its counter needs manual recovery. */
        struct stat status;
        if (fstatat(queue, "queue", &status, AT_SYMLINK_NOFOLLOW) < 0)
            return errno == ENOENT ? 0 : -1;
        errno = EPROTO;
        return -1;
    }

    /* The old count and record lengths were written in the host byte order. */
    uint32_t count;
    int result = read_exact(counter, &count, sizeof(count));
    int error = errno;
    close(counter);
    if (result < 0) {
        errno = error;
        return -1;
    }
    if (count == 0)
        return 0;

    int source = open_record(queue, "queue");
    if (source < 0) {
        if (errno == ENOENT)
            errno = EPROTO;
        return -1;
    }
    uint8_t *body = malloc(BROKER_MAX_BODY_SIZE);
    result = body ? 0 : -1;
    for (uint32_t i = 0; result == 0 && i < count; i++) {
        uint32_t size;
        if (read_exact(source, &size, sizeof(size)) < 0)
            result = -1;
        else if (size > BROKER_MAX_BODY_SIZE) {
            errno = EPROTO;
            result = -1;
        } else {
            const struct message_content content = { .bytes = body, .body_size = size };
            if (read_exact(source, body, size) < 0 ||
                write_message(destination, (uint64_t)i + 1, &content) < 0)
                result = -1;
        }
    }
    error = errno;
    free(body);
    close(source);
    if (result < 0)
        errno = error;
    return result;
}

static int spool_record(const struct dirent *entry)
{
    return message_serial(entry->d_name) != 0;
}

static int clear_interrupted_import(int directory)
{
    if (unlinkat(directory, PENDING_FILE, 0) < 0 && errno != ENOENT)
        return -1;

    struct dirent **entries;
    int count = scandirat(directory, ".", &entries, spool_record, NULL);
    if (count < 0)
        return -1;

    int error = 0;
    for (int i = 0; i < count; i++) {
        if (error == 0 && unlinkat(directory, entries[i]->d_name, 0) < 0)
            error = errno;
        free(entries[i]);
    }
    free(entries);
    if (error != 0) {
        errno = error;
        return -1;
    }
    return 0;
}

static int open_messages(int queue)
{
    int directory = openat(queue, SPOOL_DIR, DIRECTORY_FLAGS);
    if (directory >= 0 || errno != ENOENT)
        return directory;

    if (mkdirat(queue, IMPORT_DIR, 0700) < 0 && errno != EEXIST)
        return -1;
    directory = openat(queue, IMPORT_DIR, DIRECTORY_FLAGS);
    if (directory < 0)
        return -1;

    if (clear_interrupted_import(directory) == 0 &&
        import_legacy_messages(queue, directory) == 0 &&
        fsync(directory) == 0 &&
        renameat(queue, IMPORT_DIR, queue, SPOOL_DIR) == 0) {
        sync_directory(queue);
        return directory;
    }

    int error = errno;
    close(directory);
    errno = error;
    return -1;
}

static void append_message(struct spool *spool, struct stored_message *message)
{
    if (spool->tail)
        spool->tail->next = message;
    else
        spool->head = message;
    spool->tail = message;
    spool->ready++;
    spool->count++;
    spool->bytes += message->body_size + message->properties_size;
    spool->last_serial = message->serial;
}

static int read_properties_size(int fd, uint32_t *size)
{
    uint8_t header[2];
    if (read_exact(fd, header, sizeof(header)) < 0)
        return -1;
    *size = (uint32_t)header[0] << 8 | header[1];
    if (*size < 2 || *size > BROKER_MAX_PROPERTIES_SIZE) {
        errno = EPROTO;
        return -1;
    }
    return 0;
}

static int load_message(struct spool *spool, const char *name)
{
    struct stat status;
    if (fstatat(spool->fd, name, &status, AT_SYMLINK_NOFOLLOW) < 0)
        return -1;
    uint64_t serial = message_serial(name);
    if (!S_ISREG(status.st_mode) || serial <= spool->last_serial) {
        errno = EPROTO;
        return -1;
    }

    uint32_t properties = 0;
    off_t body_size = status.st_size;
    if (name[SERIAL_DIGITS] != '\0') {
        int fd = open_record(spool->fd, name);
        if (fd < 0)
            return -1;
        int result = read_properties_size(fd, &properties);
        int error = errno;
        close(fd);
        if (result < 0) {
            errno = error;
            return -1;
        }
        body_size -= (off_t)properties + 2;
    }
    if (body_size < 0 || body_size > BROKER_MAX_BODY_SIZE) {
        errno = EPROTO;
        return -1;
    }

    struct stored_message *message = malloc(sizeof(*message));
    if (!message)
        return -1;
    *message = (struct stored_message){
        .serial = serial,
        .body_size = (uint32_t)body_size,
        .properties_size = properties,
        /* A recovered record may have been delivered before shutdown. */
        .redelivered = true,
    };
    append_message(spool, message);
    return 0;
}

static int load_pending_messages(struct spool *spool)
{
    if (unlinkat(spool->fd, PENDING_FILE, 0) < 0 && errno != ENOENT)
        return -1;

    /* Fixed-width decimal names sort in publishing order. */
    struct dirent **entries;
    int count = scandirat(spool->fd, ".", &entries, spool_record, alphasort);
    if (count < 0)
        return -1;
    int error = 0;
    for (int i = 0; i < count; i++) {
        if (error == 0 && load_message(spool, entries[i]->d_name) < 0)
            error = errno;
        free(entries[i]);
    }
    free(entries);
    if (error != 0) {
        errno = error;
        return -1;
    }
    return 0;
}

int spool_open(struct spool *spool, int root, const char *name, bool create)
{
    if (create) {
        if (mkdirat(root, name, 0700) == 0)
            sync_directory(root);
        else if (errno != EEXIST)
            return -1;
    }

    int queue = openat(root, name, DIRECTORY_FLAGS);
    if (queue < 0)
        return -1;

    int directory = open_messages(queue);
    int error = errno;
    close(queue);
    if (directory < 0) {
        errno = error == ENOENT ? EPROTO : error;
        return -1;
    }
    *spool = (struct spool){ .fd = directory };
    if (load_pending_messages(spool) == 0)
        return 0;

    error = errno;
    spool_close(spool);
    errno = error;
    return -1;
}

void spool_close(struct spool *spool)
{
    while (spool->head) {
        struct stored_message *message = spool->head;
        spool->head = message->next;
        free(message);
    }
    close(spool->fd);
}

int spool_publish(struct spool *spool, const struct message_content *content)
{
    if (content->body_size > BROKER_MAX_BODY_SIZE ||
        content->properties_size > BROKER_MAX_PROPERTIES_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }
    if (spool->count >= MAX_MESSAGES_PER_QUEUE ||
        spool->bytes + content->body_size + content->properties_size > MAX_BYTES_PER_QUEUE ||
        spool->last_serial == UINT64_MAX) {
        errno = ENOSPC;
        return -1;
    }

    struct stored_message *message = malloc(sizeof(*message));
    if (!message)
        return -1;
    *message = (struct stored_message){
        .serial = spool->last_serial + 1,
        .body_size = content->body_size,
        .properties_size = content->properties_size,
    };
    if (write_message(spool->fd, message->serial, content) < 0) {
        free(message);
        return -1;
    }
    sync_directory(spool->fd);
    append_message(spool, message);
    return 0;
}

struct stored_message *spool_take(struct spool *spool)
{
    struct stored_message *message = spool->head;
    if (!message)
        return NULL;
    spool->head = message->next;
    if (!spool->head)
        spool->tail = NULL;
    message->next = NULL;
    spool->ready--;
    return message;
}

void spool_requeue(struct spool *spool, struct stored_message *message)
{
    struct stored_message **position = &spool->head;
    while (*position && (*position)->serial < message->serial)
        position = &(*position)->next;
    message->next = *position;
    *position = message;
    if (!message->next)
        spool->tail = message;
    message->redelivered = true;
    spool->ready++;
}

int spool_read(const struct spool *spool, const struct stored_message *message,
               uint8_t *bytes)
{
    char name[MESSAGE_NAME_SIZE];
    message_name(name, message->serial, message->properties_size);
    int fd = open_record(spool->fd, name);
    if (fd < 0)
        return -1;
    int result = 0;
    if (message->properties_size != 0) {
        uint32_t properties;
        result = read_properties_size(fd, &properties);
        if (result == 0 && properties != message->properties_size) {
            errno = EPROTO;
            result = -1;
        }
    }
    if (result == 0)
        result = read_exact(fd, bytes, message->properties_size + message->body_size);
    int error = errno;
    close(fd);
    if (result < 0)
        errno = error;
    return result;
}

int spool_ack(struct spool *spool, struct stored_message *message)
{
    char name[MESSAGE_NAME_SIZE];
    message_name(name, message->serial, message->properties_size);
    if (unlinkat(spool->fd, name, 0) < 0)
        return -1;
    sync_directory(spool->fd);
    spool->count--;
    spool->bytes -= message->body_size + message->properties_size;
    free(message);
    return 0;
}
