#include "frame.h"
#include "operations.h"

#include <errno.h>
#include <string.h>
#include <sys/uio.h>

#define FRAME_END 0xce
#define METHOD_PREFIX_SIZE 4U

uint16_t amqp_get_u16(const uint8_t *bytes)
{
    return (uint16_t)((uint16_t)bytes[0] << 8 | bytes[1]);
}

uint32_t amqp_get_u32(const uint8_t *bytes)
{
    return (uint32_t)amqp_get_u16(bytes) << 16 | amqp_get_u16(bytes + 2);
}

uint64_t amqp_get_u64(const uint8_t *bytes)
{
    return (uint64_t)amqp_get_u32(bytes) << 32 | amqp_get_u32(bytes + 4);
}

void amqp_put_u16(uint8_t *bytes, uint16_t value)
{
    bytes[0] = (uint8_t)(value >> 8);
    bytes[1] = (uint8_t)value;
}

void amqp_put_u32(uint8_t *bytes, uint32_t value)
{
    amqp_put_u16(bytes, (uint16_t)(value >> 16));
    amqp_put_u16(bytes + 2, (uint16_t)value);
}

void amqp_put_u64(uint8_t *bytes, uint64_t value)
{
    amqp_put_u32(bytes, (uint32_t)(value >> 32));
    amqp_put_u32(bytes + 4, (uint32_t)value);
}

const uint8_t *amqp_take(struct amqp_args *args, size_t size)
{
    if (size > args->left)
        return NULL;
    const uint8_t *bytes = args->next;
    args->next += size;
    args->left -= size;
    return bytes;
}

bool amqp_take_shortstr(struct amqp_args *args, char text[AMQP_SHORTSTR_MAX + 1])
{
    const uint8_t *size = amqp_take(args, 1);
    if (!size)
        return false;
    const uint8_t *value = amqp_take(args, *size);
    if (!value || memchr(value, '\0', *size))
        return false;
    memcpy(text, value, *size);
    text[*size] = '\0';
    return true;
}

const uint8_t *amqp_take_longstr(struct amqp_args *args, uint32_t *size)
{
    const uint8_t *length = amqp_take(args, 4);
    if (!length)
        return NULL;
    *size = amqp_get_u32(length);
    return amqp_take(args, *size);
}

size_t amqp_put_shortstr(uint8_t *bytes, const char *text)
{
    size_t size = strlen(text);
    bytes[0] = (uint8_t)size;
    memcpy(bytes + 1, text, size);
    return size + 1;
}

int amqp_read_frame(int fd, uint32_t frame_max, struct amqp_frame *frame)
{
    uint8_t header[AMQP_FRAME_OVERHEAD - 1];
    uint8_t end;
    if (read_exact(fd, header, sizeof(header)) < 0)
        return -1;

    frame->type = header[0];
    frame->channel = amqp_get_u16(header + 1);
    frame->size = amqp_get_u32(header + 3);
    if (frame_max < AMQP_FRAME_OVERHEAD ||
        frame->size > frame_max - AMQP_FRAME_OVERHEAD ||
        frame->size > sizeof(frame->payload) ||
        (frame->type == AMQP_METHOD && frame->size < METHOD_PREFIX_SIZE)) {
        errno = EPROTO;
        return -1;
    }
    if (read_exact(fd, frame->payload, frame->size) < 0 ||
        read_exact(fd, &end, sizeof(end)) < 0)
        return -1;
    if (end != FRAME_END) {
        errno = EPROTO;
        return -1;
    }
    return 0;
}

bool amqp_method_is(const struct amqp_frame *frame, uint16_t channel,
                    uint16_t class_id, uint16_t method_id)
{
    return frame->type == AMQP_METHOD && frame->channel == channel &&
           amqp_get_u16(frame->payload) == class_id &&
           amqp_get_u16(frame->payload + 2) == method_id;
}

struct amqp_args amqp_method_args(const struct amqp_frame *frame)
{
    return (struct amqp_args){
        .next = frame->payload + METHOD_PREFIX_SIZE,
        .left = frame->size - METHOD_PREFIX_SIZE,
    };
}

static int write_frame(int fd, uint8_t type, uint16_t channel, uint8_t *prefix,
                       uint32_t prefix_size, const void *payload, uint32_t size)
{
    if (size > AMQP_MAX_FRAME_SIZE - AMQP_FRAME_OVERHEAD - prefix_size) {
        errno = EMSGSIZE;
        return -1;
    }
    uint8_t header[AMQP_FRAME_OVERHEAD - 1] = { type };
    uint8_t end = FRAME_END;
    amqp_put_u16(header + 1, channel);
    amqp_put_u32(header + 3, prefix_size + size);
    struct iovec buffers[] = {
        { .iov_base = header, .iov_len = sizeof(header) },
        { .iov_base = prefix, .iov_len = prefix_size },
        { .iov_base = (void *)payload, .iov_len = size },
        { .iov_base = &end, .iov_len = sizeof(end) },
    };
    struct iovec *next = buffers;
    struct iovec *limit = buffers + sizeof(buffers) / sizeof(*buffers);
    while (next < limit) {
        ssize_t written = writev(fd, next, (int)(limit - next));
        if (written < 0 && errno == EINTR)
            continue;
        if (written <= 0) {
            if (written == 0)
                errno = EIO;
            return -1;
        }
        size_t used = (size_t)written;
        while (next < limit && used >= next->iov_len) {
            used -= next->iov_len;
            next++;
        }
        if (next < limit) {
            next->iov_base = (uint8_t *)next->iov_base + used;
            next->iov_len -= used;
        }
    }
    return 0;
}

int amqp_write_frame(int fd, uint8_t type, uint16_t channel,
                     const void *payload, uint32_t size)
{
    return write_frame(fd, type, channel, NULL, 0, payload, size);
}

int amqp_write_method(int fd, uint16_t channel, uint16_t class_id,
                      uint16_t method_id, const void *args, uint32_t size)
{
    uint8_t prefix[METHOD_PREFIX_SIZE];
    amqp_put_u16(prefix, class_id);
    amqp_put_u16(prefix + 2, method_id);
    return write_frame(fd, AMQP_METHOD, channel, prefix, sizeof(prefix), args, size);
}

/* Adapter for the original one-operation session. */
int read_AMQP_frame(int fd, char data[])
{
    struct amqp_frame frame;
    if (amqp_read_frame(fd, AMQP_MAX_FRAME_SIZE, &frame) < 0)
        return -1;

    if (frame.type == AMQP_CONTENT_BODY) {
        if (frame.size > MAXLINE)
            return -1;
        memcpy(data, frame.payload, frame.size);
        data[frame.size] = '\0';
        return 0;
    }
    int operation;
    if (amqp_method_is(&frame, 1, AMQP_QUEUE, 10))
        operation = 1;
    else if (amqp_method_is(&frame, 1, AMQP_BASIC, 20))
        operation = 2;
    else if (amqp_method_is(&frame, 1, AMQP_BASIC, 40))
        operation = 3;
    else if (amqp_method_is(&frame, 1, AMQP_BASIC, 80))
        return 4;
    else
        return 0;

    struct amqp_args args = amqp_method_args(&frame);
    if (!amqp_take(&args, 2))
        return -1;
    if (operation == 3 && (!amqp_take_shortstr(&args, data) || data[0]))
        return -1;
    return amqp_take_shortstr(&args, data) ? operation : -1;
}
