#include "basic.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

#define BASIC_CONTENT_HEADER_SIZE 14U

bool basic_parse_consume(struct amqp_args args, struct amqp_subscription *request)
{
    const uint8_t *ticket = amqp_take(&args, 2);
    if (!ticket || amqp_get_u16(ticket) != 0 ||
        !amqp_take_shortstr(&args, request->queue) ||
        !amqp_take_shortstr(&args, request->tag))
        return false;

    const uint8_t *flags = amqp_take(&args, 1);
    /* Support no-ack (bit 1) and no-wait (bit 3). */
    if (!flags || (*flags & ~0x0a) || !amqp_empty_table(args))
        return false;
    request->no_ack = (*flags & 0x02) != 0;
    request->no_wait = (*flags & 0x08) != 0;
    return true;
}

bool basic_parse_publish(struct amqp_args args, char queue[AMQP_SHORTSTR_MAX + 1])
{
    const uint8_t *ticket = amqp_take(&args, 2);
    char exchange[AMQP_SHORTSTR_MAX + 1];
    return ticket && amqp_get_u16(ticket) == 0 &&
           amqp_take_shortstr(&args, exchange) && exchange[0] == '\0' &&
           amqp_take_shortstr(&args, queue) && args.left == 1 && args.next[0] == 0;
}

int basic_read_content(int fd, uint32_t frame_max, uint16_t channel,
                       struct amqp_frame *frame, uint8_t **body, uint32_t *size)
{
    if (amqp_read_frame(fd, frame_max, frame) < 0)
        return -1;
    if (frame->type != AMQP_CONTENT_HEADER || frame->channel != channel ||
        frame->size < BASIC_CONTENT_HEADER_SIZE ||
        amqp_get_u16(frame->payload) != AMQP_BASIC ||
        amqp_get_u16(frame->payload + 2) != 0) {
        errno = EPROTO;
        return -1;
    }
    uint64_t length = amqp_get_u64(frame->payload + 4);
    if (length > BROKER_MAX_BODY_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    uint8_t *bytes = length != 0 ? malloc((size_t)length) : NULL;
    if (length != 0 && !bytes)
        return -1;
    uint32_t offset = 0;
    while (offset < length) {
        if (amqp_read_frame(fd, frame_max, frame) < 0) {
            free(bytes);
            return -1;
        }
        if (frame->type != AMQP_CONTENT_BODY || frame->channel != channel ||
            frame->size == 0 || frame->size > length - offset) {
            free(bytes);
            errno = EPROTO;
            return -1;
        }
        memcpy(bytes + offset, frame->payload, frame->size);
        offset += frame->size;
    }

    *body = bytes;
    *size = (uint32_t)length;
    return 0;
}

int basic_consume_ok(int fd, uint16_t channel, const char *tag)
{
    uint8_t fields[1 + AMQP_SHORTSTR_MAX];
    size_t size = amqp_put_shortstr(fields, tag);
    return amqp_write_method(fd, channel, AMQP_BASIC, BASIC_CONSUME_OK, fields, size);
}

int basic_deliver(int fd, uint32_t frame_max, uint16_t channel,
                  const struct amqp_subscription *subscription,
                  uint64_t tag, const struct broker_delivery *message)
{
    uint8_t fields[2 * (1 + AMQP_SHORTSTR_MAX) + 10];
    size_t offset = amqp_put_shortstr(fields, subscription->tag);
    amqp_put_u64(fields + offset, tag);
    offset += 8;
    fields[offset++] = message->redelivered;
    fields[offset++] = 0; /* The default exchange. */
    offset += amqp_put_shortstr(fields + offset, subscription->queue);

    uint8_t header[BASIC_CONTENT_HEADER_SIZE] = {0};
    amqp_put_u16(header, AMQP_BASIC);
    amqp_put_u64(header + 4, message->size);
    if (amqp_write_method(fd, channel, AMQP_BASIC, BASIC_DELIVER, fields, offset) < 0 ||
        amqp_write_frame(fd, AMQP_CONTENT_HEADER, channel, header, sizeof(header)) < 0)
        return -1;

    const uint32_t max_payload = frame_max - AMQP_FRAME_OVERHEAD;
    for (uint32_t sent = 0; sent < message->size;) {
        uint32_t amount = message->size - sent;
        if (amount > max_payload)
            amount = max_payload;
        if (amqp_write_frame(fd, AMQP_CONTENT_BODY, channel,
                             message->body + sent, amount) < 0)
            return -1;
        sent += amount;
    }
    return 0;
}
