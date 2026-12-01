#include "basic.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

#define BASIC_CONTENT_PREFIX 12U

_Static_assert(BASIC_CONTENT_PREFIX + BROKER_MAX_PROPERTIES_SIZE + AMQP_FRAME_OVERHEAD
               == AMQP_MIN_FRAME_SIZE, "properties must fit in the minimum frame size");

static bool valid_properties(const uint8_t *bytes, uint32_t size)
{
    enum { SHORTSTR, TABLE, OCTET, TIMESTAMP };
    static const uint8_t types[] = {
        SHORTSTR, SHORTSTR, TABLE,   /* content-type, content-encoding, headers */
        OCTET, OCTET,               /* delivery-mode, priority */
        SHORTSTR, SHORTSTR, SHORTSTR, SHORTSTR, /* correlation-id through message-id */
        TIMESTAMP,
        SHORTSTR, SHORTSTR, SHORTSTR, SHORTSTR, /* type through cluster-id */
    };
    uint16_t flags = amqp_get_u16(bytes);
    if (flags & 3)
        return false;

    struct amqp_args args = { .next = bytes + 2, .left = size - 2 };
    for (size_t i = 0; i < sizeof(types); i++) {
        if (!(flags & (0x8000U >> i)))
            continue;
        if (types[i] == SHORTSTR) {
            char text[AMQP_SHORTSTR_MAX + 1];
            if (!amqp_take_shortstr(&args, text))
                return false;
        } else if (types[i] == TABLE) {
            uint32_t table_size;
            if (!amqp_take_longstr(&args, &table_size))
                return false;
        } else if (!amqp_take(&args, types[i] == OCTET ? 1 : 8)) {
            return false;
        }
    }
    return args.left == 0;
}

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

bool basic_parse_publish(struct amqp_args args, struct amqp_publication *request)
{
    const uint8_t *ticket = amqp_take(&args, 2);
    if (!ticket || amqp_get_u16(ticket) != 0 ||
        !amqp_take_shortstr(&args, request->exchange) ||
        !amqp_take_shortstr(&args, request->routing_key) ||
        args.left != 1 || (args.next[0] & ~1))
        return false;
    request->mandatory = (args.next[0] & 1) != 0;
    return true;
}

int basic_read_content(int fd, uint32_t frame_max, uint16_t channel,
                       struct amqp_frame *frame, struct message_content *message)
{
    if (amqp_read_frame(fd, frame_max, frame) < 0)
        return -1;
    if (frame->type != AMQP_CONTENT_HEADER || frame->channel != channel ||
        frame->size < BASIC_CONTENT_PREFIX + 2 ||
        amqp_get_u16(frame->payload) != AMQP_BASIC ||
        amqp_get_u16(frame->payload + 2) != 0) {
        errno = EPROTO;
        return -1;
    }
    uint64_t length = amqp_get_u64(frame->payload + 4);
    uint32_t properties_size = frame->size - BASIC_CONTENT_PREFIX;
    if (length > BROKER_MAX_BODY_SIZE || properties_size > BROKER_MAX_PROPERTIES_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }
    const uint8_t *properties = frame->payload + BASIC_CONTENT_PREFIX;
    if (!valid_properties(properties, properties_size)) {
        errno = EPROTO;
        return -1;
    }
    if (properties_size == 2)
        properties_size = 0; /* Empty property flags use the body-only spool format. */

    size_t size = (size_t)length + properties_size;
    uint8_t *bytes = size != 0 ? malloc(size) : NULL;
    if (size != 0 && !bytes)
        return -1;
    if (properties_size != 0)
        memcpy(bytes, properties, properties_size);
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
        memcpy(bytes + properties_size + offset, frame->payload, frame->size);
        offset += frame->size;
    }

    *message = (struct message_content){
        .bytes = bytes,
        .properties_size = properties_size,
        .body_size = (uint32_t)length,
    };
    return 0;
}

int basic_consumer_reply(int fd, uint16_t channel, uint16_t method, const char *tag)
{
    uint8_t fields[1 + AMQP_SHORTSTR_MAX];
    size_t size = amqp_put_shortstr(fields, tag);
    return amqp_write_method(fd, channel, AMQP_BASIC, method, fields, size);
}

static int write_content(int fd, uint32_t frame_max, uint16_t channel,
                         const struct message_content *content)
{
    uint8_t header[BASIC_CONTENT_PREFIX + BROKER_MAX_PROPERTIES_SIZE];
    amqp_put_u16(header, AMQP_BASIC);
    amqp_put_u16(header + 2, 0); /* Weight. */
    amqp_put_u64(header + 4, content->body_size);
    uint32_t header_size = BASIC_CONTENT_PREFIX + 2;
    if (content->properties_size == 0) {
        amqp_put_u16(header + BASIC_CONTENT_PREFIX, 0);
    } else {
        memcpy(header + BASIC_CONTENT_PREFIX, content->bytes, content->properties_size);
        header_size = BASIC_CONTENT_PREFIX + content->properties_size;
    }
    if (amqp_write_frame(fd, AMQP_CONTENT_HEADER, channel, header, header_size) < 0)
        return -1;

    const uint32_t max_payload = frame_max - AMQP_FRAME_OVERHEAD;
    for (uint32_t sent = 0; sent < content->body_size;) {
        uint32_t amount = content->body_size - sent;
        if (amount > max_payload)
            amount = max_payload;
        if (amqp_write_frame(fd, AMQP_CONTENT_BODY, channel,
                             content->bytes + content->properties_size + sent, amount) < 0)
            return -1;
        sent += amount;
    }
    return 0;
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

    if (amqp_write_method(fd, channel, AMQP_BASIC, BASIC_DELIVER, fields, offset) < 0)
        return -1;
    return write_content(fd, frame_max, channel, &message->content);
}

int basic_return_unroutable(int fd, uint32_t frame_max, uint16_t channel,
                            const char *routing_key, const struct message_content *content)
{
    static const char reason[] = "NO_ROUTE";
    uint8_t fields[2 + sizeof(reason) + 1 + 1 + AMQP_SHORTSTR_MAX];
    amqp_put_u16(fields, 312);
    size_t offset = 2 + amqp_put_shortstr(fields + 2, reason);
    fields[offset++] = 0; /* The default exchange. */
    offset += amqp_put_shortstr(fields + offset, routing_key);
    if (amqp_write_method(fd, channel, AMQP_BASIC, BASIC_RETURN, fields, offset) < 0)
        return -1;
    return write_content(fd, frame_max, channel, content);
}
