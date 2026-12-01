#include "start.h"

#include "basic.h"
#include "connection.h"
#include "frame.h"
#include "program.h"
#include "queue.h"

#include <errno.h>
#include <inttypes.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define SESSION_CHANNEL 1U
#define METHOD_KEY(class_id, method_id) ((uint32_t)(class_id) << 16 | (method_id))

enum channel_state { CHANNEL_CLOSED, CHANNEL_OPENED, CHANNEL_CLOSING };

struct session {
    struct broker *broker;
    int fd;
    uint32_t frame_max;
    enum channel_state channel;
    struct broker_consumer consumer;
    struct amqp_subscription subscription;
    uint64_t delivery_tag;
    uint64_t consumer_sequence;
    bool awaiting_ack;
};

static void reset_channel(struct session *session)
{
    broker_unsubscribe(session->broker, &session->consumer, false);
    session->awaiting_ack = false;
    session->delivery_tag = 0;
    session->channel = CHANNEL_CLOSED;
}

static int channel_error(struct session *session, uint16_t code, const char *reason,
                         uint16_t class_id, uint16_t method_id)
{
    reset_channel(session);
    session->channel = CHANNEL_CLOSING;
    return amqp_write_close(session->fd, SESSION_CHANNEL, code, reason, class_id, method_id);
}

static int connection_error(struct session *session, uint16_t code, const char *reason,
                            uint16_t class_id, uint16_t method_id)
{
    reset_channel(session);
    amqp_write_close(session->fd, 0, code, reason, class_id, method_id);
    return -1;
}

static int storage_error(struct session *session, uint16_t class_id, uint16_t method_id)
{
    int error = errno;
    switch (error) {
    case ENOENT:
    case ENOTDIR:
        return channel_error(session, 404, "NOT_FOUND - queue does not exist",
                             class_id, method_id);
    case EINVAL:
        return channel_error(session, 406, "PRECONDITION_FAILED - invalid queue name",
                             class_id, method_id);
    case ENOSPC:
        return channel_error(session, 406, "PRECONDITION_FAILED - queue storage limit",
                             class_id, method_id);
    default:
        fprintf(stderr, "Queue storage: %s\n", strerror(error));
        return connection_error(session, 541, "INTERNAL_ERROR - queue storage failed",
                                class_id, method_id);
    }
}

static int declare_queue(struct session *session, struct amqp_args args)
{
    struct amqp_queue_declaration declaration;
    if (!queue_parse_declare(args, &declaration))
        return channel_error(session, 406, "PRECONDITION_FAILED - unsupported queue options",
                             AMQP_QUEUE, QUEUE_DECLARE);

    struct broker_queue_info info;
    if (broker_declare(session->broker, declaration.name, !declaration.passive, &info) < 0)
        return storage_error(session, AMQP_QUEUE, QUEUE_DECLARE);
    if (declaration.no_wait)
        return 0;
    return queue_declare_ok(session->fd, SESSION_CHANNEL, declaration.name, &info);
}

static int subscribe(struct session *session, struct amqp_args args)
{
    struct amqp_subscription subscription;
    if (!basic_parse_consume(args, &subscription) || session->consumer.queue)
        return channel_error(session, 406, "PRECONDITION_FAILED - one consumer with supported options",
                             AMQP_BASIC, BASIC_CONSUME);

    if (subscription.tag[0] == '\0') {
        snprintf(subscription.tag, sizeof(subscription.tag),
                 "consumer-%" PRIu64, ++session->consumer_sequence);
    }
    if (broker_subscribe(session->broker, subscription.queue, session->fd, &session->consumer) < 0)
        return storage_error(session, AMQP_BASIC, BASIC_CONSUME);
    session->subscription = subscription;
    if (subscription.no_wait)
        return 0;
    return basic_consumer_reply(session->fd, SESSION_CHANNEL, BASIC_CONSUME_OK, subscription.tag);
}

static int cancel_consumer(struct session *session, struct amqp_args args)
{
    char tag[AMQP_SHORTSTR_MAX + 1];
    if (!amqp_take_shortstr(&args, tag) || args.left != 1 || (args.next[0] & ~1))
        return channel_error(session, 406, "PRECONDITION_FAILED - invalid cancel options",
                             AMQP_BASIC, BASIC_CANCEL);

    if (session->consumer.notify_fd >= 0 && strcmp(tag, session->subscription.tag) == 0) {
        /* Cancel stops future deliveries. The client can still ack a delivered message. */
        broker_unsubscribe(session->broker, &session->consumer, session->awaiting_ack);
    }
    if (args.next[0] != 0)
        return 0;
    return basic_consumer_reply(session->fd, SESSION_CHANNEL, BASIC_CANCEL_OK, tag);
}

static int publish(struct session *session, struct amqp_args args, struct amqp_frame *frame)
{
    struct amqp_publication publication;
    if (!basic_parse_publish(args, &publication))
        return channel_error(session, 406, "PRECONDITION_FAILED - unsupported publish options",
                             AMQP_BASIC, BASIC_PUBLISH);
    if (publication.exchange[0] != '\0')
        return channel_error(session, 404, "NOT_FOUND - only the default exchange exists",
                             AMQP_BASIC, BASIC_PUBLISH);

    struct message_content content;
    if (basic_read_content(session->fd, session->frame_max, SESSION_CHANNEL, frame, &content) < 0) {
        if (errno == EMSGSIZE)
            return channel_error(session, 311, "CONTENT_TOO_LARGE - message body or properties exceed limit",
                                 AMQP_BASIC, BASIC_PUBLISH);
        if (errno == EPROTO)
            return connection_error(session, 505, "UNEXPECTED_FRAME - invalid publish content",
                                    AMQP_BASIC, BASIC_PUBLISH);
        return -1;
    }

    int result = broker_publish(session->broker, publication.routing_key, &content);
    if (result < 0) {
        if (errno == ENOENT || errno == ENOTDIR) {
            result = publication.mandatory ?
                basic_return_unroutable(session->fd, session->frame_max, SESSION_CHANNEL,
                                        publication.routing_key, &content) : 0;
        } else {
            result = storage_error(session, AMQP_BASIC, BASIC_PUBLISH);
        }
    }
    free(content.bytes);
    return result;
}

static int acknowledge(struct session *session, struct amqp_args args)
{
    if (args.left != 9 || (args.next[8] & ~1))
        return channel_error(session, 406, "PRECONDITION_FAILED - invalid acknowledgement",
                             AMQP_BASIC, BASIC_ACK);

    const uint64_t tag = amqp_get_u64(args.next);
    const bool all = tag == 0 && args.next[8] == 1;
    if (all && !session->awaiting_ack)
        return 0;
    if (!session->awaiting_ack || (!all && tag != session->delivery_tag))
        return channel_error(session, 406, "PRECONDITION_FAILED - unknown delivery tag",
                             AMQP_BASIC, BASIC_ACK);

    if (broker_ack(session->broker, &session->consumer) < 0)
        return storage_error(session, AMQP_BASIC, BASIC_ACK);
    session->awaiting_ack = false;
    return 0;
}

static int deliver(struct session *session)
{
    struct broker_delivery message;
    if (broker_receive(session->broker, &session->consumer, &message) < 0)
        return storage_error(session, AMQP_BASIC, BASIC_DELIVER);

    int result = basic_deliver(session->fd, session->frame_max, SESSION_CHANNEL,
                                &session->subscription, ++session->delivery_tag, &message);
    free(message.content.bytes);
    if (result < 0)
        return -1;
    if (!session->subscription.no_ack) {
        session->awaiting_ack = true;
        return 0;
    }
    if (broker_ack(session->broker, &session->consumer) < 0)
        return storage_error(session, AMQP_BASIC, BASIC_DELIVER);
    return 0;
}

static int handle_channel(struct session *session, struct amqp_frame *frame,
                          uint16_t class_id, uint16_t method_id, struct amqp_args args)
{
    uint32_t method = METHOD_KEY(class_id, method_id);
    if (session->channel == CHANNEL_CLOSING) {
        if (method == METHOD_KEY(AMQP_CHANNEL, CHANNEL_CLOSE_OK) && args.left == 0)
            session->channel = CHANNEL_CLOSED;
        return 0;
    }
    if (session->channel == CHANNEL_CLOSED) {
        if (method != METHOD_KEY(AMQP_CHANNEL, CHANNEL_OPEN) ||
            args.left != 1 || args.next[0] != 0)
            return connection_error(session, 504, "CHANNEL_ERROR - open channel 1 first",
                                    class_id, method_id);
        session->channel = CHANNEL_OPENED;
        const uint8_t reserved[4] = {0};
        return amqp_write_method(session->fd, SESSION_CHANNEL, AMQP_CHANNEL,
                                 CHANNEL_OPEN_OK, reserved, sizeof(reserved));
    }

    switch (method) {
    case METHOD_KEY(AMQP_CHANNEL, CHANNEL_CLOSE):
        if (!amqp_valid_close(args))
            return channel_error(session, 406, "PRECONDITION_FAILED - invalid channel close",
                                 class_id, method_id);
        reset_channel(session);
        return amqp_write_method(session->fd, SESSION_CHANNEL, AMQP_CHANNEL,
                                 CHANNEL_CLOSE_OK, NULL, 0);
    case METHOD_KEY(AMQP_QUEUE, QUEUE_DECLARE):
        return declare_queue(session, args);
    case METHOD_KEY(AMQP_BASIC, BASIC_CONSUME):
        return subscribe(session, args);
    case METHOD_KEY(AMQP_BASIC, BASIC_CANCEL):
        return cancel_consumer(session, args);
    case METHOD_KEY(AMQP_BASIC, BASIC_PUBLISH):
        return publish(session, args, frame);
    case METHOD_KEY(AMQP_BASIC, BASIC_ACK):
        return acknowledge(session, args);
    default:
        return channel_error(session, 406, "PRECONDITION_FAILED - unsupported channel method",
                             class_id, method_id);
    }
}

static int handle_frame(struct session *session, struct amqp_frame *frame)
{
    if (frame->type == AMQP_HEARTBEAT && frame->channel == 0 && frame->size == 0)
        return 0;
    if (frame->channel == SESSION_CHANNEL && session->channel == CHANNEL_CLOSING &&
        frame->type != AMQP_METHOD)
        return 0; /* Content frames already sent before the client saw Channel.Close. */
    if (frame->type != AMQP_METHOD || frame->channel > SESSION_CHANNEL)
        return connection_error(session, 505, "UNEXPECTED_FRAME - expected an AMQP method", 0, 0);

    uint16_t class_id = amqp_get_u16(frame->payload);
    uint16_t method_id = amqp_get_u16(frame->payload + 2);
    struct amqp_args args = amqp_method_args(frame);
    if (frame->channel == SESSION_CHANNEL)
        return handle_channel(session, frame, class_id, method_id, args);
    if (class_id == AMQP_CONNECTION && method_id == CONNECTION_CLOSE && amqp_valid_close(args)) {
        reset_channel(session);
        connection_close_ok(session->fd);
        return -1;
    }
    return connection_error(session, 503, "COMMAND_INVALID - unsupported connection method",
                            class_id, method_id);
}

void start(int fd, struct broker *broker)
{
    struct session session = { .fd = fd, .broker = broker, .consumer.notify_fd = -1 };
    struct amqp_frame frame;
    if (amqp_negotiate(fd, &frame, &session.frame_max) < 0)
        return;

    struct pollfd events[] = {
        { .fd = fd, .events = POLLIN },
        { .events = POLLIN },
    };
    for (;;) {
        events[1].fd = session.consumer.notify_fd;
        int ready = poll(events, 2, -1);
        if (ready < 0 && errno == EINTR)
            continue;
        if (ready < 0)
            break;

        if (events[0].revents & POLLIN) {
            if (amqp_read_frame(fd, session.frame_max, &frame) < 0 ||
                handle_frame(&session, &frame) < 0)
                break;
        } else if (events[0].revents) {
            break;
        }

        if (events[1].fd == session.consumer.notify_fd && (events[1].revents & POLLIN) &&
            deliver(&session) < 0)
            break;
    }
    reset_channel(&session);
}
