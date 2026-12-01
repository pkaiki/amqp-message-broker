#pragma once

#include "frame.h"
#include "program.h"

enum basic_method {
    BASIC_CONSUME = 20,
    BASIC_CONSUME_OK = 21,
    BASIC_CANCEL = 30,
    BASIC_CANCEL_OK = 31,
    BASIC_PUBLISH = 40,
    BASIC_RETURN = 50,
    BASIC_DELIVER = 60,
    BASIC_ACK = 80,
};

struct amqp_subscription {
    char queue[AMQP_SHORTSTR_MAX + 1];
    char tag[AMQP_SHORTSTR_MAX + 1];
    bool no_ack;
    bool no_wait;
};

bool basic_parse_consume(struct amqp_args args, struct amqp_subscription *request);
struct amqp_publication {
    char exchange[AMQP_SHORTSTR_MAX + 1];
    char routing_key[AMQP_SHORTSTR_MAX + 1];
    bool mandatory;
};

bool basic_parse_publish(struct amqp_args args, struct amqp_publication *request);
int basic_read_content(int fd, uint32_t frame_max, uint16_t channel,
                       struct amqp_frame *frame, struct message_content *message);
int basic_return_unroutable(int fd, uint32_t frame_max, uint16_t channel,
                            const char *routing_key, const struct message_content *content);
int basic_consumer_reply(int fd, uint16_t channel, uint16_t method, const char *tag);
int basic_deliver(int fd, uint32_t frame_max, uint16_t channel,
                  const struct amqp_subscription *subscription,
                  uint64_t tag, const struct broker_delivery *message);
