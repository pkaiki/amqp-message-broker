#pragma once

#include "frame.h"
#include "program.h"

enum queue_method {
    QUEUE_DECLARE = 10,
    QUEUE_DECLARE_OK = 11,
};

struct amqp_queue_declaration {
    char name[AMQP_SHORTSTR_MAX + 1];
    bool passive;
    bool no_wait;
};

bool queue_parse_declare(struct amqp_args args, struct amqp_queue_declaration *declaration);
int queue_declare_ok(int fd, uint16_t channel, const char *name,
                     const struct broker_queue_info *info);
