#pragma once

#include "frame.h"

enum connection_method {
    CONNECTION_START = 10,
    CONNECTION_START_OK = 11,
    CONNECTION_TUNE = 30,
    CONNECTION_TUNE_OK = 31,
    CONNECTION_OPEN = 40,
    CONNECTION_OPEN_OK = 41,
    CONNECTION_CLOSE = 50,
    CONNECTION_CLOSE_OK = 51,
};

int amqp_negotiate(int fd, struct amqp_frame *frame, uint32_t *frame_max);
bool amqp_valid_close(struct amqp_args args);
int amqp_write_close(int fd, uint16_t channel, uint16_t code, const char *reason,
                     uint16_t failed_class, uint16_t failed_method);
int read_connection_close(int fd);
int connection_close_ok(int fd);
