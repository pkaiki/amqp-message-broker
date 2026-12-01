#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define AMQP_MIN_FRAME_SIZE 4096U
#define AMQP_MAX_FRAME_SIZE 131072U
#define AMQP_FRAME_OVERHEAD 8U
#define AMQP_SHORTSTR_MAX 255U

enum amqp_frame_type {
    AMQP_METHOD = 1,
    AMQP_CONTENT_HEADER = 2,
    AMQP_CONTENT_BODY = 3,
    AMQP_HEARTBEAT = 8,
};

enum amqp_class {
    AMQP_CONNECTION = 10,
    AMQP_CHANNEL = 20,
    AMQP_QUEUE = 50,
    AMQP_BASIC = 60,
};

enum channel_method {
    CHANNEL_OPEN = 10,
    CHANNEL_OPEN_OK = 11,
    CHANNEL_CLOSE = 40,
    CHANNEL_CLOSE_OK = 41,
};

struct amqp_frame {
    uint8_t type;
    uint16_t channel;
    uint32_t size;
    uint8_t payload[AMQP_MAX_FRAME_SIZE - AMQP_FRAME_OVERHEAD];
};

struct amqp_args {
    const uint8_t *next;
    size_t left;
};

uint16_t amqp_get_u16(const uint8_t *bytes);
uint32_t amqp_get_u32(const uint8_t *bytes);
uint64_t amqp_get_u64(const uint8_t *bytes);
void amqp_put_u16(uint8_t *bytes, uint16_t value);
void amqp_put_u32(uint8_t *bytes, uint32_t value);
void amqp_put_u64(uint8_t *bytes, uint64_t value);

const uint8_t *amqp_take(struct amqp_args *args, size_t size);
bool amqp_take_shortstr(struct amqp_args *args, char text[AMQP_SHORTSTR_MAX + 1]);
const uint8_t *amqp_take_longstr(struct amqp_args *args, uint32_t *size);
bool amqp_empty_table(struct amqp_args args);
size_t amqp_put_shortstr(uint8_t *bytes, const char *text);

int amqp_read_frame(int fd, uint32_t frame_max, struct amqp_frame *frame);
bool amqp_method_is(const struct amqp_frame *frame, uint16_t channel,
                    uint16_t class_id, uint16_t method_id);
/* The caller must first check that this is a method frame. */
struct amqp_args amqp_method_args(const struct amqp_frame *frame);
int amqp_write_frame(int fd, uint8_t type, uint16_t channel,
                     const void *payload, uint32_t size);
int amqp_write_method(int fd, uint16_t channel, uint16_t class_id,
                      uint16_t method_id, const void *args, uint32_t size);
