#include "connection.h"
#include "protocol_header.h"

#include <string.h>

static int read_connection_method(int fd, uint32_t frame_max, struct amqp_frame *frame,
                                  uint16_t method)
{
    if (amqp_read_frame(fd, frame_max, frame) < 0 ||
        !amqp_method_is(frame, 0, AMQP_CONNECTION, method))
        return -1;
    return 0;
}

static bool authenticate(struct amqp_args args)
{
    static const char guest[] = "\0guest\0guest";
    char mechanism[AMQP_SHORTSTR_MAX + 1];
    char locale[AMQP_SHORTSTR_MAX + 1];
    uint32_t size;
    if (!amqp_take_longstr(&args, &size) || /* Client properties. */
        !amqp_take_shortstr(&args, mechanism) || strcmp(mechanism, "PLAIN") != 0)
        return false;
    const uint8_t *response = amqp_take_longstr(&args, &size);
    return response && size == sizeof(guest) - 1 &&
           memcmp(response, guest, size) == 0 &&
           amqp_take_shortstr(&args, locale) && strcmp(locale, "en_US") == 0 &&
           args.left == 0;
}

static bool open_root_vhost(struct amqp_args args)
{
    char vhost[AMQP_SHORTSTR_MAX + 1];
    char reserved[AMQP_SHORTSTR_MAX + 1];
    if (!amqp_take_shortstr(&args, vhost) || strcmp(vhost, "/") != 0 ||
        !amqp_take_shortstr(&args, reserved))
        return false;
    return amqp_take(&args, 1) && args.left == 0;
}

int amqp_negotiate(int fd, struct amqp_frame *frame, uint32_t *frame_max)
{
    static const char start_fields[] =
        "\x00\x09"                  /* Protocol version 0-9. */
        "\x00\x00\x00\x00"          /* Server properties. */
        "\x00\x00\x00\x05" "PLAIN"  /* Authentication mechanisms. */
        "\x00\x00\x00\x05" "en_US"; /* Locales. */
    if (protocol_header(fd) < 0 ||
        amqp_write_method(fd, 0, AMQP_CONNECTION, CONNECTION_START,
                          start_fields, sizeof(start_fields) - 1) < 0 ||
        read_connection_method(fd, AMQP_MIN_FRAME_SIZE, frame, CONNECTION_START_OK) < 0)
        return -1;

    if (!authenticate(amqp_method_args(frame))) {
        amqp_write_close(fd, 0, 403, "ACCESS_REFUSED - use PLAIN with guest/guest",
                         AMQP_CONNECTION, CONNECTION_START_OK);
        return -1;
    }

    uint8_t tune[8] = {0};
    amqp_put_u16(tune, 1);
    amqp_put_u32(tune + 2, AMQP_MAX_FRAME_SIZE);
    if (amqp_write_method(fd, 0, AMQP_CONNECTION, CONNECTION_TUNE, tune, sizeof(tune)) < 0 ||
        read_connection_method(fd, AMQP_MIN_FRAME_SIZE, frame, CONNECTION_TUNE_OK) < 0)
        return -1;

    struct amqp_args options = amqp_method_args(frame);
    if (options.left != sizeof(tune) || amqp_get_u16(options.next) != 1 ||
        amqp_get_u16(options.next + 6) != 0)
        return -1;
    uint32_t requested = amqp_get_u32(options.next + 2);
    if (requested < AMQP_MIN_FRAME_SIZE || requested > AMQP_MAX_FRAME_SIZE)
        return -1;
    *frame_max = requested;

    if (read_connection_method(fd, *frame_max, frame, CONNECTION_OPEN) < 0)
        return -1;
    if (!open_root_vhost(amqp_method_args(frame))) {
        amqp_write_close(fd, 0, 403, "ACCESS_REFUSED - only the / virtual host is available",
                         AMQP_CONNECTION, CONNECTION_OPEN);
        return -1;
    }

    const uint8_t reserved = 0;
    return amqp_write_method(fd, 0, AMQP_CONNECTION, CONNECTION_OPEN_OK,
                             &reserved, sizeof(reserved));
}

bool amqp_valid_close(struct amqp_args args)
{
    char reason[AMQP_SHORTSTR_MAX + 1];
    return amqp_take(&args, 2) && amqp_take_shortstr(&args, reason) && args.left == 4;
}

int amqp_write_close(int fd, uint16_t channel, uint16_t code, const char *reason,
                     uint16_t failed_class, uint16_t failed_method)
{
    uint8_t fields[2 + 1 + AMQP_SHORTSTR_MAX + 4];
    amqp_put_u16(fields, code);
    size_t offset = 2 + amqp_put_shortstr(fields + 2, reason);
    amqp_put_u16(fields + offset, failed_class);
    amqp_put_u16(fields + offset + 2, failed_method);

    uint16_t class_id = channel == 0 ? AMQP_CONNECTION : AMQP_CHANNEL;
    uint16_t method = channel == 0 ? CONNECTION_CLOSE : 40;
    return amqp_write_method(fd, channel, class_id, method, fields, offset + 4);
}

int read_connection_close(int fd)
{
    struct amqp_frame frame;
    return read_connection_method(fd, AMQP_MAX_FRAME_SIZE, &frame, CONNECTION_CLOSE) == 0 &&
           amqp_valid_close(amqp_method_args(&frame)) ? 0 : -1;
}

int connection_close_ok(int fd)
{
    return amqp_write_method(fd, 0, AMQP_CONNECTION, CONNECTION_CLOSE_OK, NULL, 0);
}
