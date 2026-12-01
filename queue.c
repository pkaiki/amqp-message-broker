#include "queue.h"

bool queue_parse_declare(struct amqp_args args, struct amqp_queue_declaration *declaration)
{
    const uint8_t *ticket = amqp_take(&args, 2);
    if (!ticket || amqp_get_u16(ticket) != 0 ||
        !amqp_take_shortstr(&args, declaration->name))
        return false;

    const uint8_t *flags = amqp_take(&args, 1);
    /* Accept passive, durable and no-wait. All queues in this broker persist. */
    if (!flags || (*flags & ~0x13) || !amqp_empty_table(args))
        return false;
    declaration->passive = (*flags & 0x01) != 0;
    declaration->no_wait = (*flags & 0x10) != 0;
    return true;
}

int queue_declare_ok(int fd, uint16_t channel, const char *name,
                     const struct broker_queue_info *info)
{
    uint8_t fields[1 + AMQP_SHORTSTR_MAX + 8];
    size_t offset = amqp_put_shortstr(fields, name);
    amqp_put_u32(fields + offset, info->ready);
    amqp_put_u32(fields + offset + 4, info->consumers);
    return amqp_write_method(fd, channel, AMQP_QUEUE, QUEUE_DECLARE_OK,
                             fields, offset + 8);
}
