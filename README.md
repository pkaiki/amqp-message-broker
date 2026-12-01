# AMQP message broker

A small Linux broker written in C for a subset of AMQP 0-9-1. Clients declare
named queues, publish through the default exchange, and consume in round-robin
order among available subscribers.

## Build and run

Use a C compiler and Make on Linux.

```sh
make
./program 5672
```

The broker listens on `127.0.0.1` by default. Pass an IPv4 address as the second
argument to bind to a different interface. The demo credentials are
`guest` / `guest` using PLAIN over TCP. Use the `/` virtual host and disable
heartbeats in the client.

### Try it with Pika

With the broker running and Pika installed in your Python environment, run:

```python
import pika

params = pika.ConnectionParameters(host="127.0.0.1", port=5672, heartbeat=0)
with pika.BlockingConnection(params) as connection:
    channel = connection.channel()
    channel.queue_declare(queue="demo")
    channel.basic_publish(exchange="", routing_key="demo", body=b"Hello, broker!")

    method, _, body = next(channel.consume("demo", inactivity_timeout=5))
    if method is None:
        raise RuntimeError("No message arrived")
    print(body.decode())
    channel.basic_ack(method.delivery_tag)
    channel.cancel()
```

## Delivery and storage

- Each connection supports channel 1 and one consumer. A consumer waiting for
  an acknowledgement has one message in flight. If the consumer disconnects,
  the broker can redeliver that message. Use idempotent handlers when repeats
  matter.
- An empty exchange name routes to the queue with the matching routing key.
  An unroutable publication requests a `Basic.Return` by setting `mandatory`.
- The broker stores every named queue and its pending messages under
  `filas/<queue>/messages/`, relative to the working directory. Keep that
  directory to recover pending messages across restarts. `make clean` removes
  build artifacts and preserves queue data.
- On first access to an older queue, the broker imports the pending records
  identified by `queue_size` from its legacy `queue` file. Both original files
  stay in place. If the legacy data is incomplete, the broker reports a
  storage error and leaves it available for recovery.
- The broker accepts up to 128 concurrent connections and opens up to 128
  queues per run. Each queue can hold up to 4,096 messages or 64 MiB of
  message content. Individual message bodies can be up to 1 MiB. Encoded
  properties can be up to 4,076 bytes so they fit in the minimum AMQP frame.

The implemented queue operations are declare and passive lookup. Basic
operations include publish, consume, cancel, and acknowledgement, with
optional automatic acknowledgement. The broker preserves message properties
such as content type and headers through delivery and restart. Features such
as expiry, queue deletion, and publisher confirms are outside this subset.

## Test

```sh
make test
```

The tests use Python 3's standard library. They launch a broker using a
temporary queue directory and cover binary delivery, round robin, cancellation,
concurrent publishing, and recovery after a crash.

## Project notes

Rafael Kaiki Sesoko ([kaiki.sesoko@gmail.com](mailto:kaiki.sesoko@gmail.com))
wrote the original project. The [original slides](redes_slides.pdf) describe
its process-and-FIFO design. The current broker uses connection threads,
an on-disk spool, and synchronized consumer assignment.

[AMQP 0-9-1 protocol specification](https://www.rabbitmq.com/amqp-0-9-1-protocol)
