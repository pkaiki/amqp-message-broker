import socket
import struct
import subprocess
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from selectors import DefaultSelector, EVENT_READ

PROGRAM = Path(__file__).resolve().parents[1] / "program"
HOST = "127.0.0.1"
TIMEOUT = 5
PROTOCOL = b"AMQP\x00\x00\x09\x01"
NO_PROPERTIES = b"\x00\x00"
JSON_PROPERTIES = struct.pack("!H", 0x8080) + b"\x10application/json\x06test-1"
NORMAL_CLOSE = struct.pack("!HBHH", 200, 0, 0, 0)


def unused_port():
    with socket.socket() as reservation:
        reservation.bind((HOST, 0))
        return reservation.getsockname()[1]


def short(value):
    return bytes([len(value)]) + value


def long(value):
    return struct.pack("!I", len(value)) + value


def pack_frame(kind, channel, data):
    return struct.pack("!BHI", kind, channel, len(data)) + data + b"\xce"


class Client:
    def __init__(self, port, frame_max=4096, fragment_header=False):
        self.socket = socket.create_connection((HOST, port), timeout=TIMEOUT)
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.wire = self.socket.makefile("rb")
        self.frame_max = frame_max
        try:
            if fragment_header:
                self.socket.sendall(PROTOCOL[:3])
                time.sleep(0.03)
                self.socket.sendall(PROTOCOL[3:])
            else:
                self.socket.sendall(PROTOCOL)

            self.expect_method(0, 10, 10)
            start_args = long(b"") + short(b"PLAIN") + long(b"\x00guest\x00guest") + short(b"en_US")
            self.method(0, 10, 11, start_args)
            channels, offered, heartbeat = struct.unpack("!HIH", self.expect_method(0, 10, 30))
            if (channels, heartbeat) != (1, 0) or offered < frame_max:
                raise AssertionError(f"Unexpected tuning parameters: {(channels, offered, heartbeat)}")
            self.method(0, 10, 31, struct.pack("!HIH", 1, frame_max, 0))
            self.method(0, 10, 40, short(b"/") + b"\x00\x00")
            self.expect_method(0, 10, 41)
            self.open_channel()
        except BaseException:
            self.abort()
            raise

    def method(self, channel, class_id, method_id, args=b""):
        self.socket.sendall(pack_frame(1, channel, struct.pack("!HH", class_id, method_id) + args))

    def expect_frame(self, kind, channel):
        header = self.wire.read(7)
        if len(header) != 7:
            raise AssertionError(f"Connection closed while waiting for frame {(kind, channel)}")
        received_kind, received_channel, length = struct.unpack("!BHI", header)
        if (received_kind, received_channel) != (kind, channel):
            raise AssertionError(f"Expected frame {(kind, channel)}, got {(received_kind, received_channel)}")
        if length + 8 > self.frame_max:
            raise AssertionError(f"Frame exceeds the negotiated size: {length + 8}")
        data = self.wire.read(length)
        if len(data) != length or self.wire.read(1) != b"\xce":
            raise AssertionError("Incomplete frame")
        return data

    def expect_method(self, channel, class_id, method_id):
        data = self.expect_frame(1, channel)
        received = struct.unpack_from("!HH", data)
        if received != (class_id, method_id):
            raise AssertionError(f"Expected method {(class_id, method_id)}, got {received}: {data[4:]!r}")
        return data[4:]

    def open_channel(self):
        self.method(1, 20, 10, b"\x00")
        self.expect_method(1, 20, 11)

    def send_declare(self, queue, passive=False):
        self.method(1, 50, 10, b"\x00\x00" + short(queue) + bytes([passive]) + long(b""))

    def declare(self, queue, passive=False):
        self.send_declare(queue, passive)
        fields = self.expect_method(1, 50, 11)
        if fields[:-8] != short(queue):
            raise AssertionError(f"Unexpected queue name: {fields!r}")
        return struct.unpack("!II", fields[-8:])

    def publish(self, queue, body, properties=NO_PROPERTIES, mandatory=False):
        self.method(1, 60, 40, b"\x00\x00\x00" + short(queue) + bytes([mandatory]))
        header = struct.pack("!HHQ", 60, 0, len(body)) + properties
        self.socket.sendall(pack_frame(2, 1, header))
        max_body = self.frame_max - 8
        for offset in range(0, len(body), max_body):
            self.socket.sendall(pack_frame(3, 1, body[offset:offset + max_body]))

    def consume(self, queue, tag=b"", auto_ack=False):
        args = b"\x00\x00" + short(queue) + short(tag) + bytes([2 if auto_ack else 0]) + long(b"")
        self.method(1, 60, 20, args)
        response = self.expect_method(1, 60, 21)
        if not response or response[0] != len(response) - 1 or (tag and short(tag) != response):
            raise AssertionError(f"Unexpected consumer tag: {response!r}")
        return response[1:]

    def receive_content(self):
        header = self.expect_frame(2, 1)
        class_id, weight, size = struct.unpack_from("!HHQ", header)
        if (class_id, weight) != (60, 0):
            raise AssertionError(f"Unexpected content header: {header!r}")
        body = bytearray()
        while len(body) < size:
            chunk = self.expect_frame(3, 1)
            if not chunk or len(body) + len(chunk) > size:
                raise AssertionError("Content frame does not match the advertised length")
            body.extend(chunk)
        return header[12:], bytes(body)

    def deliver(self, queue, tag):
        fields = self.expect_method(1, 60, 60)
        prefix = short(tag)
        if fields[:len(prefix)] != prefix:
            raise AssertionError(f"Delivery did not use consumer tag {tag!r}")
        delivery_tag, redelivered = struct.unpack_from("!QB", fields, len(prefix))
        if fields[len(prefix) + 9:] != b"\x00" + short(queue):
            raise AssertionError(f"Unexpected exchange or routing key: {fields!r}")
        properties, body = self.receive_content()
        return delivery_tag, bool(redelivered), properties, body

    def ack(self, tag):
        self.method(1, 60, 80, struct.pack("!QB", tag, 0))

    def cancel(self, tag):
        self.method(1, 60, 30, short(tag) + b"\x00")
        if self.expect_method(1, 60, 31) != short(tag):
            raise AssertionError(f"Consumer {tag!r} was not cancelled")

    def close(self):
        self.method(0, 10, 50, NORMAL_CLOSE)
        self.expect_method(0, 10, 51)
        self.abort()

    def abort(self):
        self.wire.close()
        self.socket.close()


class BrokerTests(unittest.TestCase):
    def setUp(self):
        self.data = tempfile.TemporaryDirectory(prefix="amqp-broker-test-")
        self.addCleanup(self.data.cleanup)
        self.port = unused_port()
        self.broker = None
        self.addCleanup(self.stop_broker)

    def start_broker(self):
        self.broker = subprocess.Popen(
            [PROGRAM, str(self.port)],
            cwd=self.data.name,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        with DefaultSelector() as selector:
            selector.register(self.broker.stdout, EVENT_READ)
            self.assertTrue(selector.select(TIMEOUT), "Broker did not start")
            line = self.broker.stdout.readline()
        self.assertIn(f"listening on {HOST}:{self.port}", line)

    def stop_broker(self, crash=False):
        if self.broker is None:
            return
        process, self.broker = self.broker, None
        if process.poll() is None:
            if crash:
                process.kill()
            else:
                process.terminate()
        try:
            _, stderr = process.communicate(timeout=TIMEOUT)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            raise
        self.assertEqual(-9 if crash else 0, process.returncode, stderr)

    def client(self, **kwargs):
        client = Client(self.port, **kwargs)
        self.addCleanup(client.abort)
        return client

    def test_fragmented_header_and_binary_delivery(self):
        self.start_broker()
        client = self.client(fragment_header=True)
        queue = b"binary"
        self.assertEqual((0, 0), client.declare(queue))
        payload = bytes(range(256)) * 30 + b"\x00tail"
        client.publish(queue, payload, JSON_PROPERTIES)
        self.assertEqual((1, 0), client.declare(queue))
        tag = client.consume(queue, b"binary-reader")
        delivery_tag, redelivered, properties, body = client.deliver(queue, tag)
        self.assertEqual((1, False, JSON_PROPERTIES, payload), (delivery_tag, redelivered, properties, body))
        client.ack(delivery_tag)
        self.assertEqual((0, 1), client.declare(queue, passive=True))
        client.close()

    def test_round_robin_and_redelivery_after_disconnect(self):
        self.start_broker()
        publisher, first, second = self.client(), self.client(), self.client()
        queue = b"jobs"
        publisher.declare(queue)
        first_tag = first.consume(queue, b"first")
        second_tag = second.consume(queue, b"second")
        publisher.publish(queue, b"first job")
        publisher.publish(queue, b"second job")
        self.assertEqual(b"first job", first.deliver(queue, first_tag)[3])
        second_delivery = second.deliver(queue, second_tag)
        self.assertEqual(b"second job", second_delivery[3])
        second.ack(second_delivery[0])
        self.assertEqual((0, 2), second.declare(queue, passive=True))

        first.abort()
        replay = second.deliver(queue, second_tag)
        self.assertEqual((2, True, NO_PROPERTIES, b"first job"), replay)
        second.ack(replay[0])
        self.assertEqual((0, 1), second.declare(queue, passive=True))

    def test_cancel_keeps_outstanding_ack_valid(self):
        self.start_broker()
        client = self.client()
        queue = b"cancellation"
        client.declare(queue)
        tag = client.consume(queue)
        client.publish(queue, b"still owned by the client")
        delivery_tag = client.deliver(queue, tag)[0]
        client.cancel(tag)
        self.assertEqual((0, 0), client.declare(queue, passive=True))
        client.ack(delivery_tag)
        self.assertEqual((0, 0), client.declare(queue, passive=True))
        next_tag = client.consume(queue, auto_ack=True)
        self.assertNotEqual(tag, next_tag)
        client.publish(queue, b"")
        self.assertEqual((2, False, NO_PROPERTIES, b""), client.deliver(queue, next_tag))
        client.cancel(next_tag)

    def test_concurrent_publishers_preserve_every_message(self):
        self.start_broker()
        consumer = self.client()
        queue = b"concurrent"
        consumer.declare(queue)
        batches = [[f"{worker}:{i}".encode() for i in range(16)] for worker in range(4)]

        def publish_batch(batch):
            client = Client(self.port)
            try:
                for body in batch:
                    client.publish(queue, body)
                client.close()
            finally:
                client.abort()

        with ThreadPoolExecutor(max_workers=len(batches)) as pool:
            list(pool.map(publish_batch, batches))

        total = sum(len(batch) for batch in batches)
        self.assertEqual((total, 0), consumer.declare(queue, passive=True))
        tag = consumer.consume(queue, auto_ack=True)
        deliveries = [consumer.deliver(queue, tag) for _ in range(total)]
        self.assertCountEqual([body for batch in batches for body in batch],
                              [delivery[3] for delivery in deliveries])
        self.assertEqual(list(range(1, total + 1)), [delivery[0] for delivery in deliveries])
        consumer.cancel(tag)

    def test_crash_recovers_unacknowledged_message_and_properties(self):
        self.start_broker()
        queue = b"restart"
        client = self.client(frame_max=8192)
        client.declare(queue)
        tag = client.consume(queue)
        body = bytes(range(256)) * 40
        client.publish(queue, body, JSON_PROPERTIES)
        self.assertEqual((1, False, JSON_PROPERTIES, body), client.deliver(queue, tag))
        self.stop_broker(crash=True)
        client.abort()

        self.start_broker()
        client = self.client()
        tag = client.consume(queue)
        recovered = client.deliver(queue, tag)
        self.assertEqual((1, True, JSON_PROPERTIES, body), recovered)
        client.ack(recovered[0])
        self.assertEqual((0, 1), client.declare(queue, passive=True))
        client.close()
        self.stop_broker()

        self.start_broker()
        self.assertEqual((0, 0), self.client().declare(queue, passive=True))

    def test_legacy_backlog_imported_once(self):
        queue = b"legacy"
        directory = Path(self.data.name) / "filas" / queue.decode()
        staging = directory / "messages.import"
        staging.mkdir(parents=True)
        (staging / "00000000000000000001").write_bytes(b"partial earlier import")
        body = b"legacy record"
        (directory / "queue_size").write_bytes(struct.pack("=I", 1))
        legacy_record = struct.pack("=I", len(body)) + body
        (directory / "queue").write_bytes(legacy_record)

        self.start_broker()
        client = self.client()
        self.assertEqual((1, 0), client.declare(queue, passive=True))
        tag = client.consume(queue)
        delivery = client.deliver(queue, tag)
        self.assertEqual((1, True, NO_PROPERTIES, body), delivery)
        client.ack(delivery[0])
        client.close()

        self.stop_broker()
        self.start_broker()
        self.assertEqual((0, 0), self.client().declare(queue, passive=True))
        self.assertEqual(legacy_record, (directory / "queue").read_bytes())

    def test_unroutable_content_and_channel_reopen(self):
        self.start_broker()
        client = self.client()
        queue = b"missing"
        client.publish(queue, b"dropped")
        client.publish(queue, b"returned", JSON_PROPERTIES, mandatory=True)
        response = client.expect_method(1, 60, 50)
        self.assertEqual(struct.pack("!H", 312) + short(b"NO_ROUTE") + b"\x00" + short(queue),
                         response)
        self.assertEqual((JSON_PROPERTIES, b"returned"), client.receive_content())

        client.send_declare(queue, passive=True)
        close = client.expect_method(1, 20, 40)
        self.assertEqual(404, struct.unpack_from("!H", close)[0])
        client.method(1, 20, 41)
        client.open_channel()
        self.assertEqual((0, 0), client.declare(queue))

    def test_invalid_port_and_storage_exclusivity(self):
        for port in ("abc", "-1", "0", "65536", "123abc"):
            with self.subTest(port=port):
                result = subprocess.run([PROGRAM, port], cwd=self.data.name,
                                        capture_output=True, timeout=TIMEOUT)
                self.assertNotEqual(0, result.returncode)
                self.assertIn(b"Usage:", result.stderr)

        self.start_broker()
        second = subprocess.run([PROGRAM, str(unused_port())], cwd=self.data.name,
                                capture_output=True, timeout=TIMEOUT)
        self.assertNotEqual(0, second.returncode)
        self.assertIn(b"open queue storage", second.stderr)
        self.client()


if __name__ == "__main__":
    unittest.main()
