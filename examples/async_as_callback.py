from __future__ import annotations

import asyncio
import functools
import logging
import ssl
import time
from enum import Enum

import msgpack
from pydantic import BaseModel, field_validator

import pika
from pika.exceptions import AMQPConnectionError, NoFreeChannels

logger = logging.getLogger(__name__)


def sync(f):

    @functools.wraps(f)
    def wrapper(*args, **kwargs):
        return asyncio.get_event_loop().run_until_complete(f(*args, **kwargs))

    return wrapper


class Priority(Enum):
    LOW = 1
    NORMAL = 5
    HIGH = 10


class Headers(BaseModel):
    job_id: str
    priority: Priority
    task_type: str | None = None

    # Accept the member name, so `Headers(job_id='x', priority='HIGH')` works.
    # A pydantic 2 validator is a classmethod and runs before parsing when
    # `mode='before'`; the pydantic 1 `@validator(pre=True)` spelling this
    # replaces is rejected outright on an instance method.
    @field_validator('priority', mode='before')
    @classmethod
    def _convert_priority(cls, value):
        return Priority[value] if isinstance(value, str) else value


class RabbitMQConfig(BaseModel):
    host: str
    port: int
    username: str
    password: str
    protocol: str


class BasicPikaClient:

    def __init__(self):
        self.username = 'guest'
        self.password = 'guest'
        self.host = 'localhost'
        self.port = 5672
        self.protocol = 'amqp'

        self._init_connection_parameters()
        self._connect()

    def _connect(self):
        tries = 0
        while True:
            try:
                self.connection = pika.BlockingConnection(self.parameters)
                self.channel = self.connection.channel()
                if self.connection.is_open:
                    break
            # The connection stays open, and another attempt would not help.
            except NoFreeChannels:
                self.connection.close()
                raise
            except AMQPConnectionError as e:
                time.sleep(5)
                tries += 1
                if tries == 20:
                    raise AMQPConnectionError(e)

    def _init_connection_parameters(self):
        self.credentials = pika.PlainCredentials(self.username, self.password)
        self.parameters = pika.ConnectionParameters(
            self.host,
            int(self.port),
            '/',
            self.credentials,
        )
        if self.protocol == 'amqps':
            # SSL Context for TLS configuration of Amazon MQ for RabbitMQ
            ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLSv1_2)
            ssl_context.set_ciphers('ECDHE+AESGCM:!ECDSA')
            self.parameters.ssl_options = pika.SSLOptions(context=ssl_context)

    def check_connection(self):
        if not self.connection or self.connection.is_closed:
            self._connect()

    def close(self):
        self.channel.close()
        self.connection.close()

    def declare_queue(self,
                      queue_name,
                      exclusive: bool = False,
                      max_priority: int = 10):
        self.check_connection()
        logger.debug('Trying to declare queue(%s)...', queue_name)
        self.channel.queue_declare(
            queue=queue_name,
            exclusive=exclusive,
            durable=True,
            arguments={'x-max-priority': max_priority},
        )

    def declare_exchange(self,
                         exchange_name: str,
                         exchange_type: str = 'direct'):
        self.check_connection()
        self.channel.exchange_declare(exchange=exchange_name,
                                      exchange_type=exchange_type)

    def bind_queue(self, exchange_name: str, queue_name: str, routing_key: str):
        self.check_connection()
        self.channel.queue_bind(exchange=exchange_name,
                                queue=queue_name,
                                routing_key=routing_key)

    def unbind_queue(self, exchange_name: str, queue_name: str,
                     routing_key: str):
        self.channel.queue_unbind(queue=queue_name,
                                  exchange=exchange_name,
                                  routing_key=routing_key)


class BasicMessageSender(BasicPikaClient):

    def encode_message(self, body: dict, encoding_type: str = 'bytes'):
        if encoding_type == 'bytes':
            return msgpack.packb(body)
        raise NotImplementedError

    def send_message(
        self,
        exchange_name: str,
        routing_key: str,
        body: dict,
        headers: Headers | None,
    ):
        body = self.encode_message(body=body)
        self.channel.basic_publish(
            exchange=exchange_name,
            routing_key=routing_key,
            body=body,
            properties=pika.BasicProperties(
                delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE,
                priority=headers.priority.value,
                headers=headers.dict(),
            ),
        )
        logger.debug(
            'Sent message. Exchange: %s, Routing Key: %s, Body: %s',
            exchange_name,
            routing_key,
            body[:128],
        )


class BasicMessageReceiver(BasicPikaClient):

    def __init__(self):
        super().__init__()
        self.channel_tag = None

    def decode_message(self, body):
        if isinstance(body, bytes):
            return msgpack.unpackb(body)
        raise NotImplementedError

    def get_message(self, queue_name: str, auto_ack: bool = False):
        method_frame, header_frame, body = self.channel.basic_get(
            queue=queue_name, auto_ack=auto_ack)
        if method_frame:
            logger.debug('%s, %s, %s', method_frame, header_frame, body)
            return method_frame, header_frame, body
        logger.debug('No message returned')
        return None

    def consume_messages(self, queue, callback):
        self.check_connection()
        self.channel_tag = self.channel.basic_consume(
            queue=queue, on_message_callback=callback, auto_ack=True)
        logger.debug(' [*] Waiting for messages. To exit press CTRL+C')
        self.channel.start_consuming()

    def cancel_consumer(self):
        if self.channel_tag is not None:
            self.channel.basic_cancel(self.channel_tag)
            self.channel_tag = None
        else:
            logger.error('Do not cancel a non-existing job')


class MyConsumer(BasicMessageReceiver):

    @sync
    async def consume(self, channel, method, properties, body):
        body = self.decode_message(body=body)
        _file_content = await self._download_image(img_url=body['url'])
        # consume message logic ...

    async def _download_image(self, img_url):
        # do some async stuff here
        pass


def create_consumer():
    worker = MyConsumer()
    worker.declare_queue(queue_name='myqueue')
    worker.declare_exchange(exchange_name='myexchange')
    worker.bind_queue(exchange_name='myexchange',
                      queue_name='myqueue',
                      routing_key='randomkey')
    worker.consume_messages(queue='myqueue', callback=worker.consume)


if __name__ == '__main__':
    try:
        create_consumer()
    except KeyboardInterrupt:
        # A consumer is meant to be stopped with Ctrl-C, so exit quietly
        # rather than letting the interrupt out as a traceback.
        pass
