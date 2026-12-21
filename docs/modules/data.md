# Field Tables

Header values and method arguments such as `queue_declare(arguments=...)` are AMQP field tables. pika chooses each value's field type from its Python type: `str` is sent as `S`, `bytes` as `x`, `bool` as `t`, `float` as `d`, `int` as `I` or `l` as described below, `decimal.Decimal` as `D`, `datetime` as `T`, `dict` as `F`, `list` as `A` and `None` as `V`. The marker types below, imported from `pika.data`, override that for one value with the tag named in each entry. A subclass of a marker keeps the marker's tag, and any other `int` or `float` subclass, such as an `IntEnum` member, is sent like a plain one. Received integer and floating-point fields decode as a plain `int` or `float`, except `l` and `L`, which decode as `LongLong`. Tables and arrays may nest at most 32 levels below the outermost table. pika refuses deeper nesting with `ValueError` when it encodes a value, and rejects it when it receives one.

RabbitMQ accepts every marker tag, but some older client releases, pika's included, cannot read every narrow tag: some close the connection on one and some misread its value. Check what the consumers run before sending a narrow tag.

::: pika.data.LongLong

::: pika.data.ShortShortInt

::: pika.data.ShortShortUInt

::: pika.data.ShortInt

::: pika.data.ShortUInt

::: pika.data.LongUInt

::: pika.data.Float
