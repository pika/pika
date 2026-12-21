# Field Tables

Header values and method arguments such as `queue_declare(arguments=...)` are AMQP field tables. pika chooses each value's field type from its Python type: `str` is sent as `S`, `bytes` as `x`, `bool` as `t`, plain `float` as `d`, plain `int` as `I` or `l` as described below, `decimal.Decimal` as `D`, `datetime` as `T`, `dict` as `F`, `list` as `A` and `None` as `V`. The numeric marker types in `pika.data` select a specific field-table tag. pika also returns these types when decoding the corresponding fields, so forwarding received headers preserves their numeric types. Tables and arrays may nest at most 32 levels below the outermost table. pika refuses deeper nesting with `ValueError` when it encodes a value, and rejects it when it receives one.

::: pika.data.LongLong

::: pika.data.ShortShortInt

::: pika.data.ShortShortUInt

::: pika.data.ShortInt

::: pika.data.ShortUInt

::: pika.data.ShortSignedInt

::: pika.data.LongUInt

::: pika.data.Float
