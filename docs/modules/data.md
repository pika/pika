# Field Tables

Header values and method arguments such as `queue_declare(arguments=...)` are AMQP field tables. pika chooses each value's field type from its Python type: `str` is sent as `S`, `bytes` as `x`, `bool` as `t`, `float` as `d`, `int` as `I` or `l` as described below, `decimal.Decimal` as `D`, `datetime` as `T`, `dict` as `F`, `list` as `A` and `None` as `V`. The marker types below, imported from `pika.data`, override that for one value with the tag named in each entry. A subclass of a marker keeps the marker's tag, and any other `int` or `float` subclass, such as an `IntEnum` member, is sent like a plain one. Received integer and floating-point fields decode as a plain `int` or `float`, except `l` and `L`, which decode as `LongLong`. Tables and arrays may nest at most 32 levels below the outermost table. pika refuses deeper nesting with `ValueError` when it encodes a value, and rejects it when it receives one.

A `decimal.Decimal` is sent at the scale it carries, as the Java and .NET clients send theirs, so trailing zeros count: the scale must fit an unsigned octet and the coefficient at that scale a signed 32-bit integer. `Decimal('1.0000000000')`, as a `NUMERIC(20,10)` column returns it, is refused with `UnencodableDecimalError` although `Decimal('1')` is not; `quantize()` it to the scale you mean first. `normalize()` also drops the zeros, but it rounds to the context precision, 28 digits by default, so it can change the value sent. A positive exponent is multiplied out, so `Decimal('1E+3')` is sent as 1000 at scale 0.

## Consumer compatibility

RabbitMQ accepts every marker tag, and the current Java, .NET, Go and pika releases read them all. Older releases either close the connection on a tag they cannot read or misread its value without an error, so check what the consumers run before sending a marker. Each cell gives the first release that reads the tag correctly:

| Tag | Java | .NET | Go (amqp091-go) | pika |
| -- | -- | -- | -- | -- |
| `b` | all | 3.3.0; earlier read it as unsigned | 1.3.0; earlier read it as unsigned | 1.4.0; earlier read it as unsigned |
| `B` | 5.14.0; earlier close | 5.1.1; earlier close | 1.3.0; earlier close | 1.4.0; earlier read it as signed |
| `s` | all | all | all | 1.1.0; earlier misread the rest of the table |
| `u` | 5.12.0; earlier close | 6.5.0; earlier close | 1.11.0; earlier close | all |
| `i` | 5.12.0; earlier close | 5.1.1; earlier close | 1.11.0; earlier close | all |
| `f` | all | all | all | 1.5.0; earlier truncate it to an integer |

`streadway/amqp` reads these tags as amqp091-go releases before 1.3.0 do. When a consumer closes its connection on a message it received with manual acknowledgement, the broker requeues the message and the next consumer that cannot read it fails the same way; with automatic acknowledgement the message is lost. `ShortInt` is sent as `s` rather than the specification's `U`, because RabbitMQ refuses `U` by closing the connection.

## Types

::: pika.data.LongLong

::: pika.data.ShortShortInt

::: pika.data.ShortShortUInt

::: pika.data.ShortInt

::: pika.data.ShortUInt

::: pika.data.LongUInt

::: pika.data.Float
