[GitHub Milestone](https://github.com/pika/pika/milestone/29?closed=1)

## Upgrading to 1.6.0

`pika.data` has six marker types, `ShortShortInt`, `ShortShortUInt`, `ShortInt`, `ShortUInt`, `LongUInt` and `Float`, that send one field-table value with a narrow integer or float tag (#1830, #1898). Plain values are encoded and received fields decoded as in 1.5.2. Some older Java, .NET, Go and pika releases close the connection on a narrow tag or misread its value, so check the consumers against the [compatibility table](https://pika.github.io/pika/latest/modules/data/#consumer-compatibility) before sending a marker.

`UnencodableLongError` now derives from the new `UnencodableIntegerError`. These errors name an `int` subclass by its type in their text, and `UnencodableFloatError`'s text changed, so update any log filter that matches them.

A heartbeat callable that raises, or returns an invalid value, while the connection is tuned now ends the connection attempt with its own exception, which reaches `on_open_error_callback` or is raised by `BlockingConnection`. In 1.5.2 it arrived as a `StreamLostError` with that exception as its `__cause__`, or as `ProbableAccessDeniedError` when it was an `OSError`, so `except AMQPConnectionError` no longer catches it (#1917, #1925).

A `str` containing a lone surrogate now raises the new `UnencodableStringError`, an `AMQPError`, instead of `UnicodeEncodeError` when it is a field-table key or value, or a short-string method argument or property such as `exchange`, `routing_key`, `queue`, `consumer_tag` or `content_type`. It is not a `ValueError`, so update any handler that catches `UnicodeEncodeError`, `UnicodeError` or `ValueError` around a publish, another channel method or `client_properties`. A `str` message body still raises `UnicodeEncodeError` (#1940).

The same notes are in the changelog, which also carries the full version history: https://pika.github.io/pika/latest/changelog/
