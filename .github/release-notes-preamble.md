[GitHub Milestone](https://github.com/pika/pika/milestone/29?closed=1)

## Upgrading to 1.6.0

`pika.data` has six marker types, `ShortShortInt`, `ShortShortUInt`, `ShortInt`, `ShortUInt`, `LongUInt` and `Float`, that send one field-table value with a narrow integer or float tag (#1830, #1898). Plain values are encoded and received fields decoded as in 1.5.2. Some older Java, .NET, Go and pika releases close the connection on a narrow tag or misread its value, so check the consumers against the [compatibility table](https://pika.github.io/pika/latest/modules/data/#consumer-compatibility) before sending a marker.

`UnencodableLongError` now derives from the new `UnencodableIntegerError`. These errors name an `int` subclass by its type in their text, and `UnencodableFloatError`'s text changed, so update any log filter that matches them.

A heartbeat callable that raises, or returns an invalid value, while the connection is tuned now ends the connection attempt with its own exception, which reaches `on_open_error_callback` or is raised by `BlockingConnection`. In 1.5.2 it arrived as a `StreamLostError` with that exception as its `__cause__`, or as `ProbableAccessDeniedError` when it was an `OSError`, so `except AMQPConnectionError` no longer catches it (#1917, #1925).

`ConnectionParameters` now stores `retry_delay` and `blocked_connection_timeout` as a `float`, and `heartbeat` as an `int`, so a numpy scalar no longer disables heartbeats (#1908). `retry_delay` now refuses a negative value, `blocked_connection_timeout` refuses a `bool`, and all four timeouts raise `ValueError` for an integer too large for a float, when the parameter is set rather than later on the IOLoop (#1907).

`TwistedChannel.basic_publish` now reports an error from the underlying publish, such as an unencodable header, as a failed `Deferred`, as its other methods do, instead of raising it (#1901).

The Twisted adapter now reports a lost connection as the other adapters do. `TwistedProtocolConnection.ready` errbacks with `StreamLostError`, or during the handshake `IncompatibleProtocolError`, `ProbableAuthenticationError` or `ProbableAccessDeniedError`, instead of `AMQPConnectionError(1)`, and a frame that fails to decode arrives as a `StreamLostError` whose `__cause__` is the decode error. The `closed` Deferred fires with a `StreamLostError` where it used to fire with Twisted's `ConnectionDone` or `ConnectionLost`, so code testing for those should test for `StreamLostError`. `ready` also fails with whatever else ended the handshake, as the other adapters' open-error callback receives it, such as `ProtocolVersionMismatch` or a heartbeat callable's own exception, which are not `AMQPConnectionError` (#1905).

`basic_publish` on a `pika.Connection` channel that is closed or closing, while the connection stays open, now raises `ChannelWrongStateError`, with the reason the channel closed as its `__cause__`. In 1.5.2 it returned normally and the message was dropped with only a logged WARNING. A publish from an IOLoop-thread callback is still logged and dropped (#2007).

The same notes are in the changelog, which also carries the full version history: https://pika.github.io/pika/latest/changelog/
