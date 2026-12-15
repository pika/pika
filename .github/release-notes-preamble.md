[GitHub Milestone](https://github.com/pika/pika/milestone/30?closed=1)

## Upgrading to 1.5.2

Four changes are worth reading before you upgrade. Each turns a call that failed late, or brought down the connection, into an error raised where the call is made.

### A failure pika raises while connecting is reported as `StreamLostError`

Before the connection opened, every lost stream was reported as `IncompatibleProtocolError`, `ProbableAuthenticationError` or `ProbableAccessDeniedError`, depending on the handshake step. Those are now raised only when the broker ended the stream or sent `Connection.Close`. A failure pika raises itself while handling a handshake frame, such as a malformed `Connection.Start` or a heartbeat callback that returns `None`, is now a `StreamLostError` with that failure as its `__cause__`. Code that caught the probable errors for those cases should catch `AMQPConnectionError`, which covers both (#1893).

### `basic_get` raises on a channel that is not open

`Channel.basic_get` now raises `ChannelWrongStateError` on a channel that is closed, closing or still opening, as the other channel operations do. It used to send `Basic.Get` anyway: RabbitMQ then closed the whole connection or, if a replacement channel already held that number, ran the get on the replacement, so the callback never ran. Call it from `on_open_callback` or later (#1919).

### An explicit channel number past `channel_max` raises `NoFreeChannels`

`connection.channel(channel_number=n)` now checks the negotiated `channel_max` as automatic numbering does, and raises `NoFreeChannels` when the limit is reached, leaving the connection open. RabbitMQ used to close the connection with 530 (#1894).

### Field tables nested more than 32 levels deep are refused when sent

`basic_publish` raises `ValueError` for headers nested deeper than pika accepts when receiving, before anything is written. Assigning such a table, or one with an unsupported value, to the connection parameters' `client_properties` now raises on assignment instead of losing the stream during the handshake (#1892).

The same notes are in the changelog, which also carries the full version history: https://pika.github.io/pika/latest/changelog/
