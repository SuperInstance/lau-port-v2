# Changelog

## 0.2.0

- `BufferedPort` sends to the inner port. Before, the peer got nothing and `receive` returned the sender's own messages. Its queue is now outgoing; `flush` waits for delivery.
- `MultiplexPort::receive_any` hears every port, not only the first after 50 ms.
- `ChannelPort::close` ends the peer's stream. A failed send no longer discards messages waiting to be received.
- `ChannelPort::pair(0)` no longer panics.
- `BroadcastPort` counts messages a full subscriber missed.
- Breaking: `AsyncPort` has a new required method, `try_send`.
- Old `BufferedPort` tests expected the loop-back and were rewritten.
