# TODO

The library talks MQTT 3.1.1 from gateways: a Linux box publishing readings, and subscribing to commands. The next
steps widen what brokers and sessions it handles, without a dependency. Every change keeps the invariants in
CLAUDE.md, a protocol change comes with the packets of the specification in its test, and a performance change with
`benchstat` against `main` (`make benchcmp`).

## Short-term: small, no new invariant

- [ ] Fewer allocations per publish: a pool of `outgoing` and their bytes, `request`'s channel reused.

## Mid-term: more brokers and sessions

- [ ] Persistent sessions (CleanSession 0): the in-flight QoS 1 and 2 messages kept across connections and resent with
  DUP, and the QoS 2 identifiers received kept until PUBREL.
- [ ] A reconnecting `Client` over `Conn`, subscribing again after each connection.
- [ ] MQTT 5: properties, reason codes, and subscription options (no local, retain handling).

## Long-term: operations

- [ ] TinyGo, on a Pico W: the tests over `net.Pipe` already need no TCP listener.
- [ ] MQTT over WebSocket, for brokers reachable only through HTTP.
