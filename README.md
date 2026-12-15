# socketio

Socket.IO protocol revision 5 and the Engine.IO revision 4 transport layer, implemented in MoonBit.

The library provides:

- **`engineio`** – Engine.IO packet types and the two wire encodings: HTTP long-polling payloads (record-separator delimited, binary as `b` + base64) and WebSocket frames (binary sent as is).
- **`packet`** – Socket.IO packet encoding and decoding for all seven packet types (`CONNECT`, `DISCONNECT`, `EVENT`, `ACK`, `CONNECT_ERROR`, `BINARY_EVENT`, `BINARY_ACK`), namespaces, acknowledgement ids and binary attachments with placeholders.
- **`server`** – a minimal server on top of `moonbitlang/async` that speaks both transports, supports upgrading from long-polling to WebSocket, and can be used to serve either raw Engine.IO or Socket.IO.

Both the encoding and the decoding are usable from client code, so a MoonBit program can talk to existing Socket.IO servers and clients.

## Requirements

- MoonBit toolchain with `moonc` >= 1.0.0-rc1 (developed and tested with `moon 0.1.20261126` and `moonc v1.0.0-rc1+3c0520448`)
- `moonbitlang/async` 0.22.11 (server package only; the protocol packages have no dependencies and build on every backend)

The server package targets the native backend.

## Build and test

```sh
moon update
moon check --deny-warn
moon test --target native
moon build --target native
```

## Packages

| Package | Purpose |
| --- | --- |
| `ppyj663/socketio/engineio` | Engine.IO packet model, polling and WebSocket encoding |
| `ppyj663/socketio/packet` | Socket.IO packet model, encoder, streaming decoder for binary attachments |
| `ppyj663/socketio/server` | HTTP long-polling and WebSocket server |

### Decoding packets

```moonbit
// The main namespace "/" is omitted on the wire; the decoder restores it.
let p = @packet.decode_string("0")
// p.kind == Connect, p.nsp == "/"

let q = @packet.decode_string("2/admin,[\"hello\"]")
// q.nsp == "/admin"
```

Binary packets arrive as a text header followed by one frame per attachment. `Decoder` collects them:

```moonbit
let decoder = @packet.Decoder::new()
let pending = decoder.add_text("51-[\"file\",{\"_placeholder\":true,\"num\":0}]")
// pending == None: one attachment is still expected
let complete = decoder.add_binary(bytes)
```

### Running a server

```moonbit
let server = @server.Server::new(SocketIO)
server.add_namespace("/custom")
server.on_connection(fn(socket) {
  socket.on("chat", fn(args, ack) {
    socket.emit("chat", args~)
  })
})
server.listen("0.0.0.0:3000")
```

`Server::new(EngineIO)` serves plain Engine.IO on `/engine.io/`; `SocketIO` serves `/socket.io/`. Options such as `ping_interval`, `ping_timeout`, `max_payload` and `connect_timeout` are set with `Options::new`.

## Example

`examples/chat` is a chat server that relays every `chat` event to the other clients in the same namespace and answers acknowledgements:

```sh
moon run examples/chat --target native
```

## Protocol conformance

The server can be checked with the official test suites. Start the conformance server in one terminal and run the suite in another:

```sh
moon run cmd/conformance --target native -- socketio   # or: engine
```

```sh
git clone https://github.com/socketio/socket.io-protocol
cd socket.io-protocol/test-suite && npm ci && npm test

git clone https://github.com/socketio/engine.io-protocol
cd engine.io-protocol/test-suite && npm ci && npm test
```

The conformance server uses the settings listed in the reference configuration of each suite (`pingInterval: 300`, `pingTimeout: 200`, `connectTimeout: 1000`) and echoes `message` events as `message-back`.

## Protocol behaviour

- The main namespace `/` is omitted when encoding (`0`, `2["hello"]`) and restored when decoding; a namespace written without a trailing comma (`0/admin`) is accepted.
- Binary payloads are base64 encoded with a `b` prefix on HTTP long-polling and sent as raw binary frames on WebSocket.
- Binary packets carry the number of attachments (`51-`); placeholders reference attachments by index. Invalid counts, unexpected text or binary frames and out-of-range placeholder indexes close the connection.
- A Socket.IO connection whose first packet is not `CONNECT` is closed; `CONNECT` to an unknown namespace is answered with `CONNECT_ERROR`.
- Unknown packet types, invalid payloads and invalid acknowledgement ids close the connection.
- After an upgrade, later polling requests and additional WebSocket connections with the same session id are rejected while the upgraded session stays open.

## Scope

The implementation covers Engine.IO revision 4 (handshake, heartbeat, close, HTTP long-polling, WebSocket and the upgrade between them) and Socket.IO revision 5 (all packet types, namespaces, acknowledgements and binary attachments). Clustering, adapters such as Redis, connection state recovery and custom parsers such as msgpack are not included.

## References and license

Licensed under the [Apache License 2.0](LICENSE).

The implementation follows the published specifications:

- [Socket.IO protocol, revision 5](https://github.com/socketio/socket.io-protocol) (MIT)
- [Engine.IO protocol, revision 4](https://github.com/socketio/engine.io-protocol) (MIT)

Behaviour not fully spelled out in the specifications was checked against the reference implementations [socket.io](https://github.com/socketio/socket.io), [engine.io](https://github.com/socketio/engine.io) and [socket.io-parser](https://github.com/socketio/socket.io-parser) (all MIT). No code was copied from them.
