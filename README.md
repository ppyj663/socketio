# socketio

Socket.IO protocol revision 5 and the Engine.IO revision 4 transport layer, implemented in MoonBit.

The library provides:

- **`engineio`** – Engine.IO packet types and the two wire encodings: HTTP long-polling payloads (record-separator delimited, binary as `b` + base64) and WebSocket frames (binary sent as is).
- **`packet`** – Socket.IO packet encoding and decoding for all seven packet types (`CONNECT`, `DISCONNECT`, `EVENT`, `ACK`, `CONNECT_ERROR`, `BINARY_EVENT`, `BINARY_ACK`), namespaces, acknowledgement ids and binary attachments with placeholders.
- **`server`** – a minimal server on top of `moonbitlang/async` that speaks both transports, supports upgrading from long-polling to WebSocket, and can be used to serve either raw Engine.IO or Socket.IO.
- **`client`** – a Socket.IO client on top of `moonbitlang/async` that connects over WebSocket or HTTP long-polling, upgrades from long-polling to WebSocket when the server offers it, joins a namespace with an optional auth payload, sends and receives events including binary data and acknowledgements, and reports disconnections.

The library can talk to existing Socket.IO servers and clients.

- **Package Registry**: [ppyj663/socketio on mooncakes.io](https://mooncakes.io/docs/ppyj663/socketio)

## Requirements

- MoonBit toolchain
- `moonbitlang/async` 0.22.11 (server and client packages; the protocol packages have no dependencies and build on every backend)

The server and client packages target the native backend.

## Installation

Add `ppyj663/socketio` to an existing MoonBit module:

```sh
moon add ppyj663/socketio
```

## Build and test

```sh
moon update
moon check --deny-warn
moon test --target native
moon test --target all --release
moon build --target native
```

## Packages

| Package | Purpose |
| --- | --- |
| `ppyj663/socketio/engineio` | Engine.IO packet model, polling and WebSocket encoding |
| `ppyj663/socketio/packet` | Socket.IO packet model, encoder, streaming decoder for binary attachments |
| `ppyj663/socketio/server` | HTTP long-polling and WebSocket server |
| `ppyj663/socketio/client` | Socket.IO client over WebSocket and HTTP long-polling |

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

`Server::new(EngineIO)` serves plain Engine.IO on `/engine.io/`; `SocketIO` serves `/socket.io/`. Options such as `ping_interval`, `ping_timeout`, `max_payload`, `connect_timeout`, `upgrade_timeout` and `cors_origin` are set with `Options::new`.

Inside `on_connection`:

- `Socket::on`, `Socket::once`, `Socket::off`, `Socket::on_any` and `Socket::off_any` manage event listeners. When the client asked for an acknowledgement, the listener gets a callback that sends it.
- `Socket::emit` sends an event. `Socket::emit_with_ack` and `Socket::emit_with_ack_timeout` send an event and receive the acknowledgement from the client (including binary data), with optional timeout handling.
- `Socket::join`, `Socket::leave_room`, `Socket::leave_all_rooms`, `Socket::in_room`, `Socket::rooms`, `Socket::broadcast`, `Socket::broadcast_to`, `Socket::broadcast_to_rooms`, and `Socket::broadcast_except` manage rooms and broadcast to other sockets in the namespace or room subsets. `Server::emit`, `Server::emit_to`, `Server::emit_to_rooms`, `Server::emit_except`, `Server::fetch_sockets`, `Server::sockets_in`, `Server::room_names`, and `Server::disconnect_sockets` broadcast and inspect sockets across a namespace or rooms.
- `Server::on_namespace` registers a handler scoped to a specific namespace (auto-registering it), and `Server::add_namespace_prefix` dynamically accepts namespaces matching a prefix (e.g. `"/room-"`).
- `Socket::query`, `Socket::set_data`, `Socket::get_data`, and `Socket::remove_data` inspect handshake query parameters and store per-socket metadata.
- `Server::on_auth` validates incoming namespace `CONNECT` auth payloads and rejects unauthorized clients with `CONNECT_ERROR`.
- `Server::on_http` registers a fallback HTTP route handler for paths outside the Engine.IO / Socket.IO endpoint (useful for serving a web UI alongside `/socket.io/` on the same port).
- `Socket::is_connected` tells whether the socket is still connected to its namespace.
- `Socket::on_disconnect` registers a listener that receives the reason of the disconnection.
- `Socket::disconnect` makes the server leave the namespace.

### Running a client

```moonbit
// setup runs once the namespace is connected and before any event is
// delivered, so listeners registered there cannot miss early events.
@client.with_polling("http://localhost:3000", setup=fn(client) {
  client.on("chat", fn(args, _ack) { ... })
}, async fn(client) {
  client.emit("chat", args=[String("hello")])
  client.emit_with_ack("question", fn(args) { ... })
})
```

`with_websocket` connects directly over WebSocket. `with_polling` starts with HTTP long-polling and upgrades to WebSocket unless `upgrade=false` is passed. `with_reconnect` wraps either transport with exponential-backoff automatic reconnection on unexpected transport drops (`ReconnectOptions`). All accept `nsp` (default `"/"`), `auth`, `query`, and `connect_timeout` (default `20000` ms), monitor server heartbeat pings (`pingInterval + pingTimeout`), and run the body until it returns or the connection ends. `Client::on`, `Client::once`, `Client::off`, `Client::on_any`, `Client::off_any`, `Client::emit`, `Client::emit_with_ack`, `Client::emit_with_ack_timeout`, `Client::open_namespace`, `Client::on_disconnect`, `Client::wait_closed`, `Client::disconnect`, `Client::is_connected`, `Client::id` and `Client::transport` are the client counterparts of the server API (including multi-namespace multiplexing over a single Engine.IO connection via `open_namespace`).

## Examples

`examples/chat` is a live chat server with a built-in interactive browser UI at `http://127.0.0.1:3000` (using official `socket.io-client` with an offline WebSocket fallback, showing real-time transport upgrade `polling -> websocket`, room switching, online count, and ack latency) while relaying `chat` events and acknowledgements:

```sh
moon run examples/chat --target native
# Open http://127.0.0.1:3000 in two browser tabs, or connect with examples/client
```

`examples/client` connects to a Socket.IO server over HTTP long-polling, upgrades to WebSocket, sends a `chat` event with an acknowledgement and prints the relayed event:

```sh
moon run examples/client --target native -- http://localhost:3000
```

`examples/rooms` is a self-contained single-command showcase of rooms, `broadcast_except`, `Server::on_auth`, `Server::on_namespace`, client multi-namespace multiplexing (`open_namespace`), and `emit_with_ack_timeout`:

```sh
moon run examples/rooms --target native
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
