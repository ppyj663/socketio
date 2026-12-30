///|
/// A client connected to one namespace.
pub struct Socket {
  sid : String
  nsp : String
  auth : @packet.Value?
  client : Client
  mut connected : Bool
  listeners : Array[
    (String, (Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit),
  ]
  any_listeners : Array[
    (String, Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit,
  ]
  // Acknowledgements expected for events sent by the server, by ack id.
  pending_acks : Map[Int64, (Array[@packet.Value]) -> Unit]
  mut next_ack_id : Int64
  disconnect_listeners : Array[(String) -> Unit]
  mut disconnect_reason : String?
  rooms : Array[String]
  data : Map[String, @packet.Value]
  // Events/acks that arrive before the deferred on_connect callback registers listeners.
  mut ready : Bool
  early_packets : Array[@packet.Packet]
}

///|
/// The Socket.IO state of one Engine.IO session.
struct Client {
  session : Session
  server : Server
  decoder : @packet.Decoder
  sockets : Map[String, Socket]
  mut joined_once : Bool
  mut closed : Bool
  started_at : Int64
}

///|
pub fn Socket::id(self : Socket) -> String {
  self.sid
}

///|
pub fn Socket::nsp(self : Socket) -> String {
  self.nsp
}

///|
/// Whether this socket is still connected to its namespace. Returns false
/// once the client or the server has left the namespace, or once the
/// underlying connection has been closed.
pub fn Socket::is_connected(self : Socket) -> Bool {
  self.connected && !self.client.closed && !self.client.session.closed
}

///|
/// The payload sent by the client in its CONNECT packet, if any.
pub fn Socket::auth(self : Socket) -> @packet.Value? {
  self.auth
}

///|
/// Returns a copy of the query parameters sent on the Engine.IO handshake.
pub fn Socket::query(self : Socket) -> Map[String, String] {
  self.client.session.query()
}

///|
/// Stores a custom value associated with this socket under `key`.
pub fn Socket::set_data(
  self : Socket,
  key : String,
  value : @packet.Value,
) -> Unit {
  self.data[key] = value
}

///|
/// Retrieves the custom value stored under `key` for this socket, if any.
pub fn Socket::get_data(self : Socket, key : String) -> @packet.Value? {
  self.data.get(key)
}

///|
/// Removes any custom value stored under `key` for this socket.
pub fn Socket::remove_data(self : Socket, key : String) -> Unit {
  self.data.remove(key)
}

///|
fn Socket::send_packet(self : Socket, packet : @packet.Packet) -> Unit {
  self.client.send_packet(packet)
}

///|
/// Sends an event to this client.
pub fn Socket::emit(
  self : Socket,
  event : String,
  args~ : Array[@packet.Value] = [],
  id~ : Int64? = None,
) -> Unit {
  if !self.connected {
    return
  }
  let data : Array[@packet.Value] = [String(event)]
  data.append(args)
  self.send_packet(
    @packet.Packet::new(Event, nsp=self.nsp, data=Some(Array(data)), id~),
  )
}

///|
/// Sends an event to this client and calls `ack` with the arguments of the
/// acknowledgement sent back by the client. Acknowledgements that contain
/// binary data are delivered as well; binary arguments are `Binary` values.
/// The callback is invoked at most once. If the socket is disconnected, or
/// disconnects before the acknowledgement arrives, the callback is never
/// invoked.
pub fn Socket::emit_with_ack(
  self : Socket,
  event : String,
  args~ : Array[@packet.Value] = [],
  ack : (Array[@packet.Value]) -> Unit,
) -> Unit {
  if !self.connected {
    return
  }
  let id = self.next_ack_id
  self.next_ack_id = id + 1L
  self.pending_acks[id] = ack
  let data : Array[@packet.Value] = [String(event)]
  data.append(args)
  self.send_packet(
    @packet.Packet::new(
      Event,
      nsp=self.nsp,
      data=Some(Array(data)),
      id=Some(id),
    ),
  )
}

///|
/// Sends an event to this client and awaits its acknowledgement up to
/// `timeout_ms` milliseconds. Returns `Some(args)` if the acknowledgement
/// arrives in time, or `None` if it times out or the socket disconnects.
pub async fn Socket::emit_with_ack_timeout(
  self : Socket,
  event : String,
  args~ : Array[@packet.Value] = [],
  timeout_ms~ : Int32 = 5000,
) -> Array[@packet.Value]? {
  if !self.is_connected() {
    return None
  }
  let id = self.next_ack_id
  self.next_ack_id = id + 1L
  let result : @async.Queue[Array[@packet.Value]?] = @async.Queue(
    kind=Unbounded,
  )
  self.pending_acks[id] = fn(reply) {
    ignore(result.try_put(Some(reply)) catch { _ => false })
  }
  self.on_disconnect(fn(_reason) {
    ignore(result.try_put(None) catch { _ => false })
  })
  let data : Array[@packet.Value] = [String(event)]
  data.append(args)
  self.send_packet(
    @packet.Packet::new(
      Event,
      nsp=self.nsp,
      data=Some(Array(data)),
      id=Some(id),
    ),
  )
  let got = @async.with_timeout_opt(timeout_ms, async fn() { result.get() }) catch {
    _ => None
  }
  self.pending_acks.remove(id)
  match got {
    Some(Some(reply)) => Some(reply)
    _ => None
  }
}

///|
/// Delivers an acknowledgement received from the client to the callback
/// registered for its id, if any.
fn Socket::on_ack(self : Socket, packet : @packet.Packet) -> Unit {
  let id = match packet.id {
    Some(id) => id
    None => return
  }
  let callback = match self.pending_acks.get(id) {
    Some(cb) => cb
    None => return
  }
  self.pending_acks.remove(id)
  let args = match packet.data {
    Some(Array(items)) => items
    _ => []
  }
  callback(args)
}

///|
/// Registers a listener for an event. If the client requested an
/// acknowledgement, the listener receives a callback to send it.
pub fn Socket::on(
  self : Socket,
  event : String,
  listener : (Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit,
) -> Unit {
  self.listeners.push((event, listener))
}

///|
/// Registers a one-time listener for `event` that fires at most once.
pub fn Socket::once(
  self : Socket,
  event : String,
  listener : (Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit,
) -> Unit {
  let mut fired = false
  self.listeners.push(
    (
      event,
      fn(args, ack) {
        if fired {
          return
        }
        fired = true
        listener(args, ack)
      },
    ),
  )
}

///|
/// Registers a catch-all listener invoked for every incoming event with
/// `(event_name, args, ack)`.
pub fn Socket::on_any(
  self : Socket,
  listener : (String, Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit,
) -> Unit {
  self.any_listeners.push(listener)
}

///|
/// Removes all catch-all listeners registered with `Socket::on_any`.
pub fn Socket::off_any(self : Socket) -> Unit {
  self.any_listeners.clear()
}

///|
/// Removes all listeners registered for `event`.
pub fn Socket::off(self : Socket, event : String) -> Unit {
  let kept = self.listeners.filter(fn(entry) { entry.0 != event })
  self.listeners.clear()
  self.listeners.append(kept)
}

///|
/// Adds this socket to `room`.
pub fn Socket::join(self : Socket, room : String) -> Unit {
  if !self.is_connected() {
    return
  }
  if !self.rooms.contains(room) {
    self.rooms.push(room)
  }
}

///|
/// Removes this socket from `room`.
pub fn Socket::leave_room(self : Socket, room : String) -> Unit {
  let kept = self.rooms.filter(fn(r) { r != room })
  self.rooms.clear()
  self.rooms.append(kept)
}

///|
/// Whether this socket is currently a member of `room`.
pub fn Socket::in_room(self : Socket, room : String) -> Bool {
  self.rooms.contains(room)
}

///|
/// Returns the list of rooms this socket currently belongs to.
pub fn Socket::rooms(self : Socket) -> Array[String] {
  self.rooms.copy()
}

///|
/// Removes this socket from all custom rooms while keeping its own `sid` room.
pub fn Socket::leave_all_rooms(self : Socket) -> Unit {
  self.rooms.clear()
  if self.is_connected() {
    self.rooms.push(self.sid)
  }
}

///|
/// Emits an event to every other connected socket in the same namespace.
pub fn Socket::broadcast(
  self : Socket,
  event : String,
  args~ : Array[@packet.Value] = [],
) -> Unit {
  let peers = self.client.server.sockets.copy()
  for peer in peers {
    if peer.is_connected() && peer.nsp == self.nsp && peer.sid != self.sid {
      peer.emit(event, args~)
    }
  }
}

///|
/// Emits an event to every other connected socket in `room` within the same
/// namespace.
pub fn Socket::broadcast_to(
  self : Socket,
  room : String,
  event : String,
  args~ : Array[@packet.Value] = [],
) -> Unit {
  let peers = self.client.server.sockets.copy()
  for peer in peers {
    if peer.is_connected() &&
      peer.nsp == self.nsp &&
      peer.sid != self.sid &&
      peer.in_room(room) {
      peer.emit(event, args~)
    }
  }
}

///|
/// Emits an event at most once to every other connected socket in the same
/// namespace belonging to any room in `rooms`.
pub fn Socket::broadcast_to_rooms(
  self : Socket,
  rooms : Array[String],
  event : String,
  args~ : Array[@packet.Value] = [],
) -> Unit {
  let peers = self.client.server.sockets.copy()
  for peer in peers {
    if peer.is_connected() &&
      peer.nsp == self.nsp &&
      peer.sid != self.sid &&
      rooms.iter().any(fn(r) { peer.in_room(r) }) {
      peer.emit(event, args~)
    }
  }
}

///|
/// Emits an event to every other connected socket in the same namespace that
/// is NOT in `room`.
pub fn Socket::broadcast_except(
  self : Socket,
  room : String,
  event : String,
  args~ : Array[@packet.Value] = [],
) -> Unit {
  let peers = self.client.server.sockets.copy()
  for peer in peers {
    if peer.is_connected() &&
      peer.nsp == self.nsp &&
      peer.sid != self.sid &&
      !peer.in_room(room) {
      peer.emit(event, args~)
    }
  }
}

///|
/// Registers a listener that is called once when this socket is disconnected,
/// with the reason of the disconnection:
///
/// - `client namespace disconnect`: the client left the namespace
/// - `server namespace disconnect`: the server called `Socket::disconnect`
/// - `transport close`: the underlying connection was closed by either side
/// - `transport error`: the connection was closed because of invalid packets
/// - `ping timeout`: the client stopped answering heartbeat pings
/// - `parse error`: a Socket.IO packet could not be decoded
///
/// If the socket is already disconnected, the listener is called immediately.
pub fn Socket::on_disconnect(
  self : Socket,
  listener : (String) -> Unit,
) -> Unit {
  match self.disconnect_reason {
    Some(reason) => listener(reason)
    None => self.disconnect_listeners.push(listener)
  }
}

///|
/// Disconnects this socket from its namespace.
pub fn Socket::disconnect(self : Socket) -> Unit {
  if !self.connected {
    return
  }
  self.send_packet(@packet.Packet::new(Disconnect, nsp=self.nsp))
  self.leave("server namespace disconnect")
}

///|
fn Socket::leave(self : Socket, reason : String) -> Unit {
  self.client.sockets.remove(self.nsp)
  self.finish(reason)
}

///|
/// Marks the socket as disconnected and notifies its listeners once.
fn Socket::finish(self : Socket, reason : String) -> Unit {
  self.connected = false
  self.pending_acks.clear()
  self.rooms.clear()
  let kept = self.client.server.sockets.filter(fn(s) { s.sid != self.sid })
  self.client.server.sockets.clear()
  self.client.server.sockets.append(kept)
  if self.disconnect_reason is Some(_) {
    return
  }
  self.disconnect_reason = Some(reason)
  let listeners = self.disconnect_listeners.copy()
  self.disconnect_listeners.clear()
  for listener in listeners {
    listener(reason)
  }
}

///|
/// Disconnects every socket of this client because the connection ended.
fn Client::end_sockets(self : Client, reason : String) -> Unit {
  let sockets : Array[Socket] = []
  for _, s in self.sockets {
    sockets.push(s)
  }
  self.sockets.clear()
  for s in sockets {
    s.finish(reason)
  }
}

///|
fn Client::send_packet(self : Client, packet : @packet.Packet) -> Unit {
  if self.closed {
    return
  }
  let encoded = @packet.encode(packet)
  for item in encoded {
    match item {
      Text(text) => self.session.send_message(Text(text)) |> ignore
      Binary(bytes) => self.session.send_message(Binary(bytes))
    }
  }
}

///|
fn Client::close(self : Client) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  self.session.close_reason = "parse error"
  self.session.close()
}

///|
/// Handles one Engine.IO message payload.
fn Client::on_message(self : Client, payload : @engineio.Payload) -> Unit {
  if self.closed {
    return
  }
  let decoded = match payload {
    Text(text) =>
      if text.length() == 0 {
        Err(())
      } else {
        Ok(
          // The Engine.IO message prefix is not part of the payload here.
          self.decoder.add_text(text),
        ) catch {
          _ => Err(())
        }
      }
    Binary(bytes) => Ok(self.decoder.add_binary(bytes)) catch { _ => Err(()) }
    Empty => Err(())
  }
  match decoded {
    Err(_) => self.close()
    Ok(None) => ()
    Ok(Some(packet)) => self.on_packet(packet)
  }
}

///|
fn Client::on_packet(self : Client, packet : @packet.Packet) -> Unit {
  let socket = self.sockets.get(packet.nsp)
  match socket {
    None =>
      if packet.kind is Connect {
        self.connect_namespace(packet)
      } else {
        // No CONNECT received first, or packet for a namespace not joined.
        self.session.close_reason = "transport error"
        self.close()
      }
    Some(s) =>
      if packet.kind is Connect || packet.kind is ConnectError {
        self.session.close_reason = "transport error"
        self.close()
      } else {
        s.on_packet(packet)
      }
  }
}

///|
fn Client::connect_namespace(self : Client, packet : @packet.Packet) -> Unit {
  if !self.server.allows_namespace(packet.nsp) {
    self.send_packet(
      @packet.Packet::new(
        ConnectError,
        nsp=packet.nsp,
        data=Some(
          Object(Map([("message", @packet.Value::String("Invalid namespace"))])),
        ),
      ),
    )
    return
  }
  match self.server.on_auth {
    Some(validator) =>
      match validator(packet.nsp, packet.data) {
        Some(message) => {
          self.send_packet(
            @packet.Packet::new(
              ConnectError,
              nsp=packet.nsp,
              data=Some(
                Object(Map([("message", @packet.Value::String(message))])),
              ),
            ),
          )
          return
        }
        None => ()
      }
    None => ()
  }
  let has_handlers = self.server.on_connect is Some(_) ||
    self.server.nsp_handlers.contains(packet.nsp)
  let sid = generate_sid()
  let socket = Socket::{
    sid,
    nsp: packet.nsp,
    auth: packet.data,
    client: self,
    connected: true,
    listeners: [],
    any_listeners: [],
    pending_acks: Map([]),
    next_ack_id: 0L,
    disconnect_listeners: [],
    disconnect_reason: None,
    rooms: [sid],
    data: Map([]),
    ready: !has_handlers,
    early_packets: [],
  }
  self.sockets[packet.nsp] = socket
  self.server.sockets.push(socket)
  self.joined_once = true
  let fields : Map[String, @packet.Value] = Map([])
  fields["sid"] = String(socket.sid)
  self.send_packet(
    @packet.Packet::new(Connect, nsp=packet.nsp, data=Some(Object(fields))),
  )
  if has_handlers {
    self.server.deferred_connect.push((@async.now(), socket))
  }
}

///|
fn Socket::on_packet(self : Socket, packet : @packet.Packet) -> Unit {
  if !self.ready && (packet.kind is Event || packet.kind is Ack) {
    self.early_packets.push(packet)
    return
  }
  match packet.kind {
    Disconnect => self.leave("client namespace disconnect")
    Event | Ack => {
      let args = match packet.data {
        Some(Array(items)) => items
        _ => []
      }
      if packet.kind is Event {
        if args.length() == 0 {
          return
        }
        let name = match args[0] {
          String(s) => s
          other => other.stringify()
        }
        let rest = args[1:].to_owned()
        let ack : ((Array[@packet.Value]) -> Unit)? = match packet.id {
          Some(id) => {
            let mut sent = false
            Some(fn(reply) {
              if sent {
                return
              }
              sent = true
              self.send_packet(
                @packet.Packet::new(
                  Ack,
                  nsp=self.nsp,
                  data=Some(Array(reply)),
                  id=Some(id),
                ),
              )
            })
          }
          None => None
        }
        let any_snapshot = self.any_listeners.copy()
        for listener in any_snapshot {
          listener(name, rest, ack)
        }
        let snapshot = self.listeners.copy()
        for entry in snapshot {
          if entry.0 == name {
            (entry.1)(rest, ack)
          }
        }
      } else {
        self.on_ack(packet)
      }
    }
    _ => ()
  }
}

///|
/// Connection callbacks are invoked on a later scheduler turn, after the
/// CONNECT response has been written, like the reference implementation does.
async fn Server::run_deferred_connects(self : Server) -> Unit {
  for ;; {
    @async.sleep(2)
    let now = @async.now()
    let remaining : Array[(Int64, Socket)] = []
    let ready : Array[Socket] = []
    for item in self.deferred_connect {
      let (queued_at, socket) = item
      if now - queued_at >= 5L {
        ready.push(socket)
      } else {
        remaining.push(item)
      }
    }
    self.deferred_connect.clear()
    self.deferred_connect.append(remaining)
    for socket in ready {
      match self.on_connect {
        Some(cb) => cb(socket)
        None => ()
      }
      match self.nsp_handlers.get(socket.nsp) {
        Some(handlers) =>
          for cb in handlers.copy() {
            cb(socket)
          }
        None => ()
      }
      socket.ready = true
      let buffered = socket.early_packets.copy()
      socket.early_packets.clear()
      for p in buffered {
        if !socket.is_connected() {
          break
        }
        socket.on_packet(p)
      }
    }
  }
}

///|
fn Server::attach_socketio(self : Server, session : Session) -> Unit {
  let client = Client::{
    session,
    server: self,
    decoder: @packet.Decoder::new(),
    sockets: Map([]),
    joined_once: false,
    closed: false,
    started_at: @async.now(),
  }
  self.sio_clients.push(client)
  session.handler = Some({
    on_message: fn(payload) { client.on_message(payload) },
    on_close: fn() {
      client.closed = true
      client.end_sockets(session.close_reason)
    },
  })
}

///|
/// Closes Socket.IO clients that did not join any namespace within the
/// connect timeout.
fn Server::check_connect_timeouts(self : Server) -> Unit {
  let now = @async.now()
  let keep : Array[Client] = []
  for c in self.sio_clients {
    if c.closed || c.session.closed {
      continue
    }
    if !c.joined_once &&
      now - c.started_at >= self.options.connect_timeout.to_int64() {
      c.close()
      continue
    }
    keep.push(c)
  }
  self.sio_clients.clear()
  self.sio_clients.append(keep)
}
