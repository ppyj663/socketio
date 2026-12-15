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
  // Acknowledgements expected for events sent by the server, by ack id.
  pending_acks : Map[Int64, (Array[@packet.Value]) -> Unit]
  mut next_ack_id : Int64
}

///|
/// The Socket.IO state of one Engine.IO session.
pub struct Client {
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
/// Disconnects this socket from its namespace.
pub fn Socket::disconnect(self : Socket) -> Unit {
  if !self.connected {
    return
  }
  self.send_packet(@packet.Packet::new(Disconnect, nsp=self.nsp))
  self.leave()
}

///|
fn Socket::leave(self : Socket) -> Unit {
  self.connected = false
  self.pending_acks.clear()
  self.client.sockets.remove(self.nsp)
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
        self.close()
      }
    Some(s) =>
      if packet.kind is Connect || packet.kind is ConnectError {
        self.close()
      } else {
        s.on_packet(packet)
      }
  }
}

///|
fn Client::connect_namespace(self : Client, packet : @packet.Packet) -> Unit {
  if !self.server.namespaces.contains(packet.nsp) {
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
  let socket = Socket::{
    sid: generate_sid(),
    nsp: packet.nsp,
    auth: packet.data,
    client: self,
    connected: true,
    listeners: [],
    pending_acks: Map([]),
    next_ack_id: 0L,
  }
  self.sockets[packet.nsp] = socket
  self.joined_once = true
  let fields : Map[String, @packet.Value] = Map([])
  fields["sid"] = String(socket.sid)
  self.send_packet(
    @packet.Packet::new(Connect, nsp=packet.nsp, data=Some(Object(fields))),
  )
  match self.server.on_connect {
    Some(cb) => deferred_connect.push((cb, socket))
    None => ()
  }
}

///|
fn Socket::on_packet(self : Socket, packet : @packet.Packet) -> Unit {
  match packet.kind {
    Disconnect => self.leave()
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
          Some(id) =>
            Some(fn(reply) {
              self.send_packet(
                @packet.Packet::new(
                  Ack,
                  nsp=self.nsp,
                  data=Some(Array(reply)),
                  id=Some(id),
                ),
              )
            })
          None => None
        }
        for (n, listener) in self.listeners {
          if n == name {
            listener(rest, ack)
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
let deferred_connect : Array[((Socket) -> Unit, Socket)] = []

///|
async fn run_deferred_connects() -> Unit {
  for ;; {
    @async.sleep(1)
    while deferred_connect.length() > 0 {
      let (cb, socket) = deferred_connect.remove(0)
      cb(socket)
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
  clients.push(client)
  session.handler = Some({
    on_message: fn(payload) { client.on_message(payload) },
    on_close: fn() { client.closed = true },
  })
}

///|
let clients : Array[Client] = []

///|
/// Closes Socket.IO clients that did not join any namespace within the
/// connect timeout.
fn check_connect_timeouts(server : Server) -> Unit {
  let now = @async.now()
  let keep : Array[Client] = []
  for c in clients {
    if c.closed || c.session.closed {
      continue
    }
    if !c.joined_once &&
      now - c.started_at >= server.options.connect_timeout.to_int64() {
      c.close()
      continue
    }
    keep.push(c)
  }
  clients.clear()
  clients.append(keep)
}
