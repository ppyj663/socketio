///|
/// Raised when a Socket.IO client cannot connect.
pub suberror ConnectError {
  ConnectError(String)
}

///|
/// The transport used by a client connection.
#derive(Eq, Debug)
pub(all) enum Transport {
  Websocket
  Polling
}

///|
/// Frames queued for the writer task.
enum Out {
  Text(String)
  Binary(Bytes)
  End
}

///|
/// A Socket.IO client connected to one namespace.
pub struct Client {
  nsp : String
  auth : @packet.Value?
  transport : Transport
  out : @async.Queue[Out]
  decoder : @packet.Decoder
  listeners : Array[
    (String, (Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit),
  ]
  disconnect_listeners : Array[(String) -> Unit]
  pending_acks : Map[Int64, (Array[@packet.Value]) -> Unit]
  mut next_ack_id : Int64
  mut sid : String
  mut engine_sid : String
  mut connected : Bool
  mut closed : Bool
  mut disconnect_reason : String?
  mut connect_error : String?
  ready : @async.Queue[Bool]
}

///|
fn Client::new(
  nsp : String,
  auth : @packet.Value?,
  transport : Transport,
) -> Client {
  {
    nsp,
    auth,
    transport,
    out: @async.Queue(kind=Unbounded),
    decoder: @packet.Decoder::new(),
    listeners: [],
    disconnect_listeners: [],
    pending_acks: Map([]),
    next_ack_id: 0L,
    sid: "",
    engine_sid: "",
    connected: false,
    closed: false,
    disconnect_reason: None,
    connect_error: None,
    ready: @async.Queue(kind=Unbounded),
  }
}

///|
/// The socket id assigned by the server in the CONNECT packet.
pub fn Client::id(self : Client) -> String {
  self.sid
}

///|
/// The namespace this client is connected to.
pub fn Client::nsp(self : Client) -> String {
  self.nsp
}

///|
/// The transport currently in use.
pub fn Client::transport(self : Client) -> Transport {
  self.transport
}

///|
/// Whether the namespace connection is open.
pub fn Client::is_connected(self : Client) -> Bool {
  self.connected && !self.closed
}

///|
fn Client::push(self : Client, item : Out) -> Unit {
  ignore(self.out.try_put(item) catch { _ => false })
}

///|
/// Queues one Engine.IO packet for sending.
fn Client::send_engine(self : Client, packet : @engineio.Packet) -> Unit {
  if self.closed {
    return
  }
  match self.transport {
    Websocket =>
      match @engineio.encode_websocket_packet(packet) {
        TextFrame(text) => self.push(Text(text))
        BinaryFrame(bytes) => self.push(Binary(bytes))
      }
    Polling => self.push(Text(@engineio.encode_polling_packet(packet)))
  }
}

///|
/// Queues a Socket.IO packet, encoded as Engine.IO message packets.
fn Client::send_packet(self : Client, packet : @packet.Packet) -> Unit {
  if self.closed {
    return
  }
  for item in @packet.encode(packet) {
    match item {
      Text(text) => self.send_engine(@engineio.Packet::text(text))
      Binary(bytes) => self.send_engine(@engineio.Packet::binary(bytes))
    }
  }
}

///|
/// Sends the CONNECT packet for the namespace.
fn Client::send_connect(self : Client) -> Unit {
  self.send_packet(@packet.Packet::new(Connect, nsp=self.nsp, data=self.auth))
}

///|
/// Registers a listener for an event. If the server requested an
/// acknowledgement, the listener receives a callback to send it.
pub fn Client::on(
  self : Client,
  event : String,
  listener : (Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit,
) -> Unit {
  self.listeners.push((event, listener))
}

///|
/// Registers a listener called once when the connection ends, with the
/// reason: `io client disconnect`, `io server disconnect`,
/// `transport close`, `transport error` or `parse error`.
pub fn Client::on_disconnect(
  self : Client,
  listener : (String) -> Unit,
) -> Unit {
  match self.disconnect_reason {
    Some(reason) => listener(reason)
    None => self.disconnect_listeners.push(listener)
  }
}

///|
/// Sends an event to the server.
pub fn Client::emit(
  self : Client,
  event : String,
  args~ : Array[@packet.Value] = [],
) -> Unit {
  if !self.is_connected() {
    return
  }
  let data : Array[@packet.Value] = [String(event)]
  data.append(args)
  self.send_packet(
    @packet.Packet::new(Event, nsp=self.nsp, data=Some(Array(data))),
  )
}

///|
/// Sends an event and calls `ack` with the arguments of the server's
/// acknowledgement. The callback is invoked at most once and is dropped if
/// the connection ends before the acknowledgement arrives.
pub fn Client::emit_with_ack(
  self : Client,
  event : String,
  args~ : Array[@packet.Value] = [],
  ack : (Array[@packet.Value]) -> Unit,
) -> Unit {
  if !self.is_connected() {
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
/// Leaves the namespace and closes the connection.
pub fn Client::disconnect(self : Client) -> Unit {
  if self.closed {
    return
  }
  if self.connected {
    self.send_packet(@packet.Packet::new(Disconnect, nsp=self.nsp))
  }
  self.send_engine(@engineio.Packet::new(Close))
  self.finish("io client disconnect")
}

///|
fn Client::finish(self : Client, reason : String) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  self.connected = false
  self.pending_acks.clear()
  self.disconnect_reason = Some(reason)
  self.push(End)
  ignore(self.ready.try_put(false) catch { _ => false })
  let listeners = self.disconnect_listeners.copy()
  self.disconnect_listeners.clear()
  for listener in listeners {
    listener(reason)
  }
}

///|
/// Handles one Engine.IO packet received from the server.
/// Returns false when the connection has ended.
fn Client::on_engine_packet(self : Client, packet : @engineio.Packet) -> Bool {
  if self.closed {
    return false
  }
  match packet.kind {
    Ping => {
      self.send_engine(@engineio.Packet::new(Pong, data=packet.data))
      true
    }
    Close => {
      self.finish("transport close")
      false
    }
    Message => {
      let decoded = try {
        match packet.data {
          Text(text) => Ok(self.decoder.add_text(text))
          Binary(bytes) => Ok(self.decoder.add_binary(bytes))
          Empty => Err(())
        }
      } catch {
        _ => Err(())
      }
      match decoded {
        Err(_) => {
          self.finish("parse error")
          false
        }
        Ok(None) => true
        Ok(Some(p)) => {
          self.on_packet(p)
          !self.closed
        }
      }
    }
    _ => true
  }
}

///|
fn Client::on_packet(self : Client, packet : @packet.Packet) -> Unit {
  if packet.nsp != self.nsp {
    return
  }
  match packet.kind {
    Connect => {
      match packet.data {
        Some(Object(fields)) =>
          match fields.get("sid") {
            Some(String(sid)) => self.sid = sid
            _ => ()
          }
        _ => ()
      }
      self.connected = true
      ignore(self.ready.try_put(true) catch { _ => false })
    }
    ConnectError => {
      self.connect_error = Some(
        match packet.data {
          Some(String(message)) => message
          Some(Object(fields)) =>
            match fields.get("message") {
              Some(String(message)) => message
              _ => "connect error"
            }
          _ => "connect error"
        },
      )
      self.finish("io server disconnect")
    }
    Disconnect => self.finish("io server disconnect")
    Event | Ack => {
      let args = match packet.data {
        Some(Array(items)) => items
        _ => []
      }
      if packet.kind is Ack {
        match packet.id {
          Some(id) =>
            match self.pending_acks.get(id) {
              Some(callback) => {
                self.pending_acks.remove(id)
                callback(args)
              }
              None => ()
            }
          None => ()
        }
        return
      }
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
    }
    _ => ()
  }
}

///|
/// Builds the Engine.IO endpoint URL for `base` and `transport`.
fn endpoint(base : String, transport : String, sid : String?) -> String {
  let mut root = base
  if root.has_suffix("/") {
    root = root[:root.length() - 1].to_owned()
  }
  if root.has_prefix("http://") {
    root = "ws://" + root[7:].to_owned()
  } else if root.has_prefix("https://") {
    root = "wss://" + root[8:].to_owned()
  }
  let mut url = root + "/socket.io/?EIO=4&transport=" + transport
  match sid {
    Some(s) => url = url + "&sid=" + s
    None => ()
  }
  url
}

///|
/// Reads the Engine.IO handshake fields the client needs.
fn handshake_sid(payload : String) -> String raise ConnectError {
  match @packet.Value::parse(payload) {
    Some(Object(fields)) =>
      match fields.get("sid") {
        Some(String(sid)) => sid
        _ => raise ConnectError("handshake without session id")
      }
    _ => raise ConnectError("invalid handshake")
  }
}

///|
/// Runs `body` with a client connected over WebSocket.
///
/// `url` is the server address, for example `http://localhost:3000`.
/// `nsp` selects the namespace and `auth` is sent in the CONNECT
/// packet. The function returns when `body` returns or when the
/// connection ends, whichever happens first.
pub async fn with_websocket(
  url : String,
  body : async (Client) -> Unit,
  nsp~ : String = "/",
  auth~ : @packet.Value? = None,
) -> Unit {
  let client = Client::new(nsp, auth, Websocket)
  let ws = @websocket.Conn::connect(endpoint(url, "websocket", None)) catch {
    _ => raise ConnectError("cannot open websocket")
  }
  let mut failure : String? = None
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() { client.write_loop_ws(ws) })
    group.spawn_bg(async fn() { client.read_loop_ws(ws) })
    match client.ready.get() {
      true => ()
      false =>
        failure = Some(
          client.connect_error.unwrap_or("connection closed during handshake"),
        )
    }
    if failure is None {
      body(client)
    }
    client.disconnect()
    // give the writer a moment to flush the disconnect packets
    @async.sleep(50)
    group.return_immediately(())
  })
  ws.close()
  match failure {
    Some(message) => raise ConnectError(message)
    None => ()
  }
}

///|
async fn Client::read_loop_ws(self : Client, ws : @websocket.Conn) -> Unit {
  // The first packet must be the Engine.IO handshake.
  let first = read_ws_packet(ws)
  let sid = match first {
    Some({ kind: Open, data: Text(payload), }) =>
      Some(handshake_sid(payload)) catch {
        _ => None
      }
    _ => None
  }
  match sid {
    Some(sid) => {
      self.engine_sid = sid
      self.send_connect()
    }
    None => {
      self.finish("transport error")
      return
    }
  }
  for ;; {
    match read_ws_packet(ws) {
      None => break
      Some(packet) => if !self.on_engine_packet(packet) { break }
    }
  }
  self.finish("transport close")
}

///|
async fn read_ws_packet(ws : @websocket.Conn) -> @engineio.Packet? {
  let msg = ws.recv() catch { _ => return None }
  let data = msg.read_all()
  let frame = match msg.kind {
    Binary => @engineio.BinaryFrame(data.binary())
    Text =>
      match (Some(data.text()) catch { _ => None }) {
        Some(text) => @engineio.TextFrame(text)
        None => return None
      }
  }
  Some(@engineio.decode_websocket_frame(frame)) catch {
    _ => None
  }
}

///|
async fn Client::write_loop_ws(self : Client, ws : @websocket.Conn) -> Unit {
  for ;; {
    match self.out.get() {
      Text(text) => ws.send_text(text) catch { _ => break }
      Binary(bytes) => ws.send_binary(bytes) catch { _ => break }
      End => break
    }
  }
  ws.send_close() catch {
    _ => ()
  }
}
