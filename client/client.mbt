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
  // Tells the polling writer to stop and hand the queue to the WebSocket.
  Handover
}

///|
/// A Socket.IO client connected to one namespace.
pub struct Client {
  nsp : String
  auth : @packet.Value?
  mut transport : Transport
  out : @async.Queue[Out]
  decoder : @packet.Decoder
  listeners : Array[
    (String, (Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit),
  ]
  any_listeners : Array[
    (String, Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit,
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
  mut polling_paused : Bool
  // Set while an upgrade probe is waiting for its answer.
  probe_reply : @async.Queue[Bool]
  mut upgrading : Bool
  reader_stopped : @async.Queue[Bool]
  writer_stopped : @async.Queue[Bool]
  writer_done : @async.Queue[Bool]
  // Heartbeat monitoring (Engine.IO v4: pingInterval + pingTimeout).
  mut ping_interval : Int64
  mut ping_timeout : Int64
  mut ping_deadline : Int64
  mut heartbeat_active : Bool
  // Events received before the application could register listeners.
  early_events : Array[@packet.Packet]
  mut buffering : Bool
  // Multi-namespace multiplexing over one shared Engine.IO connection.
  parent : Client?
  peers : Map[String, Client]
}

///|
fn Client::new(
  nsp : String,
  auth : @packet.Value?,
  transport : Transport,
  parent~ : Client? = None,
) -> Client {
  {
    nsp,
    auth,
    transport,
    out: @async.Queue(kind=Unbounded),
    decoder: @packet.Decoder::new(),
    listeners: [],
    any_listeners: [],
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
    polling_paused: false,
    probe_reply: @async.Queue(kind=Unbounded),
    upgrading: false,
    reader_stopped: @async.Queue(kind=Unbounded),
    writer_stopped: @async.Queue(kind=Unbounded),
    writer_done: @async.Queue(kind=Unbounded),
    ping_interval: 25000L,
    ping_timeout: 20000L,
    ping_deadline: 0L,
    heartbeat_active: false,
    early_events: [],
    buffering: true,
    parent,
    peers: Map([]),
  }
}

///|
fn Client::root(self : Client) -> Client {
  match self.parent {
    Some(p) => p
    None => self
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
  self.root().transport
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
  let target = self.root()
  if target.closed {
    return
  }
  for item in @packet.encode(packet) {
    match item {
      Text(text) => target.send_engine(@engineio.Packet::text(text))
      Binary(bytes) => target.send_engine(@engineio.Packet::binary(bytes))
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
/// Removes all listeners registered for `event`.
pub fn Client::off(self : Client, event : String) -> Unit {
  let kept = self.listeners.filter(fn(entry) { entry.0 != event })
  self.listeners.clear()
  self.listeners.append(kept)
}

///|
/// Registers a one-time listener for `event` that fires at most once.
pub fn Client::once(
  self : Client,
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
pub fn Client::on_any(
  self : Client,
  listener : (String, Array[@packet.Value], ((Array[@packet.Value]) -> Unit)?) -> Unit,
) -> Unit {
  self.any_listeners.push(listener)
}

///|
/// Removes all catch-all listeners registered with `Client::on_any`.
pub fn Client::off_any(self : Client) -> Unit {
  self.any_listeners.clear()
}

///|
/// Suspends until the connection closes and returns the disconnect reason.
/// If the connection is already closed, returns the reason immediately.
pub async fn Client::wait_closed(self : Client) -> String {
  match self.disconnect_reason {
    Some(reason) => reason
    None => {
      let done : @async.Queue[String] = @async.Queue(kind=Unbounded)
      self.on_disconnect(fn(reason) {
        ignore(done.try_put(reason) catch { _ => false })
      })
      done.get()
    }
  }
}

///|
/// Registers a listener called once when the connection ends, with the
/// reason: `io client disconnect`, `io server disconnect`, `ping timeout`,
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
/// Sends an event and awaits the server's acknowledgement up to `timeout_ms`
/// milliseconds. Returns `Some(args)` if the acknowledgement arrives in time,
/// or `None` if it times out or the connection closes first.
pub async fn Client::emit_with_ack_timeout(
  self : Client,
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
/// Leaves the namespace and, for the primary client, closes the underlying
/// connection. For a multiplexed namespace opened with `open_namespace`,
/// leaves only that namespace without closing the shared connection.
pub fn Client::disconnect(self : Client) -> Unit {
  if self.closed {
    return
  }
  if self.connected {
    self.send_packet(@packet.Packet::new(Disconnect, nsp=self.nsp))
  }
  match self.parent {
    Some(root) => {
      root.peers.remove(self.nsp)
      self.finish("io client disconnect")
    }
    None => {
      self.send_engine(@engineio.Packet::new(Close))
      self.finish("io client disconnect")
    }
  }
}

///|
/// Opens an additional Socket.IO namespace on the same underlying Engine.IO
/// connection (multiplexing).
///
/// If the server rejects the namespace with `CONNECT_ERROR`, `ConnectError` is
/// raised without closing the shared Engine.IO connection. Disconnecting the
/// returned `Client` leaves only that namespace.
pub async fn Client::open_namespace(
  self : Client,
  nsp : String,
  auth~ : @packet.Value? = None,
  connect_timeout~ : Int32 = 20000,
  setup~ : (Client) -> Unit = fn(_client) { () },
) -> Client {
  let root = self.root()
  if root.closed {
    raise ConnectError("connection is closed")
  }
  if nsp == root.nsp || root.peers.contains(nsp) {
    raise ConnectError("namespace already open: " + nsp)
  }
  let child = Client::new(nsp, auth, root.transport, parent=Some(root))
  child.engine_sid = root.engine_sid
  root.peers[nsp] = child
  child.send_connect()
  let ready_res = @async.with_timeout_opt(connect_timeout, async fn() {
    child.ready.get()
  }) catch {
    _ => None
  }
  match ready_res {
    Some(true) => {
      setup(child)
      child.stop_buffering()
      child
    }
    Some(false) => {
      root.peers.remove(nsp)
      raise ConnectError(
        child.connect_error.unwrap_or("connection closed during handshake"),
      )
    }
    None => {
      root.peers.remove(nsp)
      child.finish("connect timeout")
      raise ConnectError("connect timeout")
    }
  }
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
  match self.parent {
    Some(root) => root.peers.remove(self.nsp)
    None => {
      self.push(End)
      let children : Array[Client] = []
      for _, child in self.peers {
        children.push(child)
      }
      self.peers.clear()
      for child in children {
        child.finish(reason)
      }
    }
  }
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
      self.reset_ping_deadline()
      self.send_engine(@engineio.Packet::new(Pong, data=packet.data))
      true
    }
    Pong => {
      if self.upgrading {
        ignore(
          self.probe_reply.try_put(packet.data is Text("probe")) catch {
            _ => false
          },
        )
      }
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
    if self.parent is None {
      match self.peers.get(packet.nsp) {
        Some(child) => child.on_packet(packet)
        None => ()
      }
    }
    return
  }
  match packet.kind {
    Connect => {
      if self.connected {
        return
      }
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
      if self.buffering {
        self.early_events.push(packet)
        return
      }
      self.dispatch_event(packet)
    }
    _ => ()
  }
}

///|
/// Calls the listeners registered for an EVENT packet.
fn Client::dispatch_event(self : Client, packet : @packet.Packet) -> Unit {
  let args = match packet.data {
    Some(Array(items)) => items
    _ => []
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
}

///|
/// Delivers events that arrived before `setup` registered listeners.
fn Client::stop_buffering(self : Client) -> Unit {
  self.buffering = false
  let events = self.early_events.copy()
  self.early_events.clear()
  for packet in events {
    if self.closed {
      break
    }
    self.dispatch_event(packet)
  }
}

///|
/// Appends extra query parameters to an Engine.IO endpoint URL.
fn append_query(url : String, query : Map[String, String]) -> String {
  let mut out = url
  for k, v in query {
    if k == "EIO" || k == "transport" || k == "sid" {
      continue
    }
    out = out + "&" + k + "=" + v
  }
  out
}

///|
/// Builds the Engine.IO endpoint URL for `base` and `transport`.
fn endpoint(
  base : String,
  transport : String,
  sid : String?,
  query : Map[String, String],
) -> String {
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
  append_query(url, query)
}

///|
priv struct HandshakeInfo {
  sid : String
  upgrades : Array[String]
  ping_interval : Int64
  ping_timeout : Int64
}

///|
/// Reads the Engine.IO handshake fields the client needs.
fn parse_handshake(payload : String) -> HandshakeInfo raise ConnectError {
  match @packet.Value::parse(payload) {
    Some(Object(fields)) => {
      let sid = match fields.get("sid") {
        Some(String(sid)) => sid
        _ => raise ConnectError("handshake without session id")
      }
      let upgrades : Array[String] = []
      match fields.get("upgrades") {
        Some(Array(items)) =>
          for item in items {
            match item {
              String(s) => upgrades.push(s)
              _ => ()
            }
          }
        _ => ()
      }
      let ping_interval = match fields.get("pingInterval") {
        Some(Number(n, ..)) if n > 0.0 => n.to_int64()
        _ => 25000L
      }
      let ping_timeout = match fields.get("pingTimeout") {
        Some(Number(n, ..)) if n > 0.0 => n.to_int64()
        _ => 20000L
      }
      { sid, upgrades, ping_interval, ping_timeout, }
    }
    _ => raise ConnectError("invalid handshake")
  }
}

///|
fn Client::reset_ping_deadline(self : Client) -> Unit {
  self.ping_deadline = @async.now() + self.ping_interval + self.ping_timeout
  self.heartbeat_active = true
}

///|
/// Closes the connection if no server ping arrives within pingInterval + pingTimeout.
async fn Client::heartbeat_loop(self : Client) -> Unit {
  while !self.closed {
    @async.sleep(20)
    if self.closed {
      break
    }
    if self.heartbeat_active && @async.now() >= self.ping_deadline {
      self.finish("ping timeout")
      break
    }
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
  query~ : Map[String, String] = Map([]),
  connect_timeout~ : Int32 = 20000,
  setup~ : (Client) -> Unit = fn(_client) { () },
) -> Unit {
  let client = Client::new(nsp, auth, Websocket)
  let ws = @websocket.Conn::connect(endpoint(url, "websocket", None, query)) catch {
    _ => raise ConnectError("cannot open websocket")
  }
  let mut failure : String? = None
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() { client.write_loop_ws(ws) })
    group.spawn_bg(async fn() { client.read_loop_ws(ws) })
    group.spawn_bg(async fn() { client.heartbeat_loop() })
    let ready_res = @async.with_timeout_opt(connect_timeout, async fn() {
      client.ready.get()
    }) catch {
      _ => None
    }
    match ready_res {
      Some(true) => ()
      Some(false) =>
        failure = Some(
          client.connect_error.unwrap_or("connection closed during handshake"),
        )
      None => failure = Some("connect timeout")
    }
    if failure is None {
      setup(client)
      client.stop_buffering()
      body(client)
    }
    client.disconnect()
    // wait for the writer to flush the queued disconnect packets
    ignore(
      @async.with_timeout_opt(500, async fn() {
        ignore(client.writer_done.get())
      }) catch {
        _ => None
      },
    )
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
  let info = match first {
    Some({ kind: Open, data: Text(payload), }) =>
      Some(parse_handshake(payload)) catch {
        _ => None
      }
    _ => None
  }
  match info {
    Some(h) => {
      self.engine_sid = h.sid
      self.ping_interval = h.ping_interval
      self.ping_timeout = h.ping_timeout
      self.reset_ping_deadline()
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
  let data = msg.read_all() catch { _ => return None }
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
      Handover => ()
    }
  }
  ws.send_close() catch {
    _ => ()
  }
  ignore(self.writer_done.try_put(true) catch { _ => false })
}

///|
/// HTTP long-polling endpoint.
fn polling_endpoint(
  base : String,
  sid : String?,
  query : Map[String, String],
) -> String {
  let mut root = base
  if root.has_suffix("/") {
    root = root[:root.length() - 1].to_owned()
  }
  if root.has_prefix("ws://") {
    root = "http://" + root[5:].to_owned()
  } else if root.has_prefix("wss://") {
    root = "https://" + root[6:].to_owned()
  }
  let mut url = root + "/socket.io/?EIO=4&transport=polling"
  match sid {
    Some(s) => url = url + "&sid=" + s
    None => ()
  }
  append_query(url, query)
}

///|
/// Splits a polling payload into Engine.IO packets.
fn decode_polling(body : String) -> Array[@engineio.Packet]? {
  if body.length() == 0 {
    return Some([])
  }
  Some(@engineio.decode_polling_payload(body)) catch {
    _ => None
  }
}

///|
/// Performs the polling handshake and returns the parsed handshake info.
async fn polling_handshake(
  url : String,
  query : Map[String, String],
) -> HandshakeInfo raise ConnectError {
  let (response, body) = @http.get(polling_endpoint(url, None, query)) catch {
    _ => raise ConnectError("cannot reach server")
  }
  if response.code != 200 {
    raise ConnectError(
      "handshake failed with status " + response.code.to_string(),
    )
  }
  let text = body.text() catch { _ => raise ConnectError("invalid handshake") }
  let packets = match decode_polling(text) {
    Some(p) => p
    None => raise ConnectError("invalid handshake")
  }
  if packets.length() == 0 || !(packets[0].kind is Open) {
    raise ConnectError("invalid handshake")
  }
  match packets[0].data {
    Text(payload) => parse_handshake(payload)
    _ => raise ConnectError("invalid handshake")
  }
}

///|
/// Sends queued packets with HTTP POST requests.
async fn Client::polling_writer(
  self : Client,
  url : String,
  query : Map[String, String],
) -> Unit {
  for ;; {
    let mut batch : Array[Out] = [self.out.get()]
    // gather packets that are already queued
    while (self.out.try_get() catch { _ => None }) is Some(item) {
      batch.push(item)
    }
    if batch.iter().any(fn(item) { item is Handover }) ||
      self.transport is Websocket {
      batch = batch.filter(fn(item) { !(item is Handover) })
      // Upgraded: hand the queued packets over to the WebSocket writer.
      for item in batch {
        self.push(item)
      }
      ignore(self.writer_stopped.try_put(true) catch { _ => false })
      return
    }
    let pending : Array[String] = []
    let mut ended = false
    for item in batch {
      match item {
        End => ended = true
        Text(text) => pending.push(text)
        Binary(bytes) => pending.push("b" + @base64.encode(bytes))
        Handover => ()
      }
    }
    if !self.post_payload(url, query, pending) {
      self.finish("transport error")
      break
    }
    if ended {
      break
    }
  }
  ignore(self.writer_stopped.try_put(true) catch { _ => false })
  ignore(self.writer_done.try_put(true) catch { _ => false })
}

///|
async fn Client::post_payload(
  self : Client,
  url : String,
  query : Map[String, String],
  pending : Array[String],
) -> Bool {
  if pending.length() == 0 {
    return true
  }
  let payload = pending.join("\u001e")
  let result = @http.post(
    polling_endpoint(url, Some(self.engine_sid), query),
    payload,
  ) catch {
    _ => return false
  }
  result.0.code == 200
}

///|
/// Receives packets with HTTP long-polling GET requests.
async fn Client::polling_reader(
  self : Client,
  url : String,
  query : Map[String, String],
) -> Unit {
  while !self.closed && !self.polling_paused {
    let result = Some(
      @http.get(polling_endpoint(url, Some(self.engine_sid), query)),
    ) catch {
      _ => None
    }
    match result {
      None => {
        if !self.polling_paused &&
          !self.upgrading &&
          !(self.transport is Websocket) {
          self.finish("transport error")
        }
        break
      }
      Some((response, body)) => {
        if response.code != 200 {
          if !self.polling_paused &&
            !self.upgrading &&
            !(self.transport is Websocket) {
            self.finish("transport close")
          }
          break
        }
        let text = body.text() catch { _ => "" }
        match decode_polling(text) {
          None => {
            if !self.polling_paused && !(self.transport is Websocket) {
              self.finish("parse error")
            }
            break
          }
          Some(packets) =>
            for packet in packets {
              if (packet.kind is Noop || packet.kind is Close) &&
                (
                  self.polling_paused ||
                  self.upgrading ||
                  self.transport is Websocket
                ) {
                // The server ends the superseded polling GET with a noop or close.
                break
              }
              if !self.on_engine_packet(packet) {
                break
              }
            }
        }
      }
    }
  }
  ignore(self.reader_stopped.try_put(true) catch { _ => false })
}

///|
/// Runs `body` with a client connected over HTTP long-polling.
///
/// The arguments have the same meaning as for `with_websocket`.
pub async fn with_polling(
  url : String,
  body : async (Client) -> Unit,
  nsp~ : String = "/",
  auth~ : @packet.Value? = None,
  query~ : Map[String, String] = Map([]),
  connect_timeout~ : Int32 = 20000,
  setup~ : (Client) -> Unit = fn(_client) { () },
  upgrade~ : Bool = true,
) -> Unit {
  let info = polling_handshake(url, query)
  let can_upgrade = info.upgrades.contains("websocket")
  let client = Client::new(nsp, auth, Polling)
  let mut upgraded_ws : @websocket.Conn? = None
  client.engine_sid = info.sid
  client.ping_interval = info.ping_interval
  client.ping_timeout = info.ping_timeout
  client.reset_ping_deadline()
  client.send_connect()
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() { client.polling_writer(url, query) })
    group.spawn_bg(async fn() { client.polling_reader(url, query) })
    group.spawn_bg(async fn() { client.heartbeat_loop() })
    let ready_res = @async.with_timeout_opt(connect_timeout, async fn() {
      client.ready.get()
    }) catch {
      _ => None
    }
    let ok = match ready_res {
      Some(true) => true
      _ => false
    }
    if ok && upgrade && can_upgrade {
      match client.upgrade(url, query) {
        Some(ws) => {
          upgraded_ws = Some(ws)
          group.spawn_bg(async fn() { client.write_loop_ws(ws) })
          group.spawn_bg(async fn() { client.read_loop_upgraded(ws) })
        }
        None => ()
      }
    }
    if ok {
      setup(client)
      client.stop_buffering()
      body(client)
    }
    let failure = if ok {
      None
    } else if ready_res is None {
      Some("connect timeout")
    } else {
      Some(client.connect_error.unwrap_or("connection closed during handshake"))
    }
    client.disconnect()
    ignore(
      @async.with_timeout_opt(500, async fn() {
        ignore(client.writer_done.get())
      }) catch {
        _ => None
      },
    )
    group.return_immediately(())
    match failure {
      Some(message) => raise ConnectError(message)
      None => ()
    }
  })
  match upgraded_ws {
    Some(ws) => ws.close()
    None => ()
  }
}

///|
/// Upgrades a polling connection to WebSocket: opens a WebSocket for the
/// same session, probes it, pauses polling and completes the upgrade.
/// Returns the WebSocket on success. On failure the connection stays on
/// polling and the upgrade is not retried.
async fn Client::upgrade(
  self : Client,
  url : String,
  query : Map[String, String],
) -> @websocket.Conn? {
  let ws = @websocket.Conn::connect(
    endpoint(url, "websocket", Some(self.engine_sid), query),
  ) catch {
    _ => return None
  }
  self.upgrading = true
  ws.send_text("2probe") catch {
    _ => {
      self.upgrading = false
      ws.close()
      return None
    }
  }
  let ok = @async.with_timeout_opt(5000, async fn() {
    match read_ws_packet(ws) {
      Some({ kind: Pong, data: Text("probe"), }) => true
      _ => false
    }
  }) catch {
    _ => None
  }
  self.upgrading = false
  if ok != Some(true) || self.closed {
    ws.close()
    return None
  }
  // Pause polling and wait for any in-flight polling GET to finish before
  // completing the upgrade, so packets flushed with the server's noop are
  // delivered and the old polling transport closes cleanly.
  self.polling_paused = true
  ignore(
    @async.with_timeout_opt(2000, async fn() {
      ignore(self.reader_stopped.get())
    }) catch {
      _ => None
    },
  )
  if self.closed {
    ws.close()
    return None
  }
  ws.send_text("5") catch {
    _ => {
      ws.close()
      self.finish("transport error")
      return None
    }
  }
  self.transport = Websocket
  // Stop the polling writer before the WebSocket writer starts, so that
  // packets and their binary attachments keep their order.
  self.push(Handover)
  ignore(self.writer_stopped.get())
  Some(ws)
}

///|
/// Reads Engine.IO packets from an upgraded WebSocket.
async fn Client::read_loop_upgraded(
  self : Client,
  ws : @websocket.Conn,
) -> Unit {
  for ;; {
    match read_ws_packet(ws) {
      None => break
      Some(packet) => if !self.on_engine_packet(packet) { break }
    }
  }
  self.finish("transport close")
}

///|
/// Reconnection settings for `with_reconnect`.
pub(all) struct ReconnectOptions {
  max_attempts : Int32
  initial_delay_ms : Int32
  max_delay_ms : Int32
}

///|
pub fn ReconnectOptions::new(
  max_attempts~ : Int32 = 5,
  initial_delay_ms~ : Int32 = 200,
  max_delay_ms~ : Int32 = 5000,
) -> ReconnectOptions {
  { max_attempts, initial_delay_ms, max_delay_ms, }
}

///|
fn should_reconnect(reason : String?) -> Bool {
  match reason {
    Some("transport close") | Some("transport error") | Some("ping timeout") =>
      true
    _ => false
  }
}

///|
/// Connects to a Socket.IO server and automatically reconnects with
/// exponential backoff when the underlying transport drops unexpectedly
/// (`transport close`, `transport error`, `ping timeout`, or an unreachable
/// server). Intentional disconnections (`io client disconnect` and
/// `io server disconnect`) stop without reconnecting.
pub async fn with_reconnect(
  url : String,
  body : async (Client) -> Unit,
  nsp~ : String = "/",
  auth~ : @packet.Value? = None,
  query~ : Map[String, String] = Map([]),
  connect_timeout~ : Int32 = 20000,
  transport~ : Transport = Polling,
  upgrade~ : Bool = true,
  options~ : ReconnectOptions = ReconnectOptions::new(),
  setup~ : (Client) -> Unit = fn(_client) { () },
  on_reconnect~ : (Int32) -> Unit = fn(_attempt) { () },
) -> Unit {
  let mut attempts = 0
  let mut delay = if options.initial_delay_ms > 0 {
    options.initial_delay_ms
  } else {
    50
  }
  let max_delay = if options.max_delay_ms >= delay {
    options.max_delay_ms
  } else {
    delay
  }
  for ;; {
    let mut last_reason : String? = None
    let wrapped_setup = fn(client : Client) {
      client.on_disconnect(fn(r) { last_reason = Some(r) })
      setup(client)
    }
    let mut connect_err : String? = None
    match transport {
      Websocket =>
        with_websocket(
          url,
          body,
          nsp~,
          auth~,
          query~,
          connect_timeout~,
          setup=wrapped_setup,
        ) catch {
          ConnectError(msg) => connect_err = Some(msg)
          e => raise e
        }
      Polling =>
        with_polling(
          url,
          body,
          nsp~,
          auth~,
          query~,
          connect_timeout~,
          setup=wrapped_setup,
          upgrade~,
        ) catch {
          ConnectError(msg) => connect_err = Some(msg)
          e => raise e
        }
    }
    match connect_err {
      Some(msg) => {
        if attempts >= options.max_attempts {
          raise ConnectError(msg)
        }
        attempts = attempts + 1
        on_reconnect(attempts)
        @async.sleep(delay)
        delay = if delay * 2 > max_delay { max_delay } else { delay * 2 }
      }
      None =>
        if should_reconnect(last_reason) && attempts < options.max_attempts {
          attempts = attempts + 1
          on_reconnect(attempts)
          @async.sleep(delay)
          delay = if delay * 2 > max_delay { max_delay } else { delay * 2 }
        } else {
          break
        }
    }
  }
}
