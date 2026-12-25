///|
/// The transport currently used by an Engine.IO session.
#derive(Eq, Debug)
enum TransportKind {
  Polling
  Websocket
}

///|
/// Items delivered to the writer task of a WebSocket connection.
enum WsOut {
  WsFrame(@engineio.Frame)
  WsClose
}

///|
/// What an HTTP long-polling GET should answer.
#derive(Debug)
enum PollReply {
  PollPackets(Array[@engineio.Packet])
  PollStatus(Int32)
}

///|
#derive(Debug)
enum PostReply {
  PostOk
  PostStatus(Int32)
}

///|
/// Callbacks from an Engine.IO session to the layer above it.
struct SessionHandler {
  on_message : (@engineio.Payload) -> Unit
  on_close : () -> Unit
}

///|
/// An Engine.IO session.
pub struct Session {
  sid : String
  mut transport : TransportKind
  query : Map[String, String]
  outbox : Array[@engineio.Packet]
  mut closed : Bool
  mut poll_waiting : Bool
  poll_signal : @async.Queue[Bool]
  mut post_active : Bool
  mut ws_out : @async.Queue[WsOut]?
  // upgrade state
  mut upgraded : Bool
  mut upgrade_ws : @async.Queue[WsOut]?
  mut probe_ok : Bool
  // heartbeat
  mut next_ping_at : Int64
  mut pong_deadline : Int64
  mut awaiting_pong : Bool
  mut handler : SessionHandler?
  // Why the session was closed; reported to the layer above.
  mut close_reason : String
}

///|
fn Session::new(
  sid : String,
  transport : TransportKind,
  query : Map[String, String],
) -> Session {
  let q : Map[String, String] = Map([])
  for k, v in query {
    q[k] = v
  }
  {
    sid,
    transport,
    query: q,
    outbox: [],
    closed: false,
    poll_waiting: false,
    poll_signal: @async.Queue(kind=Unbounded),
    post_active: false,
    ws_out: None,
    upgraded: false,
    upgrade_ws: None,
    probe_ok: false,
    next_ping_at: 0L,
    pong_deadline: 0L,
    awaiting_pong: false,
    handler: None,
    close_reason: "transport close",
  }
}

///|
fn push_ws(q : @async.Queue[WsOut], item : WsOut) -> Unit {
  ignore(q.try_put(item) catch { _ => false })
}

///|
/// Wakes a pending polling GET request, if any.
fn Session::wake_poll(self : Session) -> Unit {
  if self.poll_waiting {
    ignore(self.poll_signal.try_put(true) catch { _ => false })
  }
}

///|
/// Queues a packet for delivery to the client.
fn Session::send(self : Session, packet : @engineio.Packet) -> Unit {
  if self.closed {
    return
  }
  match (self.transport, self.ws_out) {
    (Websocket, Some(q)) =>
      push_ws(q, WsFrame(@engineio.encode_websocket_packet(packet)))
    _ => {
      self.outbox.push(packet)
      self.wake_poll()
    }
  }
}

///|
/// Sends a message payload to the client.
pub fn Session::send_message(
  self : Session,
  payload : @engineio.Payload,
) -> Unit {
  self.send({ kind: Message, data: payload, })
}

///|
/// Closes the session, recording why it was closed.
fn Session::close_with(self : Session, reason : String) -> Unit {
  if self.closed {
    return
  }
  self.close_reason = reason
  self.close()
}

///|
/// Closes the session from the server side.
pub fn Session::close(self : Session) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  match (self.transport, self.ws_out) {
    (Websocket, Some(q)) => push_ws(q, WsClose)
    _ => {
      // A pending GET is answered with a close packet.
      self.outbox.push(@engineio.Packet::new(Close))
      self.wake_poll()
    }
  }
  match self.upgrade_ws {
    Some(q) => push_ws(q, WsClose)
    None => ()
  }
  match self.handler {
    Some(h) => (h.on_close)()
    None => ()
  }
}

///|
pub fn Session::is_closed(self : Session) -> Bool {
  self.closed
}

///|
pub fn Session::id(self : Session) -> String {
  self.sid
}

///|
/// Returns a copy of the query parameters sent on the Engine.IO handshake.
pub fn Session::query(self : Session) -> Map[String, String] {
  let out : Map[String, String] = Map([])
  for k, v in self.query {
    out[k] = v
  }
  out
}

///|
/// Handles one decoded packet received from the client on the active
/// transport. Returns false if the packet was invalid and the session closed.
fn Session::handle_packet(
  self : Session,
  packet : @engineio.Packet,
  server : Server,
) -> Bool {
  if self.closed {
    return false
  }
  match packet.kind {
    Close => {
      self.close_from_client()
      false
    }
    Ping => {
      // In revision 4 the server sends pings; a ping from the client is invalid.
      self.close_with("transport error")
      false
    }
    Pong => {
      self.awaiting_pong = false
      self.next_ping_at = @async.now() + server.options.ping_interval.to_int64()
      true
    }
    Message => {
      match self.handler {
        Some(h) => (h.on_message)(packet.data)
        None => ()
      }
      true
    }
    Open | Upgrade | Noop => true
  }
}

///|
fn Session::close_from_client(self : Session) -> Unit {
  if self.closed {
    return
  }
  if self.transport is Polling && self.poll_waiting {
    // The pending GET receives a noop so that it ends cleanly.
    self.closed = true
    self.close_reason = "transport close"
    self.outbox.push(@engineio.Packet::new(Noop))
    self.wake_poll()
    match self.handler {
      Some(h) => (h.on_close)()
      None => ()
    }
    return
  }
  self.close()
}

///|
fn Session::take_outbox(self : Session) -> Array[@engineio.Packet] {
  let packets = self.outbox.copy()
  self.outbox.clear()
  packets
}

///|
/// Handles an HTTP long-polling GET for this session.
async fn Session::poll(self : Session, server : Server) -> PollReply {
  if self.closed {
    return PollStatus(400)
  }
  // After an upgrade, polling requests for the same sid are ignored.
  if self.upgraded || self.transport is Websocket {
    return PollStatus(400)
  }
  if self.poll_waiting {
    // Overlapping GET: the pending one is answered with a close packet and
    // the session is closed; this request gets 400.
    self.poll_waiting = false
    self.outbox.clear()
    self.outbox.push(@engineio.Packet::new(Close))
    self.closed = true
    self.close_reason = "transport error"
    ignore(self.poll_signal.try_put(true) catch { _ => false })
    match self.handler {
      Some(h) => (h.on_close)()
      None => ()
    }
    return PollStatus(400)
  }
  ignore(server)
  while self.outbox.length() == 0 &&
        !self.closed &&
        !self.upgraded &&
        !(self.transport is Websocket) {
    // Drain stale wakeup tokens left by previous multi-packet writes.
    while (self.poll_signal.try_get() catch { _ => None }) is Some(_) {
      ()
    }
    if self.outbox.length() > 0 || self.closed {
      break
    }
    self.poll_waiting = true
    ignore(self.poll_signal.get())
    self.poll_waiting = false
  }
  if self.outbox.length() > 0 {
    return PollPackets(self.take_outbox())
  }
  PollStatus(400)
}

///|
/// Handles the payload of an HTTP long-polling POST.
fn Session::post(self : Session, server : Server, body : String) -> PostReply {
  if self.closed {
    return PostStatus(400)
  }
  if self.upgraded || self.transport is Websocket {
    return PostStatus(400)
  }
  if self.post_active {
    self.close_with("transport error")
    return PostStatus(400)
  }
  let decoded = Some(@engineio.decode_polling_payload(body)) catch { _ => None }
  let packets = match decoded {
    Some(p) => p
    None => {
      self.close_with("transport error")
      return PostStatus(400)
    }
  }
  for packet in packets {
    if !self.handle_packet(packet, server) {
      break
    }
  }
  PostOk
}

///|
/// Advances the heartbeat of the session to the given time (milliseconds).
/// Returns false when the session has been closed by a ping timeout.
fn Session::tick(self : Session, server : Server, now : Int64) -> Bool {
  if self.closed {
    return false
  }
  if !self.awaiting_pong && now >= self.next_ping_at {
    self.send(@engineio.Packet::new(Ping))
    self.awaiting_pong = true
    self.pong_deadline = self.next_ping_at +
      server.options.ping_timeout.to_int64()
  }
  if self.awaiting_pong && now >= self.pong_deadline {
    self.close_with("ping timeout")
    return false
  }
  true
}

///|
fn Session::start_heartbeat(self : Session, server : Server) -> Unit {
  self.next_ping_at = @async.now() + server.options.ping_interval.to_int64()
  self.awaiting_pong = false
}
