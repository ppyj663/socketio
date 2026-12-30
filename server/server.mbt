///|
/// Configuration of an Engine.IO / Socket.IO server.
pub(all) struct Options {
  ping_interval : Int32
  ping_timeout : Int32
  max_payload : Int32
  connect_timeout : Int32
  upgrade_timeout : Int32
  cors_origin : String?
}

///|
pub fn Options::new(
  ping_interval~ : Int32 = 25000,
  ping_timeout~ : Int32 = 20000,
  max_payload~ : Int32 = 1000000,
  connect_timeout~ : Int32 = 45000,
  upgrade_timeout~ : Int32 = 10000,
  cors_origin~ : String? = None,
) -> Options {
  {
    ping_interval,
    ping_timeout,
    max_payload,
    connect_timeout,
    upgrade_timeout,
    cors_origin,
  }
}

///|
/// Which protocol is served on top of Engine.IO.
#derive(Eq, Debug)
pub(all) enum Mode {
  EngineIO
  SocketIO
}

///|
pub struct Server {
  options : Options
  mode : Mode
  path : String
  sessions : Map[String, Session]
  namespaces : Array[String]
  namespace_prefixes : Array[String]
  sockets : Array[Socket]
  sio_clients : Array[Client]
  deferred_connect : Array[(Int64, Socket)]
  mut on_connect : ((Socket) -> Unit)?
  nsp_handlers : Map[String, Array[(Socket) -> Unit]]
  mut on_auth : ((String, @packet.Value?) -> String?)?
  mut on_engine_message : ((Session, @engineio.Payload) -> Unit)?
  mut on_http_handler : ((String, String) -> (Int32, String, String)?)?
}

///|
pub fn Server::new(
  mode : Mode,
  options~ : Options = Options::new(),
  path~ : String? = None,
) -> Server {
  let p = match path {
    Some(p) => p
    None =>
      match mode {
        EngineIO => "/engine.io/"
        SocketIO => "/socket.io/"
      }
  }
  {
    options,
    mode,
    path: p,
    sessions: Map([]),
    namespaces: ["/"],
    namespace_prefixes: [],
    sockets: [],
    sio_clients: [],
    deferred_connect: [],
    on_connect: None,
    nsp_handlers: Map([]),
    on_auth: None,
    on_engine_message: None,
    on_http_handler: None,
  }
}

///|
fn Server::handshake_json(
  self : Server,
  sid : String,
  transport : TransportKind,
) -> String {
  let upgrades = match transport {
    Polling => "[\"websocket\"]"
    Websocket => "[]"
  }
  "{\"sid\":\"\{sid}\",\"upgrades\":\{upgrades},\"pingInterval\":\{self.options.ping_interval},\"pingTimeout\":\{self.options.ping_timeout},\"maxPayload\":\{self.options.max_payload}}"
}

///|
fn Server::new_session(
  self : Server,
  transport : TransportKind,
  query : Map[String, String],
) -> Session {
  let mut sid = generate_sid()
  while self.sessions.contains(sid) {
    sid = generate_sid()
  }
  let session = Session::new(sid, transport, query)
  self.sessions[sid] = session
  session.start_heartbeat(self)
  session
}

///|
/// Removes closed sessions.
fn Server::sweep(self : Server) -> Unit {
  let dead : Array[String] = []
  for sid, s in self.sessions {
    if s.closed {
      dead.push(sid)
    }
  }
  for sid in dead {
    self.sessions.remove(sid)
  }
}

///|
async fn Server::respond(
  self : Server,
  conn : @http.ServerConnection,
  status : Int32,
  body : String,
  content_type~ : String = "text/plain; charset=UTF-8",
) -> Unit {
  let reason = match status {
    200 => "OK"
    204 => "No Content"
    400 => "Bad Request"
    404 => "Not Found"
    413 => "Payload Too Large"
    _ => "Error"
  }
  let headers : @http.Headers = Map([("Content-Type", content_type)])
  match self.options.cors_origin {
    Some(origin) => {
      headers["Access-Control-Allow-Origin"] = origin
      headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
      headers["Access-Control-Allow-Headers"] = "Content-Type"
      if origin != "*" {
        headers["Access-Control-Allow-Credentials"] = "true"
      }
    }
    None => ()
  }
  conn.send_response(status, reason, extra_headers=headers)
  if body.length() > 0 {
    conn.write_string(body)
  }
  conn.end_response()
}

///|
/// Registers a namespace that clients may connect to.
pub fn Server::add_namespace(self : Server, name : String) -> Unit {
  if !self.namespaces.contains(name) {
    self.namespaces.push(name)
  }
}

///|
/// Registers a namespace prefix (for example `"/room-"`) so any namespace
/// starting with `prefix` is dynamically accepted.
pub fn Server::add_namespace_prefix(self : Server, prefix : String) -> Unit {
  if prefix.length() > 0 && !self.namespace_prefixes.contains(prefix) {
    self.namespace_prefixes.push(prefix)
  }
}

///|
fn Server::allows_namespace(self : Server, name : String) -> Bool {
  if self.namespaces.contains(name) {
    return true
  }
  for prefix in self.namespace_prefixes {
    if name.has_prefix(prefix) {
      return true
    }
  }
  false
}

///|
/// Sets the callback invoked when a client connects to any namespace.
pub fn Server::on_connection(
  self : Server,
  callback : (Socket) -> Unit,
) -> Unit {
  self.on_connect = Some(callback)
}

///|
/// Registers a connection callback scoped to a specific namespace `nsp`
/// (automatically registering `nsp` if not already registered).
pub fn Server::on_namespace(
  self : Server,
  nsp : String,
  callback : (Socket) -> Unit,
) -> Unit {
  self.add_namespace(nsp)
  match self.nsp_handlers.get(nsp) {
    Some(list) => list.push(callback)
    None => self.nsp_handlers[nsp] = [callback]
  }
}

///|
/// Registers an authentication validator invoked on every namespace `CONNECT`.
///
/// The validator receives `(nsp, auth_payload)`. Return `None` to allow the
/// connection or `Some(message)` to reject it with a `CONNECT_ERROR` packet.
pub fn Server::on_auth(
  self : Server,
  validator : (String, @packet.Value?) -> String?,
) -> Unit {
  self.on_auth = Some(validator)
}

///|
/// Emits an event to every connected socket in `nsp` (default `"/"`).
pub fn Server::emit(
  self : Server,
  event : String,
  args~ : Array[@packet.Value] = [],
  nsp~ : String = "/",
) -> Unit {
  let peers = self.sockets.copy()
  for peer in peers {
    if peer.is_connected() && peer.nsp == nsp {
      peer.emit(event, args~)
    }
  }
}

///|
/// Emits an event to every connected socket in `room` within `nsp`.
pub fn Server::emit_to(
  self : Server,
  room : String,
  event : String,
  args~ : Array[@packet.Value] = [],
  nsp~ : String = "/",
) -> Unit {
  let peers = self.sockets.copy()
  for peer in peers {
    if peer.is_connected() && peer.nsp == nsp && peer.in_room(room) {
      peer.emit(event, args~)
    }
  }
}

///|
/// Emits an event at most once to every connected socket in `nsp` belonging to
/// any room in `rooms`.
pub fn Server::emit_to_rooms(
  self : Server,
  rooms : Array[String],
  event : String,
  args~ : Array[@packet.Value] = [],
  nsp~ : String = "/",
) -> Unit {
  let peers = self.sockets.copy()
  for peer in peers {
    if peer.is_connected() &&
      peer.nsp == nsp &&
      rooms.iter().any(fn(r) { peer.in_room(r) }) {
      peer.emit(event, args~)
    }
  }
}

///|
/// Emits an event to every connected socket in `nsp` that is NOT in `room`.
pub fn Server::emit_except(
  self : Server,
  room : String,
  event : String,
  args~ : Array[@packet.Value] = [],
  nsp~ : String = "/",
) -> Unit {
  let peers = self.sockets.copy()
  for peer in peers {
    if peer.is_connected() && peer.nsp == nsp && !peer.in_room(room) {
      peer.emit(event, args~)
    }
  }
}

///|
/// Returns all currently connected sockets in `nsp` (default `"/"`).
pub fn Server::fetch_sockets(
  self : Server,
  nsp~ : String = "/",
) -> Array[Socket] {
  self.sockets.filter(fn(s) { s.is_connected() && s.nsp == nsp })
}

///|
/// Returns all currently connected sockets in `room` within `nsp`.
pub fn Server::sockets_in(
  self : Server,
  room : String,
  nsp~ : String = "/",
) -> Array[Socket] {
  self.sockets.filter(fn(s) {
    s.is_connected() && s.nsp == nsp && s.in_room(room)
  })
}

///|
/// Disconnects all currently connected sockets in `nsp` (default `"/"`).
pub fn Server::disconnect_sockets(self : Server, nsp~ : String = "/") -> Unit {
  let targets = self.fetch_sockets(nsp~)
  for s in targets {
    s.disconnect()
  }
}

///|
/// Returns all distinct room names currently occupied in `nsp` (default `"/"`).
pub fn Server::room_names(self : Server, nsp~ : String = "/") -> Array[String] {
  let rooms : Array[String] = []
  for s in self.sockets {
    if s.is_connected() && s.nsp == nsp {
      for r in s.rooms {
        if !rooms.contains(r) {
          rooms.push(r)
        }
      }
    }
  }
  rooms
}

///|
/// Periodic heartbeat and timeout checks.
async fn Server::timer_loop(self : Server) -> Unit {
  for ;; {
    @async.sleep(2)
    let now = @async.now()
    let sessions : Array[Session] = []
    for _, s in self.sessions {
      sessions.push(s)
    }
    for s in sessions {
      s.tick(self, now) |> ignore
    }
    if self.mode is SocketIO {
      self.check_connect_timeouts()
    }
    self.sweep()
  }
}

///|
/// Serves Engine.IO / Socket.IO on `addr` (for example `127.0.0.1:3000`).
pub async fn Server::listen(self : Server, addr : String) -> Unit {
  let http_server = @http.Server(@socket.Addr::parse(addr), reuse_addr=true)
  defer http_server.close()
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() { self.timer_loop() })
    group.spawn_bg(async fn() { self.run_deferred_connects() })
    for ;; {
      let (conn, _) = http_server.accept()
      group.spawn_bg(async fn() {
        defer conn.close()
        for ;; {
          let request = conn.read_request() catch { _ => break }
          self.handle_request(request, conn) catch {
            _ => break
          }
          if request.headers.get("upgrade") is Some(_) {
            break
          }
        }
      })
    }
  })
}

///|
/// Sets the callback invoked for every Engine.IO `message` packet.
pub fn Server::on_message(
  self : Server,
  callback : (Session, @engineio.Payload) -> Unit,
) -> Unit {
  self.on_engine_message = Some(callback)
}

///|
/// Registers a fallback HTTP route handler for requests outside the
/// Engine.IO / Socket.IO endpoint path.
///
/// The handler receives `(method_name, path)` and returns
/// `Some((status, content_type, body))` to respond, or `None` to fall back to
/// `404 Not Found`.
pub fn Server::on_http(
  self : Server,
  handler : (String, String) -> (Int32, String, String)?,
) -> Unit {
  self.on_http_handler = Some(handler)
}

///|
fn Server::attach_layer(self : Server, session : Session) -> Unit {
  if self.mode is SocketIO {
    self.attach_socketio(session)
  } else {
    session.handler = Some({
      on_message: fn(payload) {
        match self.on_engine_message {
          Some(cb) => cb(session, payload)
          None => ()
        }
      },
      on_close: fn() {  },
    })
  }
}
