///|
fn path_matches(path : String, base : String) -> Bool {
  if path == base {
    return true
  }
  let trimmed = if base.has_suffix("/") {
    base[:base.length() - 1].to_owned()
  } else {
    base
  }
  path == trimmed
}

///|
/// Handles one HTTP request (polling transport or WebSocket handshake).
async fn Server::handle_request(
  self : Server,
  request : @http.Request,
  conn : @http.ServerConnection,
) -> Unit {
  let (path, query) = split_target(request.path)
  if !path_matches(path, self.path) {
    respond(conn, 404, "not found")
    return
  }
  let is_upgrade = match request.headers.get("upgrade") {
    Some(v) => v.to_lower() == "websocket"
    None => false
  }
  let eio_ok = query.get("EIO") is Some("4")
  let transport = query.get("transport")
  if is_upgrade {
    self.handle_websocket(request, conn, query, eio_ok, transport)
    return
  }
  if !eio_ok {
    respond(conn, 400, "unsupported protocol version")
    return
  }
  match transport {
    Some("polling") => self.handle_polling(request, conn, query)
    Some("websocket") => respond(conn, 400, "bad request")
    _ => respond(conn, 400, "unknown transport")
  }
}

///|
async fn Server::handle_polling(
  self : Server,
  request : @http.Request,
  conn : @http.ServerConnection,
  query : Map[String, String],
) -> Unit {
  match query.get("sid") {
    None =>
      // handshake: GET only
      if request.meth is Get {
        let session = self.new_session(Polling)
        self.attach_layer(session)
        let body = "0" + self.handshake_json(session.sid, Polling)
        respond(conn, 200, body)
      } else {
        respond(conn, 400, "bad handshake method")
      }
    Some(sid) => {
      let session = match self.sessions.get(sid) {
        Some(s) => s
        None => {
          respond(conn, 400, "session id unknown")
          return
        }
      }
      if request.meth is Get {
        match session.poll(self) {
          PollPackets(packets) =>
            respond(conn, 200, @engineio.encode_polling_payload(packets))
          PollStatus(code) => respond(conn, code, "bad request")
          PollIgnore => ()
        }
      } else if request.meth is Post {
        let ct = request.headers.get("content-type")
        if ct is Some("application/octet-stream") {
          session.close_with("transport error")
          respond(conn, 400, "bad request")
          return
        }
        if session.post_active {
          session.close_with("transport error")
          respond(conn, 400, "bad request")
          return
        }
        session.post_active = true
        let body = conn.read_all().text() catch { _ => "" }
        session.post_active = false
        match session.post(self, body) {
          PostOk => respond(conn, 200, "ok", content_type="text/html")
          PostStatus(code) => respond(conn, code, "bad request")
          PostIgnore => ()
        }
      } else {
        respond(conn, 400, "bad request")
      }
      self.sweep()
    }
  }
}
