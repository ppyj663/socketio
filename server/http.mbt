///|
fn parse_content_length(s : String) -> Int32? {
  let trimmed = s.trim()
  if trimmed.length() == 0 {
    return None
  }
  let mut n = 0L
  for c in trimmed {
    if c < '0' || c > '9' {
      return None
    }
    if n < 2147483647L {
      n = n * 10L + (c.to_int() - '0'.to_int()).to_int64()
    }
  }
  if n > 2147483647L {
    Some(2147483647)
  } else {
    Some(n.to_int())
  }
}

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
fn http_method_name(m : @http.RequestMethod) -> String {
  match m {
    Get => "GET"
    Post => "POST"
    Put => "PUT"
    Delete => "DELETE"
    Head => "HEAD"
    Options => "OPTIONS"
    Patch => "PATCH"
    _ => "OTHER"
  }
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
    match self.on_http_handler {
      Some(handler) =>
        match handler(http_method_name(request.meth), path) {
          Some((status, content_type, body)) => {
            self.respond(conn, status, body, content_type~)
            return
          }
          None => ()
        }
      None => ()
    }
    self.respond(conn, 404, "not found")
    return
  }
  if request.meth is Options && self.options.cors_origin is Some(_) {
    self.respond(conn, 204, "")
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
    self.respond(conn, 400, "unsupported protocol version")
    return
  }
  match transport {
    Some("polling") => self.handle_polling(request, conn, query)
    Some("websocket") => self.respond(conn, 400, "bad request")
    _ => self.respond(conn, 400, "unknown transport")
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
        let session = self.new_session(Polling, query)
        self.attach_layer(session)
        let body = "0" + self.handshake_json(session.sid, Polling)
        self.respond(conn, 200, body)
      } else {
        self.respond(conn, 400, "bad handshake method")
      }
    Some(sid) => {
      let session = match self.sessions.get(sid) {
        Some(s) => s
        None => {
          self.respond(conn, 400, "session id unknown")
          return
        }
      }
      if !session.tick(self, @async.now()) {
        self.sweep()
        self.respond(conn, 400, "session id unknown")
        return
      }
      if request.meth is Get {
        match session.poll(self) {
          PollPackets(packets) =>
            self.respond(conn, 200, @engineio.encode_polling_payload(packets))
          PollStatus(code) => self.respond(conn, code, "bad request")
        }
      } else if request.meth is Post {
        let ct = request.headers.get("content-type")
        match ct {
          Some(v) if v.to_lower().has_prefix("application/octet-stream") => {
            session.close_with("transport error")
            self.respond(conn, 400, "bad request")
            return
          }
          _ => ()
        }
        if session.post_active {
          session.close_with("transport error")
          self.respond(conn, 400, "bad request")
          return
        }
        match request.headers.get("content-length") {
          Some(cl) =>
            match parse_content_length(cl) {
              Some(len) if len > self.options.max_payload => {
                session.close_with("transport error")
                self.respond(conn, 413, "payload too large")
                self.sweep()
                return
              }
              _ => ()
            }
          None => ()
        }
        session.post_active = true
        let raw = Some(conn.read_all()) catch { _ => None }
        session.post_active = false
        let data = match raw {
          Some(d) => d
          None => {
            session.close_with("transport error")
            self.respond(conn, 400, "bad request")
            self.sweep()
            return
          }
        }
        if data.binary().length() > self.options.max_payload {
          session.close_with("transport error")
          self.respond(conn, 413, "payload too large")
          self.sweep()
          return
        }
        let body = match (Some(data.text()) catch { _ => None }) {
          Some(text) => text
          None => {
            session.close_with("transport error")
            self.respond(conn, 400, "bad request")
            self.sweep()
            return
          }
        }
        match session.post(self, body) {
          PostOk => self.respond(conn, 200, "ok", content_type="text/html")
          PostStatus(code) => self.respond(conn, code, "bad request")
        }
      } else {
        self.respond(conn, 400, "bad request")
      }
      self.sweep()
    }
  }
}
