///|
/// A live WebSocket connection attached to a session.
priv struct WsLink {
  conn : @websocket.Conn
  out : @async.Queue[WsOut]
}

///|
async fn WsLink::write_loop(self : WsLink) -> Unit {
  for ;; {
    match self.out.get() {
      WsFrame(frame) =>
        match frame {
          TextFrame(text) => self.conn.send_text(text) catch { _ => break }
          BinaryFrame(bytes) =>
            self.conn.send_binary(bytes) catch {
              _ => break
            }
        }
      WsClose => {
        self.conn.send_close() catch {
          _ => ()
        }
        self.conn.close()
        break
      }
    }
  }
}

///|
priv enum FrameRead {
  Frame(@engineio.Frame)
  TooLarge
  Closed
}

///|
async fn read_frame(conn : @websocket.Conn, max_payload : Int32) -> FrameRead {
  let msg = conn.recv() catch { _ => return Closed }
  let data = msg.read_all() catch { _ => return Closed }
  let raw = data.binary()
  if raw.length() > max_payload {
    return TooLarge
  }
  match msg.kind {
    Binary => Frame(@engineio.BinaryFrame(raw))
    Text =>
      match (Some(data.text()) catch { _ => None }) {
        Some(text) => Frame(@engineio.TextFrame(text))
        None => Closed
      }
  }
}

///|
async fn Server::handle_websocket(
  self : Server,
  request : @http.Request,
  conn : @http.ServerConnection,
  query : Map[String, String],
  eio_ok : Bool,
  transport : String?,
) -> Unit {
  let ws = @websocket.Conn::from_http_server(request, conn) catch {
    _ => return
  }
  if !eio_ok || transport != Some("websocket") {
    ws.close()
    return
  }
  match query.get("sid") {
    None => self.websocket_handshake(ws, query)
    Some(sid) => self.websocket_upgrade(ws, sid)
  }
}

///|
/// Serves an established WebSocket transport until it closes.
async fn Server::serve_websocket(
  self : Server,
  session : Session,
  ws : @websocket.Conn,
  out : @async.Queue[WsOut],
) -> Unit {
  let link = WsLink::{ conn: ws, out, }
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() { link.write_loop() })
    for ;; {
      if session.closed {
        break
      }
      match read_frame(ws, self.options.max_payload) {
        Closed => break
        TooLarge => {
          session.close_with("transport error")
          break
        }
        Frame(frame) => {
          let decoded = Some(@engineio.decode_websocket_frame(frame)) catch {
            _ => None
          }
          match decoded {
            None => {
              session.close_with("transport error")
              break
            }
            Some(packet) => if !session.handle_packet(packet, self) { break }
          }
        }
      }
    }
    push_ws(out, WsClose)
  })
  ws.close()
}

///|
async fn Server::websocket_handshake(
  self : Server,
  ws : @websocket.Conn,
  query : Map[String, String],
) -> Unit {
  let session = self.new_session(Websocket, query)
  self.attach_layer(session)
  let out : @async.Queue[WsOut] = @async.Queue(kind=Unbounded)
  session.ws_out = Some(out)
  push_ws(
    out,
    WsFrame(
      @engineio.TextFrame("0" + self.handshake_json(session.sid, Websocket)),
    ),
  )
  self.serve_websocket(session, ws, out)
  if !session.closed {
    session.close()
  }
  self.sweep()
}

///|
async fn Server::websocket_upgrade(
  self : Server,
  ws : @websocket.Conn,
  sid : String,
) -> Unit {
  let session = match self.sessions.get(sid) {
    Some(s) => s
    None => {
      ws.close()
      return
    }
  }
  // A repeated WebSocket connection, or an upgrade of a session that is not
  // using polling, is refused without touching the existing session.
  if session.closed ||
    session.upgraded ||
    session.upgrade_ws is Some(_) ||
    session.transport is Websocket {
    ws.close()
    return
  }
  let out : @async.Queue[WsOut] = @async.Queue(kind=Unbounded)
  session.upgrade_ws = Some(out)
  session.probe_ok = false
  let upgrade_deadline = @async.now() + self.options.upgrade_timeout.to_int64()
  let link = WsLink::{ conn: ws, out, }
  let mut completed = false
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() { link.write_loop() })
    for ;; {
      if session.closed {
        break
      }
      let frame_read = if !completed {
        let remaining = upgrade_deadline - @async.now()
        if remaining <= 0L {
          break
        }
        match
          (@async.with_timeout_opt(remaining.to_int(), async fn() {
            read_frame(ws, self.options.max_payload)
          }) catch {
            _ => None
          }) {
          Some(r) => r
          None => break
        }
      } else {
        read_frame(ws, self.options.max_payload)
      }
      match frame_read {
        Closed => break
        TooLarge => {
          if completed {
            session.close_with("transport error")
          }
          break
        }
        Frame(frame) => {
          let decoded = Some(@engineio.decode_websocket_frame(frame)) catch {
            _ => None
          }
          match decoded {
            None => break
            Some(packet) =>
              if !completed {
                if packet.kind is Ping &&
                  packet.data is Text("probe") &&
                  !session.probe_ok {
                  session.probe_ok = true
                  push_ws(out, WsFrame(@engineio.TextFrame("3probe")))
                  // End a pending polling GET cleanly with a noop packet.
                  // Answer the polling GET (pending or future) with a noop
                  // packet so that the HTTP long-polling transport ends cleanly.
                  session.outbox.push(@engineio.Packet::new(Noop))
                  session.wake_poll()
                } else if packet.kind is Upgrade && session.probe_ok {
                  completed = true
                  session.upgraded = true
                  session.transport = Websocket
                  session.ws_out = Some(out)
                  session.upgrade_ws = None
                  // Move packets queued for polling to the WebSocket.
                  let queued = session.take_outbox()
                  for p in queued {
                    if p.kind is Noop {
                      continue
                    }
                    push_ws(out, WsFrame(@engineio.encode_websocket_packet(p)))
                  }
                } else {
                  break
                }
              } else if !session.handle_packet(packet, self) {
                break
              }
          }
        }
      }
    }
    push_ws(out, WsClose)
  })
  ws.close()
  if !completed {
    session.upgrade_ws = None
  } else if !session.closed {
    session.close()
  }
  self.sweep()
}
