///|
/// A minimal raw Socket.IO client over WebSocket, used by the server tests.
priv struct TestClient {
  ws : @websocket.Conn
}

///|
/// Asks the operating system for a free loopback port.
async fn free_port() -> Int32 {
  let probe = @socket.TcpServer(@socket.Addr::parse("127.0.0.1:0"))
  let port = probe.addr.port()
  probe.close()
  port
}

///|
async fn TestClient::connect(port : Int32) -> TestClient {
  let ws = @websocket.Conn::connect(
    "ws://127.0.0.1:\{port}/socket.io/?EIO=4&transport=websocket",
  )
  let c = TestClient::{ ws, }
  let open = c.recv_text()
  assert_true(open.has_prefix("0{"))
  c.ws.send_text("40")
  let connected = c.recv_text()
  assert_true(connected.has_prefix("40{"))
  c
}

///|
/// Receives frames until a text frame arrives and returns it.
async fn TestClient::recv_text(self : TestClient) -> String {
  for ;; {
    let msg = self.ws.recv()
    let data = msg.read_all()
    if msg.kind is Text {
      return data.text()
    }
  }
  ""
}

///|
/// Starts `server` on a free port and runs `body` with a connected raw client.
async fn with_client(
  setup : (@server.Server) -> Unit,
  body : async (TestClient) -> Unit,
) -> Unit {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  setup(server)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    // Wait until the server accepts connections.
    let mut client : TestClient? = None
    for _ in 0..<50 {
      @async.sleep(100)
      client = Some(TestClient::connect(port)) catch { _ => None }
      if client is Some(_) {
        break
      }
    }
    let client = client.unwrap()
    body(client)
    client.ws.close()
    group.return_immediately(())
  })
}

///|
/// Renders acknowledgement arguments, showing binary values as hex.
fn describe(args : Array[@packet.Value]) -> String {
  let parts : Array[String] = []
  for a in args {
    match a {
      @packet.Value::Binary(b) => {
        let hex = StringBuilder()
        for byte in b {
          hex.write_string(byte.to_int().to_string(radix=16))
        }
        parts.push("bin:" + hex.to_string())
      }
      other => parts.push(other.stringify())
    }
  }
  "[" + parts.join(",") + "]"
}

///|
async test "acknowledgements sent by the client reach the server callback" {
  let results : Array[String] = []
  with_client(
    fn(server) {
      server.on_connection(fn(socket) {
        socket.emit_with_ack("question", args=[String("a")], fn(args) {
          results.push("ack1 " + describe(args))
        })
        socket.emit_with_ack("upload", fn(args) {
          results.push("ack2 " + describe(args))
        })
      })
    },
    async fn(c) {
      let first = c.recv_text()
      inspect(first, content="420[\"question\",\"a\"]")
      let second = c.recv_text()
      inspect(second, content="421[\"upload\"]")
      // reply in reverse order: ids must route each answer to its callback
      c.ws.send_text("431[\"second\",7]")
      c.ws.send_text("461-0[{\"_placeholder\":true,\"num\":0},\"ok\"]")
      c.ws.send_binary(b"\x01\x02\x03")
      // an acknowledgement for an unknown id is ignored
      c.ws.send_text("4399[\"stray\"]")
      // a repeated acknowledgement for the same id is ignored
      c.ws.send_text("431[\"again\"]")
      @async.sleep(300)
      inspect(
        results.join(" | "),
        content="ack2 [\"second\",7] | ack1 [bin:123,\"ok\"]",
      )
    },
  )
}

///|
async test "is_connected reflects namespace and transport disconnects" {
  let states : Array[String] = []
  let seen : Array[@server.Socket] = []
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.on_connection(fn(socket) { seen.push(socket) })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let mut first : TestClient? = None
    for _ in 0..<50 {
      @async.sleep(100)
      first = Some(TestClient::connect(port)) catch { _ => None }
      if first is Some(_) {
        break
      }
    }
    let c1 = first.unwrap()
    @async.sleep(50)
    states.push("joined=" + seen[0].is_connected().to_string())
    // the client leaves the namespace
    c1.ws.send_text("41")
    @async.sleep(200)
    states.push(
      "after namespace disconnect=" + seen[0].is_connected().to_string(),
    )
    c1.ws.close()
    // a second client whose transport drops
    let c2 = TestClient::connect(port)
    @async.sleep(50)
    states.push("second joined=" + seen[1].is_connected().to_string())
    c2.ws.close()
    @async.sleep(200)
    states.push("after transport close=" + seen[1].is_connected().to_string())
    inspect(
      states.join("; "),
      content="joined=true; after namespace disconnect=false; second joined=true; after transport close=false",
    )
    group.return_immediately(())
  })
}

///|
async fn connect_when_ready(port : Int32) -> TestClient {
  let mut client : TestClient? = None
  for _ in 0..<50 {
    @async.sleep(100)
    client = Some(TestClient::connect(port)) catch { _ => None }
    if client is Some(_) {
      break
    }
  }
  client.unwrap()
}

///|
async test "disconnect listeners receive the reason once" {
  let reasons : Array[String] = []
  let seen : Array[@server.Socket] = []
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.on_connection(fn(socket) {
    seen.push(socket)
    socket.on_disconnect(fn(reason) {
      reasons.push(
        (if socket.id() == seen[0].id() { "1:" } else { "n:" }) + reason,
      )
    })
    if seen.length() == 3 {
      // the server disconnects the third socket itself
      socket.disconnect()
    }
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let c1 = connect_when_ready(port)
    @async.sleep(50)
    c1.ws.send_text("41")
    @async.sleep(200)
    c1.ws.close()
    let c2 = connect_when_ready(port)
    @async.sleep(50)
    c2.ws.close()
    @async.sleep(200)
    let c3 = connect_when_ready(port)
    @async.sleep(200)
    // a listener registered after the disconnection is called immediately
    seen[2].on_disconnect(fn(reason) { reasons.push("late:" + reason) })
    c3.ws.close()
    let c4 = connect_when_ready(port)
    @async.sleep(50)
    // an invalid Socket.IO packet closes the connection
    c4.ws.send_text("47")
    @async.sleep(200)
    c4.ws.close()
    inspect(
      reasons.join("; "),
      content="1:client namespace disconnect; n:transport close; n:server namespace disconnect; late:server namespace disconnect; n:parse error",
    )
    group.return_immediately(())
  })
}

///|
fn extract_sid(handshake : String) -> String {
  match @packet.Value::parse(handshake[1:].to_owned()) {
    Some(Object(fields)) =>
      match fields.get("sid") {
        Some(String(sid)) => sid
        _ => ""
      }
    _ => ""
  }
}

///|
async fn wait_polling_ready(port : Int32) -> String {
  for _ in 0..<50 {
    @async.sleep(50)
    let res = Some(
      @http.get("http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling"),
    ) catch {
      _ => None
    }
    match res {
      Some((resp, body)) if resp.code == 200 => {
        let text = body.text()
        return extract_sid(text)
      }
      _ => ()
    }
  }
  ""
}

///|
async test "polling POST exceeding max_payload returns 413 and closes session" {
  let reasons : Array[String] = []
  let port = free_port()
  let options = @server.Options::new(max_payload=32)
  let server = @server.Server::new(SocketIO, options~)
  server.on_connection(fn(socket) {
    socket.on_disconnect(fn(reason) { reasons.push(reason) })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let sid = wait_polling_ready(port)
    assert_true(sid.length() > 0)
    let url = "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling&sid=\{sid}"
    // Connect within max_payload
    let (r_conn, _) = @http.post(url, "40")
    inspect(r_conn.code, content="200")
    let (r_poll, _) = @http.get(url)
    inspect(r_poll.code, content="200")
    @async.sleep(50)
    // Oversized POST (> 32 bytes) must be rejected with 413 and close session
    let oversized = "42[\"msg\",\"" + "a".repeat(40) + "\"]"
    let (r_big, _) = @http.post(url, oversized)
    inspect(r_big.code, content="413")
    // Subsequent GET must fail with 400 because the session is closed
    let (r_after, _) = @http.get(url)
    inspect(r_after.code, content="400")
    @async.sleep(50)
    inspect(reasons.join(","), content="transport error")
    group.return_immediately(())
  })
}

///|
async test "websocket message exceeding max_payload closes session" {
  let reasons : Array[String] = []
  let port = free_port()
  let options = @server.Options::new(max_payload=32)
  let server = @server.Server::new(SocketIO, options~)
  server.on_connection(fn(socket) {
    socket.on_disconnect(fn(reason) { reasons.push(reason) })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    // Oversized text frame
    let c1 = connect_when_ready(port)
    @async.sleep(50)
    c1.ws.send_text("42[\"msg\",\"" + "x".repeat(40) + "\"]")
    let closed1 = match
      (@async.with_timeout_opt(1000, async fn() {
        ignore(c1.ws.recv() catch { _ => return true })
        false
      }) catch {
        _ => Some(true)
      }) {
      Some(v) => v
      None => false
    }
    assert_true(closed1)
    c1.ws.close()
    // Oversized binary frame
    let c2 = connect_when_ready(port)
    @async.sleep(50)
    c2.ws.send_binary(Bytes::make(40, b'\x01'))
    let closed2 = match
      (@async.with_timeout_opt(1000, async fn() {
        ignore(c2.ws.recv() catch { _ => return true })
        false
      }) catch {
        _ => Some(true)
      }) {
      Some(v) => v
      None => false
    }
    assert_true(closed2)
    c2.ws.close()
    @async.sleep(100)
    inspect(reasons.join("; "), content="transport error; transport error")
    group.return_immediately(())
  })
}

///|
async test "long-polling session closes reliably on ping timeout" {
  let port = free_port()
  let options = @server.Options::new(ping_interval=150, ping_timeout=100)
  let server = @server.Server::new(SocketIO, options~)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let sid0 = wait_polling_ready(port)
    assert_true(sid0.length() > 0)
    // Run 5 consecutive timeout checks at exact ping_interval + ping_timeout
    for _ in 0..<5 {
      let (resp, body) = @http.get(
        "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling",
      )
      inspect(resp.code, content="200")
      let sid = extract_sid(body.text())
      assert_true(sid.length() > 0)
      @async.sleep(250)
      let (poll_resp, _) = @http.get(
        "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling&sid=\{sid}",
      )
      inspect(poll_resp.code, content="400")
    }
    group.return_immediately(())
  })
}

///|
async fn connect_raw_ws(port : Int32) -> TestClient {
  let mut res : TestClient? = None
  for _ in 0..<50 {
    @async.sleep(50)
    let ws = Some(
      @websocket.Conn::connect(
        "ws://127.0.0.1:\{port}/socket.io/?EIO=4&transport=websocket",
      ),
    ) catch {
      _ => None
    }
    match ws {
      Some(ws) => {
        let c = TestClient::{ ws, }
        let open = c.recv_text()
        assert_true(open.has_prefix("0{"))
        res = Some(c)
        break
      }
      None => ()
    }
  }
  res.unwrap()
}

///|
async fn expect_ws_closed(ws : @websocket.Conn) -> Unit {
  let closed = match
    (@async.with_timeout_opt(1000, async fn() {
      for ;; {
        let _ = ws.recv() catch { _ => return true }
      }
      false
    }) catch {
      _ => Some(true)
    }) {
    Some(v) => v
    None => false
  }
  assert_true(closed)
}

///|
async test "handshake violations close connection" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    // 1. Event before CONNECT
    let c1 = connect_raw_ws(port)
    c1.ws.send_text("42[\"early\"]")
    expect_ws_closed(c1.ws)
    c1.ws.close()
    // 2. Client sends CONNECT_ERROR before CONNECT
    let c2 = connect_raw_ws(port)
    c2.ws.send_text("44{\"message\":\"client error\"}")
    expect_ws_closed(c2.ws)
    c2.ws.close()
    // 3. Client sends CONNECT_ERROR after CONNECT
    let c3 = TestClient::connect(port)
    c3.ws.send_text("44{\"message\":\"client error\"}")
    expect_ws_closed(c3.ws)
    c3.ws.close()
    // 4. Duplicate CONNECT on same namespace
    let c4 = TestClient::connect(port)
    c4.ws.send_text("40")
    expect_ws_closed(c4.ws)
    c4.ws.close()
    group.return_immediately(())
  })
}

///|
async test "namespace rules: unknown nsp, multi-nsp isolation, unjoined event" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.add_namespace("/custom")
  server.on_connection(fn(socket) {
    socket.on("echo", fn(args, _ack) { socket.emit("echo-back", args~) })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    // 1. Unknown namespace returns CONNECT_ERROR without closing; main "/" still works
    let c1 = connect_raw_ws(port)
    c1.ws.send_text("40/random")
    inspect(
      c1.recv_text(),
      content="44/random,{\"message\":\"Invalid namespace\"}",
    )
    c1.ws.send_text("40")
    assert_true(c1.recv_text().has_prefix("40{"))
    @async.sleep(30)
    c1.ws.send_text("42[\"echo\",\"still-alive\"]")
    inspect(c1.recv_text(), content="42[\"echo-back\",\"still-alive\"]")
    // 2. Join /custom too, then disconnect /custom; "/" continues working
    c1.ws.send_text("40/custom")
    assert_true(c1.recv_text().has_prefix("40/custom,{"))
    @async.sleep(30)
    c1.ws.send_text("41/custom")
    c1.ws.send_text("42[\"echo\",\"after-custom-leave\"]")
    inspect(c1.recv_text(), content="42[\"echo-back\",\"after-custom-leave\"]")
    c1.ws.close()
    // 3. Sending event to unjoined namespace closes connection
    let c2 = TestClient::connect(port)
    c2.ws.send_text("42/custom,[\"echo\",\"unjoined\"]")
    expect_ws_closed(c2.ws)
    c2.ws.close()
    group.return_immediately(())
  })
}

///|
async test "binary attachment and placeholder violations close connection" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    // 1. Text frame received while awaiting binary attachment
    let c1 = connect_when_ready(port)
    c1.ws.send_text("451-[\"up\",{\"_placeholder\":true,\"num\":0}]")
    c1.ws.send_text("42[\"unexpected-text\"]")
    expect_ws_closed(c1.ws)
    c1.ws.close()
    // 2. Unexpected binary frame when not reconstructing
    let c2 = TestClient::connect(port)
    c2.ws.send_binary(b"\x01\x02")
    expect_ws_closed(c2.ws)
    c2.ws.close()
    // 3. Missing attachment (2 declared, only 1 sent before text)
    let c3 = TestClient::connect(port)
    c3.ws.send_text(
      "452-[\"up\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
    )
    c3.ws.send_binary(b"\x01")
    c3.ws.send_text("42[\"premature\"]")
    expect_ws_closed(c3.ws)
    c3.ws.close()
    // 4. Placeholder num out of range
    let c4 = TestClient::connect(port)
    c4.ws.send_text("451-[\"up\",{\"_placeholder\":true,\"num\":2}]")
    c4.ws.send_binary(b"\x01")
    expect_ws_closed(c4.ws)
    c4.ws.close()
    // 5. Attachment count exceeding default limit (10)
    let c5 = TestClient::connect(port)
    c5.ws.send_text("4511-[\"up\",{\"_placeholder\":true,\"num\":0}]")
    expect_ws_closed(c5.ws)
    c5.ws.close()
    group.return_immediately(())
  })
}

///|
async test "engine.io negative rules: client ping, overlapping GET, unsupported EIO" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let sid0 = wait_polling_ready(port)
    assert_true(sid0.length() > 0)
    // 1. Unsupported EIO=3 rejected over HTTP (400) and WebSocket (closed)
    let (eio3_resp, _) = @http.get(
      "http://127.0.0.1:\{port}/socket.io/?EIO=3&transport=polling",
    )
    inspect(eio3_resp.code, content="400")
    let eio3_ws = @websocket.Conn::connect(
      "ws://127.0.0.1:\{port}/socket.io/?EIO=3&transport=websocket",
    )
    expect_ws_closed(eio3_ws)
    eio3_ws.close()
    // 2. Client-sent Engine.IO ping (2) over WebSocket closes connection
    let c_ping = connect_raw_ws(port)
    c_ping.ws.send_text("2")
    expect_ws_closed(c_ping.ws)
    c_ping.ws.close()
    // 3. Client-sent Engine.IO ping (2) over polling POST closes session
    let (p_ping_post, _) = @http.post(
      "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling&sid=\{sid0}",
      "2",
    )
    inspect(p_ping_post.code, content="200")
    let (p_after_ping, _) = @http.get(
      "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling&sid=\{sid0}",
    )
    inspect(p_after_ping.code, content="400")
    // 4. Overlapping concurrent polling GETs close session and return 400 to second
    let (h_resp, h_body) = @http.get(
      "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling",
    )
    inspect(h_resp.code, content="200")
    let sid1 = extract_sid(h_body.text())
    let poll_url = "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling&sid=\{sid1}"
    let mut first_body = ""
    let mut second_code = 0
    @async.with_task_group(async fn(g2) {
      g2.spawn_bg(async fn() {
        let (r1, b1) = @http.get(poll_url)
        if r1.code == 200 {
          first_body = b1.text()
        }
      })
      @async.sleep(50)
      let (r2, _) = @http.get(poll_url)
      second_code = r2.code
      @async.sleep(100)
    })
    inspect(second_code, content="400")
    inspect(first_body, content="1")
    group.return_immediately(())
  })
}

///|
async test "engine.io upgrade probe, noop, duplicate upgrade and unknown sid" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.on_connection(fn(socket) {
    socket.on("echo", fn(args, _ack) { socket.emit("echo-back", args~) })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let sid = wait_polling_ready(port)
    assert_true(sid.length() > 0)
    // 1. Unknown sid upgrade request is closed
    let bad_ws = @websocket.Conn::connect(
      "ws://127.0.0.1:\{port}/socket.io/?EIO=4&transport=websocket&sid=nonexistent",
    )
    expect_ws_closed(bad_ws)
    bad_ws.close()
    // 2. Valid upgrade: 2probe -> 3probe + polling GET gets 6 (noop), then 5 completes
    let ws = @websocket.Conn::connect(
      "ws://127.0.0.1:\{port}/socket.io/?EIO=4&transport=websocket&sid=\{sid}",
    )
    let c = TestClient::{ ws, }
    c.ws.send_text("2probe")
    inspect(c.recv_text(), content="3probe")
    let (noop_resp, noop_body) = @http.get(
      "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling&sid=\{sid}",
    )
    inspect(noop_resp.code, content="200")
    inspect(noop_body.text(), content="6")
    c.ws.send_text("5")
    // 3. Duplicate upgrade WS with same sid is closed without harming upgraded session
    let dup_ws = @websocket.Conn::connect(
      "ws://127.0.0.1:\{port}/socket.io/?EIO=4&transport=websocket&sid=\{sid}",
    )
    expect_ws_closed(dup_ws)
    dup_ws.close()
    // Original upgraded session still works for Socket.IO CONNECT and events
    c.ws.send_text("40")
    assert_true(c.recv_text().has_prefix("40{"))
    @async.sleep(30)
    c.ws.send_text("42[\"echo\",\"upgraded-ok\"]")
    inspect(c.recv_text(), content="42[\"echo-back\",\"upgraded-ok\"]")
    c.ws.close()
    group.return_immediately(())
  })
}

///|
async test "rooms, broadcasting, server emit, and Socket::off" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  let seen : Array[@server.Socket] = []
  server.on_connection(fn(socket) {
    seen.push(socket)
    socket.on("join", fn(args, _ack) {
      match args.get(0) {
        Some(String(room)) => socket.join(room)
        _ => ()
      }
    })
    socket.on("shout", fn(args, _ack) { socket.broadcast("heard", args~) })
    socket.on("room-msg", fn(args, _ack) {
      match (args.get(0), args.get(1)) {
        (Some(String(room)), Some(val)) =>
          socket.broadcast_to(room, "room-heard", args=[val])
        _ => ()
      }
    })
    socket.on("once-only", fn(_args, _ack) {
      socket.emit("once-ack")
      socket.off("once-only")
    })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let c1 = connect_when_ready(port)
    let c2 = TestClient::connect(port)
    let c3 = TestClient::connect(port)
    @async.sleep(50)
    // Every socket starts in its own sid room
    assert_true(seen[0].in_room(seen[0].id()))
    // c1 and c2 join "alpha"; c3 does not
    c1.ws.send_text("42[\"join\",\"alpha\"]")
    c2.ws.send_text("42[\"join\",\"alpha\"]")
    @async.sleep(50)
    assert_true(seen[0].in_room("alpha"))
    assert_true(seen[1].in_room("alpha"))
    assert_false(seen[2].in_room("alpha"))
    // c1 broadcasts to "alpha": c2 gets it, c1 and c3 do not
    c1.ws.send_text("42[\"room-msg\",\"alpha\",\"secret\"]")
    inspect(c2.recv_text(), content="42[\"room-heard\",\"secret\"]")
    // Server::emit_to "alpha" reaches both c1 and c2
    server.emit_to("alpha", "notice", args=[String("room-only")])
    inspect(c1.recv_text(), content="42[\"notice\",\"room-only\"]")
    inspect(c2.recv_text(), content="42[\"notice\",\"room-only\"]")
    // c1 leaves "alpha" and c3 broadcasts to namespace
    seen[0].leave_room("alpha")
    assert_false(seen[0].in_room("alpha"))
    c3.ws.send_text("42[\"shout\",\"all\"]")
    inspect(c1.recv_text(), content="42[\"heard\",\"all\"]")
    inspect(c2.recv_text(), content="42[\"heard\",\"all\"]")
    // Socket::off removes listener after first call
    c1.ws.send_text("42[\"once-only\"]")
    inspect(c1.recv_text(), content="42[\"once-ack\"]")
    c1.ws.send_text("42[\"once-only\"]")
    server.emit("sentinel", args=[String("done")])
    inspect(c1.recv_text(), content="42[\"sentinel\",\"done\"]")
    c1.ws.close()
    c2.ws.close()
    c3.ws.close()
    group.return_immediately(())
  })
}

///|
async test "Server::on_auth rejects unauthorized connections with CONNECT_ERROR" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.add_namespace("/admin")
  server.on_auth(fn(nsp, auth) {
    if nsp == "/admin" {
      match auth {
        Some(Object(fields)) if fields.get("token") == Some(String("ok")) =>
          None
        _ => Some("Not authorized")
      }
    } else {
      None
    }
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let c = connect_raw_ws(port)
    // Missing/wrong auth rejected with CONNECT_ERROR without closing session
    c.ws.send_text("40/admin,{\"token\":\"bad\"}")
    inspect(c.recv_text(), content="44/admin,{\"message\":\"Not authorized\"}")
    // Valid auth on same Engine.IO session succeeds
    c.ws.send_text("40/admin,{\"token\":\"ok\"}")
    assert_true(c.recv_text().has_prefix("40/admin,{"))
    c.ws.close()
    group.return_immediately(())
  })
}

///|
async test "Socket::once, on_any, Server::fetch_sockets, sockets_in, disconnect_sockets" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  let log : Array[String] = []
  server.on_connection(fn(socket) {
    socket.join("lobby")
    socket.once("greet", fn(args, _ack) { log.push("once:" + describe(args)) })
    socket.on_any(fn(name, args, _ack) {
      log.push("any:" + name + ":" + describe(args))
      if name == "stop-any" {
        socket.off_any()
      }
    })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let c1 = connect_when_ready(port)
    let c2 = TestClient::connect(port)
    @async.sleep(60)
    inspect(server.fetch_sockets().length(), content="2")
    inspect(server.sockets_in("lobby").length(), content="2")
    c1.ws.send_text("42[\"greet\",\"first\"]")
    c1.ws.send_text("42[\"greet\",\"second\"]")
    c1.ws.send_text("42[\"stop-any\"]")
    c1.ws.send_text("42[\"ignored\"]")
    @async.sleep(100)
    inspect(
      log.join(" | "),
      content="any:greet:[\"first\"] | once:[\"first\"] | any:greet:[\"second\"] | any:stop-any:[]",
    )
    server.disconnect_sockets()
    @async.sleep(50)
    inspect(server.fetch_sockets().length(), content="0")
    c1.ws.close()
    c2.ws.close()
    group.return_immediately(())
  })
}

///|
async test "CORS headers and OPTIONS preflight when cors_origin is set" {
  let port = free_port()
  let options = @server.Options::new(cors_origin=Some("https://app.example"))
  let server = @server.Server::new(SocketIO, options~)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let sid = wait_polling_ready(port)
    assert_true(sid.length() > 0)
    let (get_resp, _) = @http.get(
      "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling",
    )
    inspect(get_resp.code, content="200")
    inspect(
      get_resp.headers.get("access-control-allow-origin").unwrap_or(""),
      content="https://app.example",
    )
    inspect(
      get_resp.headers.get("access-control-allow-credentials").unwrap_or(""),
      content="true",
    )
    let client = @http.Client("http://127.0.0.1:\{port}")
    defer client.close()
    client.request(Options, "/socket.io/?EIO=4&transport=polling")
    let opt_resp = client.end_request()
    inspect(opt_resp.code, content="204")
    inspect(
      opt_resp.headers.get("access-control-allow-origin").unwrap_or(""),
      content="https://app.example",
    )
    group.return_immediately(())
  })
}

///|
async test "Socket::emit_with_ack_timeout returns Some on reply and None on timeout" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  let sockets : Array[@server.Socket] = []
  server.on_connection(fn(socket) { sockets.push(socket) })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let c = connect_when_ready(port)
    @async.sleep(50)
    let sock = sockets[0]
    let mut got_ok = ""
    let mut got_timeout = false
    @async.with_task_group(async fn(g2) {
      g2.spawn_bg(async fn() {
        let req = c.recv_text()
        if req.has_prefix("420[\"ask\"") {
          c.ws.send_text("430[\"answered\"]")
        }
        // Ignore second request so it times out
        ignore(c.recv_text())
      })
      match sock.emit_with_ack_timeout("ask", timeout_ms=500) {
        Some(args) => got_ok = describe(args)
        None => ()
      }
      match sock.emit_with_ack_timeout("no-reply", timeout_ms=100) {
        None => got_timeout = true
        Some(_) => ()
      }
    })
    inspect(got_ok, content="[\"answered\"]")
    assert_true(got_timeout)
    c.ws.close()
    group.return_immediately(())
  })
}

///|
async test "long-polling never returns empty 200 after multi-packet flush" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.on_connection(fn(socket) {
    socket.on("chat", fn(args, ack) {
      // Emit two packets in the same handler while a polling GET is waiting
      server.emit("chat", args~, nsp=socket.nsp())
      match ack {
        Some(reply) => reply([String("delivered")])
        None => ()
      }
    })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let sid = wait_polling_ready(port)
    assert_true(sid.length() > 0)
    let url = "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling&sid=\{sid}"
    let (r_conn, _) = @http.post(url, "40")
    inspect(r_conn.code, content="200")
    let (r_open, open_body) = @http.get(url)
    inspect(r_open.code, content="200")
    assert_true(open_body.text().has_prefix("40{"))
    @async.sleep(30)
    // Start a pending GET, then POST a chat event with ack so 2 packets flush together
    let mut first_payload = ""
    @async.with_task_group(async fn(g2) {
      g2.spawn_bg(async fn() {
        let (r1, b1) = @http.get(url)
        inspect(r1.code, content="200")
        first_payload = b1.text()
      })
      @async.sleep(40)
      let (r_post, _) = @http.post(url, "420[\"chat\",\"hi\"]")
      inspect(r_post.code, content="200")
      @async.sleep(100)
    })
    assert_true(first_payload.contains("42[\"chat\",\"hi\"]"))
    assert_true(first_payload.contains("430[\"delivered\"]"))
    // The next GET must block waiting for new data, NOT return an empty 200 immediately
    let early = @async.with_timeout_opt(150, async fn() {
      let (r2, b2) = @http.get(url)
      (r2.code, b2.text())
    }) catch {
      _ => None
    }
    assert_true(early is None)
    group.return_immediately(())
  })
}

///|
async test "stalled upgrade closes on upgrade_timeout while polling session survives" {
  let port = free_port()
  let options = @server.Options::new(upgrade_timeout=150)
  let server = @server.Server::new(SocketIO, options~)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let sid = wait_polling_ready(port)
    assert_true(sid.length() > 0)
    // Open an upgrade WS, send 2probe, get 3probe, then stall without sending 5
    let ws1 = @websocket.Conn::connect(
      "ws://127.0.0.1:\{port}/socket.io/?EIO=4&transport=websocket&sid=\{sid}",
    )
    let c1 = TestClient::{ ws: ws1, }
    c1.ws.send_text("2probe")
    inspect(c1.recv_text(), content="3probe")
    // Must close on upgrade_timeout
    expect_ws_closed(c1.ws)
    c1.ws.close()
    // Consume the noop produced during the stalled probe
    let poll_url = "http://127.0.0.1:\{port}/socket.io/?EIO=4&transport=polling&sid=\{sid}"
    let (r_noop, b_noop) = @http.get(poll_url)
    inspect(r_noop.code, content="200")
    inspect(b_noop.text(), content="6")
    // Polling session is still alive and accepts a subsequent CONNECT
    let (r_post, _) = @http.post(poll_url, "40")
    inspect(r_post.code, content="200")
    let (r_conn, b_conn) = @http.get(poll_url)
    inspect(r_conn.code, content="200")
    assert_true(b_conn.text().has_prefix("40{"))
    group.return_immediately(())
  })
}

///|
async test "Socket::query, Socket data store, leave_all_rooms, and Server::room_names" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  let captured : Array[String] = []
  server.on_connection(fn(socket) {
    let q = socket.query()
    captured.push("role=" + q.get("role").unwrap_or(""))
    socket.set_data("user", String("alice"))
    captured.push(
      "user=" +
      socket.get_data("user").bind(@packet.Value::as_string).unwrap_or(""),
    )
    socket.remove_data("user")
    captured.push("removed=" + (socket.get_data("user") is None).to_string())
    socket.join("r1")
    socket.join("r2")
    let has_both = server.room_names().contains("r1") &&
      server.room_names().contains("r2")
    captured.push("rooms_present=" + has_both.to_string())
    socket.leave_all_rooms()
    captured.push(
      "after_leave_all=" +
      (socket.rooms().length() == 1 && socket.in_room(socket.id())).to_string(),
    )
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let mut ws : @websocket.Conn? = None
    for _ in 0..<50 {
      @async.sleep(50)
      ws = Some(
        @websocket.Conn::connect(
          "ws://127.0.0.1:\{port}/socket.io/?EIO=4&transport=websocket&role=admin",
        ),
      ) catch {
        _ => None
      }
      if ws is Some(_) {
        break
      }
    }
    let c = TestClient::{ ws: ws.unwrap(), }
    assert_true(c.recv_text().has_prefix("0{"))
    c.ws.send_text("40")
    assert_true(c.recv_text().has_prefix("40{"))
    @async.sleep(60)
    c.ws.close()
    group.return_immediately(())
  })
  inspect(
    captured.join("; "),
    content="role=admin; user=alice; removed=true; rooms_present=true; after_leave_all=true",
  )
}

///|
async test "server survives abrupt client disconnects during writes" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.on_connection(fn(socket) {
    socket.on("burst", fn(_args, _ack) {
      for i in 0..<20 {
        socket.emit("chunk", args=[String("payload-" + i.to_string())])
      }
    })
    socket.on("ping-ok", fn(_args, ack) {
      match ack {
        Some(reply) => reply([String("alive")])
        None => ()
      }
    })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    // First client requests a burst of frames and immediately closes the socket
    let c1 = connect_when_ready(port)
    @async.sleep(30)
    c1.ws.send_text("42[\"burst\"]")
    c1.ws.close()
    @async.sleep(80)
    // Second client must still be able to connect and receive acks normally
    let c2 = TestClient::connect(port)
    @async.sleep(30)
    c2.ws.send_text("420[\"ping-ok\"]")
    inspect(c2.recv_text(), content="430[\"alive\"]")
    c2.ws.close()
    group.return_immediately(())
  })
}

///|
async test "on_namespace, add_namespace_prefix, emit_to_rooms, and emit_except" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.add_namespace_prefix("/room-")
  server.on_namespace("/admin", fn(socket) {
    socket.on("status", fn(_args, ack) {
      match ack {
        Some(reply) => reply([String("admin-ok")])
        None => ()
      }
    })
  })
  server.on_connection(fn(socket) {
    if socket.nsp().has_prefix("/room-") {
      socket.on("whoami", fn(_args, ack) {
        match ack {
          Some(reply) => reply([String(socket.nsp())])
          None => ()
        }
      })
    }
    socket.on("join", fn(args, _ack) {
      match args.get(0).bind(@packet.Value::as_string) {
        Some(r) => socket.join(r)
        None => ()
      }
    })
    socket.on("b-except", fn(args, _ack) {
      match args.get(0).bind(@packet.Value::as_string) {
        Some(r) => socket.broadcast_except(r, "got-except", args=[String("ok")])
        None => ()
      }
    })
    socket.on("b-rooms", fn(_args, _ack) {
      socket.broadcast_to_rooms(["r1", "r2"], "got-multi", args=[String("once")])
    })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    // 1. on_namespace("/admin") auto-registers /admin and handles its events
    let c1 = connect_when_ready(port)
    c1.ws.send_text("40/admin")
    assert_true(c1.recv_text().has_prefix("40/admin,{"))
    @async.sleep(30)
    c1.ws.send_text("42/admin,0[\"status\"]")
    inspect(c1.recv_text(), content="43/admin,0[\"admin-ok\"]")
    // 2. Dynamic prefix namespace /room-42 works while /unknown is rejected
    c1.ws.send_text("40/room-42")
    assert_true(c1.recv_text().has_prefix("40/room-42,{"))
    @async.sleep(30)
    c1.ws.send_text("42/room-42,1[\"whoami\"]")
    inspect(c1.recv_text(), content="43/room-42,1[\"/room-42\"]")
    c1.ws.send_text("40/other")
    inspect(
      c1.recv_text(),
      content="44/other,{\"message\":\"Invalid namespace\"}",
    )
    // 3. Multi-room deduplication and except exclusion
    let c2 = TestClient::connect(port)
    let c3 = TestClient::connect(port)
    @async.sleep(40)
    // c2 is in BOTH r1 and r2; c3 is in muted
    c2.ws.send_text("42[\"join\",\"r1\"]")
    c2.ws.send_text("42[\"join\",\"r2\"]")
    c3.ws.send_text("42[\"join\",\"muted\"]")
    @async.sleep(40)
    // broadcast_to_rooms(["r1", "r2"]) from c1 delivers ONCE to c2
    c1.ws.send_text("42[\"b-rooms\"]")
    inspect(c2.recv_text(), content="42[\"got-multi\",\"once\"]")
    // emit_to_rooms(["r1", "r2"]) from server also delivers ONCE to c2
    server.emit_to_rooms(["r1", "r2"], "srv-multi", args=[String("dedup")])
    inspect(c2.recv_text(), content="42[\"srv-multi\",\"dedup\"]")
    // broadcast_except("muted") from c1 reaches c2, not c3
    c1.ws.send_text("42[\"b-except\",\"muted\"]")
    inspect(c2.recv_text(), content="42[\"got-except\",\"ok\"]")
    // emit_except("muted") reaches c1 and c2, not c3; verify c3 sees only a direct sentinel
    server.emit_except("muted", "unmuted", args=[String("hi")])
    inspect(c1.recv_text(), content="42[\"unmuted\",\"hi\"]")
    inspect(c2.recv_text(), content="42[\"unmuted\",\"hi\"]")
    server.emit_to("muted", "sentinel", args=[String("only-muted")])
    inspect(c3.recv_text(), content="42[\"sentinel\",\"only-muted\"]")
    c1.ws.close()
    c2.ws.close()
    c3.ws.close()
    group.return_immediately(())
  })
}

///|
async test "on_http serves custom routes outside socket.io path" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.on_http(fn(meth, path) {
    if meth == "GET" && path == "/" {
      Some((200, "text/html; charset=UTF-8", "<h1>chat</h1>"))
    } else {
      None
    }
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    let c = connect_when_ready(port)
    let (res_ok, body_ok) = @http.get("http://127.0.0.1:\{port}/")
    inspect(res_ok.code, content="200")
    inspect(body_ok.text(), content="<h1>chat</h1>")
    let (res_missing, _) = @http.get("http://127.0.0.1:\{port}/nope")
    inspect(res_missing.code, content="404")
    c.ws.close()
    group.return_immediately(())
  })
}
