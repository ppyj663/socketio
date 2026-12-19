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
