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
