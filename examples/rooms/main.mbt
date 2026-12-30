///|
/// A self-contained showcase of rooms, broadcasting (`broadcast_to`,
/// `broadcast_except`), authentication (`Server::on_auth`), per-namespace
/// handlers (`Server::on_namespace`), and client multi-namespace multiplexing
/// (`Client::open_namespace`).
///
/// Run in a single command:
/// `moon run examples/rooms --target native`
async fn free_port() -> Int32 {
  let probe = @socket.TcpServer(@socket.Addr::parse("127.0.0.1:0"))
  let port = probe.addr.port()
  probe.close()
  port
}

///|
async fn main {
  let port = free_port()
  let url = "http://127.0.0.1:\{port}"
  let server = @server.Server::new(SocketIO)
  server.on_auth(fn(nsp, auth) {
    if nsp == "/admin" {
      match auth.bind(fn(v) { v.get("token") }).bind(@packet.Value::as_string) {
        Some("secret") => None
        _ => Some("Unauthorized")
      }
    } else {
      None
    }
  })
  server.on_namespace("/", fn(socket) {
    socket.on("join", fn(args, ack) {
      match args.get(0).bind(@packet.Value::as_string) {
        Some(room) => {
          socket.join(room)
          match ack {
            Some(reply) => reply([String("joined:" + room)])
            None => ()
          }
        }
        None => ()
      }
    })
    socket.on("announce", fn(args, _ack) {
      socket.broadcast_except("muted", "notice", args~)
    })
  })
  server.on_namespace("/admin", fn(socket) {
    socket.on("stats", fn(_args, ack) {
      let count = server.fetch_sockets(nsp="/").length()
      match ack {
        Some(reply) => reply([@packet.Value::number(count.to_double())])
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
    @async.sleep(150)
    let alice_notices : Array[String] = []
    @sio.with_polling(
      url,
      setup=fn(alice) {
        alice.on("notice", fn(args, _ack) {
          match args.get(0).bind(@packet.Value::as_string) {
            Some(msg) => alice_notices.push(msg)
            None => ()
          }
        })
      },
      async fn(alice) {
        // Alice joins "lobby" and multiplexes "/admin" over the same connection
        let joined = alice.emit_with_ack_timeout(
          "join",
          args=[String("lobby")],
          timeout_ms=1000,
        )
        println(
          "alice join: " +
          @packet.Value::Array(joined.unwrap_or([])).stringify(),
        )
        let admin = alice.open_namespace(
          "/admin",
          auth=Some(Object(Map([("token", String("secret"))]))),
        )
        let stats = admin.emit_with_ack_timeout("stats", timeout_ms=1000)
        println(
          "admin stats: " +
          @packet.Value::Array(stats.unwrap_or([])).stringify(),
        )
        // Bob connects, broadcasts excluding "muted", and Alice receives it
        @sio.with_websocket(url, async fn(bob) {
          bob.emit("announce", args=[String("hello lobby")])
          @async.sleep(150)
        })
        println("alice notices: " + alice_notices.join(","))
        admin.disconnect()
        alice.disconnect()
      },
    )
    group.return_immediately(())
  })
}
