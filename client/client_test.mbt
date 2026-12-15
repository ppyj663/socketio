///|
async fn free_port() -> Int32 {
  let probe = @socket.TcpServer(@socket.Addr::parse("127.0.0.1:0"))
  let port = probe.addr.port()
  probe.close()
  port
}

///|
/// Starts a server on a free port and runs `body` with the port.
async fn with_server(
  setup : (@server.Server) -> Unit,
  body : async (Int32) -> Unit,
) -> Unit {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.add_namespace("/custom")
  setup(server)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    @async.sleep(300)
    body(port)
    group.return_immediately(())
  })
}

///|
fn describe(args : Array[@packet.Value]) -> String {
  @packet.Value::Array(args).stringify()
}

///|
/// Checks that the log contains exactly the expected lines, regardless of
/// the order in which server and client callbacks happen to run.
fn check_log(log : Array[String], expected : Array[String]) -> Unit raise {
  let actual = log.copy()
  let wanted = expected.copy()
  actual.sort()
  wanted.sort()
  inspect(actual.join("\n"), content=wanted.join("\n"))
}

///|
async test "websocket client exchanges events and acknowledgements" {
  let log : Array[String] = []
  with_server(
    fn(server) {
      server.on_connection(fn(socket) {
        log.push("server: connected " + socket.nsp())
        socket.on("hello", fn(args, ack) {
          log.push("server: hello " + describe(args))
          match ack {
            Some(reply) => reply([String("hi"), Number(2.0, repr=None)])
            None => ()
          }
        })
        socket.emit("welcome", args=[String("from server")])
        socket.emit_with_ack("question", fn(args) {
          log.push("server: answer " + describe(args))
        })
      })
    },
    async fn(port) {
      @client.with_websocket(
        "http://127.0.0.1:\{port}",
        setup=fn(client) {
          client.on("welcome", fn(args, _ack) {
            log.push("client: welcome " + describe(args))
          })
          client.on("question", fn(args, ack) {
            log.push("client: question " + describe(args))
            match ack {
              Some(reply) => reply([String("answer")])
              None => ()
            }
          })
        },
        async fn(client) {
          log.push("client: id length " + client.id().length().to_string())
          @async.sleep(100)
          client.emit_with_ack("hello", args=[@packet.Value::String("world")], fn(
            args,
          ) {
            log.push("client: ack " + describe(args))
          })
          @async.sleep(300)
        },
      )
      @async.sleep(100)
    },
  )
  check_log(log, [
    "client: id length 20", "server: connected /", "client: welcome [\"from server\"]",
    "client: question []", "server: answer [\"answer\"]", "server: hello [\"world\"]",
    "client: ack [\"hi\",2]",
  ])
}

///|
fn describe_bin(args : Array[@packet.Value]) -> String {
  let parts : Array[String] = []
  for a in args {
    match a {
      @packet.Value::Binary(b) => {
        let hex = StringBuilder()
        for byte in b {
          let h = byte.to_int().to_string(radix=16)
          hex.write_string(if h.length() < 2 { "0" + h } else { h })
        }
        parts.push("bin:" + hex.to_string())
      }
      other => parts.push(other.stringify())
    }
  }
  "[" + parts.join(",") + "]"
}

///|
async test "client uses namespaces, auth, binary data and sees disconnects" {
  let log : Array[String] = []
  with_server(
    fn(server) {
      server.on_connection(fn(socket) {
        if socket.nsp() == "/custom" {
          let auth = match socket.auth() {
            Some(a) => a.stringify()
            None => "none"
          }
          log.push("server: custom auth " + auth)
          socket.on_disconnect(fn(reason) {
            log.push("server: custom disconnected: " + reason)
          })
          return
        }
        socket.on("upload", fn(args, ack) {
          log.push("server: upload " + describe_bin(args))
          match ack {
            Some(reply) => reply([@packet.Value::Binary(b"\x09\x08")])
            None => ()
          }
        })
        socket.on("bye", fn(_, _) { socket.disconnect() })
      })
    },
    async fn(port) {
      @client.with_websocket(
        "http://127.0.0.1:\{port}",
        nsp="/custom",
        auth=Some(Object(Map([("token", String("t1"))]))),
        async fn(client) {
          log.push(
            "client: custom connected " + client.is_connected().to_string(),
          )
          client.disconnect()
          @async.sleep(100)
        },
      )
      @client.with_websocket("ws://127.0.0.1:\{port}", async fn(client) {
        client.on_disconnect(fn(reason) {
          log.push("client: disconnected: " + reason)
        })
        @async.sleep(100)
        client.emit_with_ack(
          "upload",
          args=[@packet.Value::Binary(b"\x01\x02\x03"), String("end")],
          fn(args) { log.push("client: upload ack " + describe_bin(args)) },
        )
        @async.sleep(200)
        client.emit("bye")
        @async.sleep(200)
        log.push(
          "client: connected after bye " + client.is_connected().to_string(),
        )
      }) catch {
        e => log.push("client: error " + e.to_string())
      }
    },
  )
  check_log(log, [
    "client: custom connected true", "server: custom auth {\"token\":\"t1\"}", "server: custom disconnected: client namespace disconnect",
    "server: upload [bin:010203,\"end\"]", "client: upload ack [bin:0908]", "client: disconnected: io server disconnect",
    "client: connected after bye false",
  ])
}

///|
async test "polling client exchanges events, acknowledgements and binary data" {
  let log : Array[String] = []
  with_server(
    fn(server) {
      server.on_connection(fn(socket) {
        log.push("server: connected " + socket.nsp())
        socket.on("hello", fn(args, ack) {
          log.push("server: hello " + describe(args))
          match ack {
            Some(reply) => reply([String("hi")])
            None => ()
          }
        })
        socket.on("upload", fn(args, ack) {
          log.push("server: upload " + describe_bin(args))
          match ack {
            Some(reply) => reply([@packet.Value::Binary(b"\x09\x08")])
            None => ()
          }
        })
        socket.on_disconnect(fn(reason) {
          log.push("server: disconnected: " + reason)
        })
        socket.emit("welcome", args=[String("from server")])
        socket.emit_with_ack("question", fn(args) {
          log.push("server: answer " + describe(args))
        })
      })
    },
    async fn(port) {
      @client.with_polling(
        "http://127.0.0.1:\{port}",
        setup=fn(client) {
          client.on("welcome", fn(args, _ack) {
            log.push("client: welcome " + describe(args))
          })
          client.on("question", fn(args, ack) {
            log.push("client: question " + describe(args))
            match ack {
              Some(reply) => reply([String("answer")])
              None => ()
            }
          })
        },
        async fn(client) {
          log.push(
            "client: transport " +
            (match client.transport() {
              @client.Websocket => "websocket"
              @client.Polling => "polling"
            }),
          )
          @async.sleep(100)
          client.emit_with_ack("hello", args=[@packet.Value::String("world")], fn(
            args,
          ) {
            log.push("client: ack " + describe(args))
          })
          client.emit_with_ack(
            "upload",
            args=[@packet.Value::Binary(b"\x01\x02\x03")],
            fn(args) { log.push("client: upload ack " + describe_bin(args)) },
          )
          @async.sleep(500)
          client.disconnect()
          @async.sleep(300)
          log.push(
            "client: connected after disconnect " +
            client.is_connected().to_string(),
          )
        },
      )
    },
  )
  check_log(log, [
    "client: transport polling", "server: connected /", "client: welcome [\"from server\"]",
    "client: question []", "server: answer [\"answer\"]", "server: hello [\"world\"]",
    "server: upload [bin:010203]", "client: ack [\"hi\"]", "client: upload ack [bin:0908]",
    "server: disconnected: client namespace disconnect", "client: connected after disconnect false",
  ])
}
