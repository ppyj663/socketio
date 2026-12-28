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
    "client: ack [\"hi\",2]", "client: id length 20", "client: question []", "client: welcome [\"from server\"]",
    "server: answer [\"answer\"]", "server: connected /", "server: hello [\"world\"]",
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
    "client: connected after bye false", "client: custom connected true", "client: disconnected: io server disconnect",
    "client: upload ack [bin:0908]", "server: custom auth {\"token\":\"t1\"}", "server: custom disconnected: client namespace disconnect",
    "server: upload [bin:010203,\"end\"]",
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
          log.push("client: transport " + transport_name(client))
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
    "client: ack [\"hi\"]", "client: connected after disconnect false", "client: question []",
    "client: transport websocket", "client: upload ack [bin:0908]", "client: welcome [\"from server\"]",
    "server: answer [\"answer\"]", "server: connected /", "server: disconnected: client namespace disconnect",
    "server: hello [\"world\"]", "server: upload [bin:010203]",
  ])
}

///|
fn transport_name(client : @client.Client) -> String {
  match client.transport() {
    @client.Websocket => "websocket"
    @client.Polling => "polling"
  }
}

///|
async test "polling client upgrades to websocket unless disabled" {
  let log : Array[String] = []
  with_server(
    fn(server) {
      server.on_connection(fn(socket) {
        socket.on("ping-me", fn(args, ack) {
          log.push("server: ping-me " + describe_bin(args))
          match ack {
            Some(reply) => reply([@packet.Value::Binary(b"\x07")])
            None => ()
          }
        })
      })
    },
    async fn(port) {
      @client.with_polling("http://127.0.0.1:\{port}", async fn(client) {
        log.push("default: " + transport_name(client))
        @async.sleep(50)
        client.emit_with_ack(
          "ping-me",
          args=[@packet.Value::Binary(b"\x01\x02")],
          fn(args) { log.push("default ack " + describe_bin(args)) },
        )
        @async.sleep(300)
        log.push("default after: " + transport_name(client))
      })
      @client.with_polling("http://127.0.0.1:\{port}", upgrade=false, async fn(
        client,
      ) {
        log.push("no upgrade: " + transport_name(client))
        @async.sleep(300)
        client.emit_with_ack("ping-me", fn(args) {
          log.push("no upgrade ack " + describe_bin(args))
        })
        @async.sleep(300)
        log.push("no upgrade after: " + transport_name(client))
      })
    },
  )
  check_log(log, [
    "default ack [bin:07]", "default after: websocket", "default: websocket", "no upgrade ack [bin:07]",
    "no upgrade after: polling", "no upgrade: polling", "server: ping-me []", "server: ping-me [bin:0102]",
  ])
}

///|
async test "websocket client disconnects with ping timeout when server stops pinging" {
  let port = free_port()
  let reasons : Array[String] = []
  let http_server = @http.Server(@socket.Addr::parse("127.0.0.1:\{port}"))
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      let (conn, _) = http_server.accept()
      defer conn.close()
      let req = conn.read_request()
      let ws = @websocket.Conn::from_http_server(req, conn)
      defer ws.close()
      ws.send_text(
        "0{\"sid\":\"silent-ws\",\"upgrades\":[],\"pingInterval\":80,\"pingTimeout\":80,\"maxPayload\":1000000}",
      )
      ignore(ws.recv()) // 40 CONNECT
      ws.send_text("40{\"sid\":\"sock-ws\"}")
      // Stay silent without sending Engine.IO ping
      @async.sleep(2000)
    })
    @async.sleep(100)
    @client.with_websocket(
      "http://127.0.0.1:\{port}",
      setup=fn(client) {
        client.on_disconnect(fn(reason) { reasons.push(reason) })
      },
      async fn(client) {
        for _ in 0..<40 {
          if !client.is_connected() {
            break
          }
          @async.sleep(25)
        }
        assert_false(client.is_connected())
      },
    )
    group.return_immediately(())
  })
  inspect(reasons.join(","), content="ping timeout")
}

///|
async test "polling client disconnects with ping timeout when server stops pinging" {
  let port = free_port()
  let reasons : Array[String] = []
  let http_server = @http.Server(@socket.Addr::parse("127.0.0.1:\{port}"))
  let mut sent_connect = false
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      for ;; {
        let (conn, _) = http_server.accept()
        group.spawn_bg(async fn() {
          defer conn.close()
          for ;; {
            let req = conn.read_request() catch { _ => break }
            if req.meth is Get && !req.path.contains("sid=") {
              conn
              ..send_response(200, "OK")
              ..write_string(
                "0{\"sid\":\"silent-poll\",\"upgrades\":[],\"pingInterval\":80,\"pingTimeout\":80,\"maxPayload\":1000000}",
              )
              .end_response()
            } else if req.meth is Post {
              ignore(conn.read_all())
              conn..send_response(200, "OK")..write_string("ok").end_response()
            } else if !sent_connect {
              sent_connect = true
              conn
              ..send_response(200, "OK")
              ..write_string("40{\"sid\":\"sock-poll\"}")
              .end_response()
            } else {
              // Hold long-poll open without sending ping
              @async.sleep(2000)
              break
            }
          }
        })
      }
    })
    @async.sleep(100)
    @client.with_polling(
      "http://127.0.0.1:\{port}",
      upgrade=false,
      setup=fn(client) {
        client.on_disconnect(fn(reason) { reasons.push(reason) })
      },
      async fn(client) {
        for _ in 0..<40 {
          if !client.is_connected() {
            break
          }
          @async.sleep(25)
        }
        assert_false(client.is_connected())
      },
    )
    group.return_immediately(())
  })
  inspect(reasons.join(","), content="ping timeout")
}

///|
async test "client stays connected while receiving server pings" {
  let port = free_port()
  let options = @server.Options::new(ping_interval=80, ping_timeout=80)
  let server = @server.Server::new(SocketIO, options~)
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    @async.sleep(200)
    @client.with_websocket("http://127.0.0.1:\{port}", async fn(client) {
      // Wait well past pingInterval + pingTimeout (160ms)
      @async.sleep(400)
      assert_true(client.is_connected())
    })
    group.return_immediately(())
  })
}

///|
async test "client supports auth rejection, off(), query params, and connect_timeout" {
  let port = free_port()
  let server = @server.Server::new(SocketIO)
  server.add_namespace("/admin")
  server.on_auth(fn(nsp, auth) {
    if nsp == "/admin" {
      match auth {
        Some(Object(fields)) if fields.get("token") == Some(String("secret")) =>
          None
        _ => Some("Denied")
      }
    } else {
      None
    }
  })
  server.on_connection(fn(socket) {
    socket.on("trigger", fn(_args, _ack) {
      socket.emit("ping-ev", args=[String("one")])
      socket.emit("ping-ev", args=[String("two")])
    })
  })
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      server.listen("127.0.0.1:\{port}") catch {
        _ => ()
      }
    })
    @async.sleep(200)
    // 1. Auth rejection raises ConnectError with server message
    let mut rejected = ""
    @client.with_websocket(
      "http://127.0.0.1:\{port}",
      nsp="/admin",
      auth=Some(Object(Map([("token", String("wrong"))]))),
      async fn(_client) { @async.sleep(10) },
    ) catch {
      @client.ConnectError(msg) => rejected = msg
      e => rejected = e.to_string()
    }
    inspect(rejected, content="Denied")
    // 2. Client::off removes listener and query params are accepted
    let seen : Array[String] = []
    @client.with_websocket(
      "http://127.0.0.1:\{port}",
      nsp="/admin",
      auth=Some(Object(Map([("token", String("secret"))]))),
      query=Map([("role", "tester")]),
      setup=fn(client) {
        client.on("ping-ev", fn(args, _ack) {
          match args.get(0) {
            Some(String(s)) => seen.push(s)
            _ => ()
          }
          client.off("ping-ev")
        })
      },
      async fn(client) {
        client.emit("trigger")
        @async.sleep(200)
      },
    )
    inspect(seen.join(","), content="one")
    group.return_immediately(())
  })
  // 3. connect_timeout triggers when server never completes Socket.IO CONNECT
  let stall_port = free_port()
  let stall_srv = @http.Server(@socket.Addr::parse("127.0.0.1:\{stall_port}"))
  let mut timeout_err = ""
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      let (conn, _) = stall_srv.accept()
      defer conn.close()
      let req = conn.read_request()
      let ws = @websocket.Conn::from_http_server(req, conn)
      defer ws.close()
      ws.send_text(
        "0{\"sid\":\"stall\",\"upgrades\":[],\"pingInterval\":25000,\"pingTimeout\":20000,\"maxPayload\":1000000}",
      )
      // Never send 40 CONNECT
      @async.sleep(2000)
    })
    @async.sleep(100)
    @client.with_websocket(
      "http://127.0.0.1:\{stall_port}",
      connect_timeout=150,
      async fn(_client) { @async.sleep(10) },
    ) catch {
      @client.ConnectError(msg) => timeout_err = msg
      e => timeout_err = e.to_string()
    }
    group.return_immediately(())
  })
  inspect(timeout_err, content="connect timeout")
}

///|
async test "client once, on_any, and emit_with_ack_timeout" {
  let log : Array[String] = []
  with_server(
    fn(server) {
      server.on_connection(fn(socket) {
        socket.on("fast", fn(args, ack) {
          match ack {
            Some(reply) => reply(args)
            None => ()
          }
        })
        socket.on("slow", fn(_args, _ack) {
          // Intentionally do not ack
        })
        socket.on("burst", fn(_args, _ack) {
          socket.emit("note", args=[String("a")])
          socket.emit("note", args=[String("b")])
          socket.emit("done")
        })
      })
    },
    async fn(port) {
      @client.with_websocket(
        "http://127.0.0.1:\{port}",
        setup=fn(client) {
          client.once("note", fn(args, _ack) {
            log.push("once:" + describe(args))
          })
          client.on_any(fn(name, args, _ack) {
            log.push("any:" + name + ":" + describe(args))
            if name == "done" {
              client.off_any()
            }
          })
        },
        async fn(client) {
          // 1. Ack arrives before timeout
          let ok = client.emit_with_ack_timeout(
            "fast",
            args=[String("pong")],
            timeout_ms=500,
          )
          match ok {
            Some(args) => log.push("fast:" + describe(args))
            None => log.push("fast:none")
          }
          // 2. Ack times out and returns None
          let missed = client.emit_with_ack_timeout("slow", timeout_ms=100)
          log.push("slow_none:" + (missed is None).to_string())
          // 3. once and on_any dispatch
          client.emit("burst")
          @async.sleep(150)
        },
      )
    },
  )
  inspect(
    log.join(" | "),
    content="fast:[\"pong\"] | slow_none:true | any:note:[\"a\"] | once:[\"a\"] | any:note:[\"b\"] | any:done:[]",
  )
}

///|
async test "polling upgrade survives close packet on superseded polling GET" {
  let port = free_port()
  let http_server = @http.Server(@socket.Addr::parse("127.0.0.1:\{port}"))
  let poll_release : @async.Queue[Bool] = @async.Queue(kind=Unbounded)
  let mut sent_connect = false
  let mut got_ack = ""
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      for ;; {
        let (conn, _) = http_server.accept()
        group.spawn_bg(async fn() {
          defer conn.close()
          for ;; {
            let req = conn.read_request() catch { _ => break }
            let is_ws = match req.headers.get("upgrade") {
              Some(v) => v.to_lower() == "websocket"
              None => false
            }
            if is_ws {
              let ws = @websocket.Conn::from_http_server(req, conn) catch {
                _ => break
              }
              defer ws.close()
              // 1. Expect 2probe, answer 3probe AND end pending polling GET with "1" (Close)
              let p1 = ws.recv() catch { _ => break }
              if p1.read_all().text() == "2probe" {
                ws.send_text("3probe")
                ignore(poll_release.try_put(true) catch { _ => false })
              }
              // 2. Expect 5 (Upgrade)
              let p2 = ws.recv() catch { _ => break }
              if p2.read_all().text() != "5" {
                break
              }
              // 3. Expect business event with ack over upgraded WebSocket
              let p3 = ws.recv() catch { _ => break }
              if p3.read_all().text().has_prefix("420[\"chat\"") {
                ws.send_text("430[\"ok-after-upgrade\"]")
              }
              @async.sleep(300)
              break
            } else if req.meth is Get && !req.path.contains("sid=") {
              conn
              ..send_response(200, "OK")
              ..write_string(
                "0{\"sid\":\"upg-close\",\"upgrades\":[\"websocket\"],\"pingInterval\":25000,\"pingTimeout\":20000,\"maxPayload\":1000000}",
              )
              .end_response()
            } else if req.meth is Post {
              ignore(conn.read_all())
              conn..send_response(200, "OK")..write_string("ok").end_response()
            } else if !sent_connect {
              sent_connect = true
              conn
              ..send_response(200, "OK")
              ..write_string("40{\"sid\":\"sock-upg\"}")
              .end_response()
            } else {
              // Hold polling GET until probe arrives, then answer with Engine.IO Close "1"
              ignore(poll_release.get())
              conn..send_response(200, "OK")..write_string("1").end_response()
            }
          }
        })
      }
    })
    @async.sleep(100)
    @client.with_polling("http://127.0.0.1:\{port}", async fn(client) {
      assert_true(client.is_connected())
      assert_true(client.transport() is @client.Websocket)
      match
        client.emit_with_ack_timeout(
          "chat",
          args=[String("hi")],
          timeout_ms=1000,
        ) {
        Some(args) => got_ack = describe(args)
        None => got_ack = "timeout"
      }
    })
    group.return_immediately(())
  })
  inspect(got_ack, content="[\"ok-after-upgrade\"]")
}

///|
async test "Client::wait_closed returns disconnect reason and ack replies are idempotent" {
  let ack_count = [0]
  let mut wait_reason = ""
  with_server(
    fn(server) {
      server.on_connection(fn(socket) {
        socket.emit_with_ack("ping-once", fn(_args) {
          ack_count[0] = ack_count[0] + 1
        })
        socket.on("kick-me", fn(_args, _ack) { socket.disconnect() })
      })
    },
    async fn(port) {
      @client.with_websocket(
        "http://127.0.0.1:\{port}",
        setup=fn(client) {
          client.on("ping-once", fn(_args, ack) {
            match ack {
              Some(reply) => {
                // Calling reply twice must only send one ACK packet
                reply([String("first")])
                reply([String("second")])
              }
              None => ()
            }
          })
        },
        async fn(client) {
          @async.sleep(100)
          client.emit("kick-me")
          wait_reason = client.wait_closed()
        },
      )
    },
  )
  inspect(wait_reason, content="io server disconnect")
  inspect(ack_count[0], content="1")
}

///|
async test "with_reconnect retries after unexpected close and stops on clean disconnect" {
  let port = free_port()
  let http_server = @http.Server(@socket.Addr::parse("127.0.0.1:\{port}"))
  let mut conn_num = 0
  let attempts : Array[Int32] = []
  let mut ack_reply = ""
  @async.with_task_group(async fn(group) {
    group.spawn_bg(async fn() {
      for ;; {
        let (conn, _) = http_server.accept()
        conn_num = conn_num + 1
        let n = conn_num
        group.spawn_bg(async fn() {
          defer conn.close()
          let req = conn.read_request() catch { _ => return }
          let ws = @websocket.Conn::from_http_server(req, conn) catch {
            _ => return
          }
          defer ws.close()
          if n == 1 {
            // First connection drops immediately during handshake to force reconnect
            ws.send_close() catch {
              _ => ()
            }
            return
          }
          ws.send_text(
            "0{\"sid\":\"rc-sid\",\"upgrades\":[],\"pingInterval\":25000,\"pingTimeout\":20000,\"maxPayload\":1000000}",
          )
          ignore(ws.recv() catch { _ => return }) // 40 CONNECT
          ws.send_text("40{\"sid\":\"rc-sock\"}")
          let ev = ws.recv() catch { _ => return }
          if ev.read_all().text().has_prefix("420[\"hello\"") {
            ws.send_text("430[\"reconnected\"]")
          }
          @async.sleep(200)
        })
      }
    })
    @async.sleep(80)
    @client.with_reconnect(
      "http://127.0.0.1:\{port}",
      query=Map([("client", "reconn")]),
      transport=Websocket,
      options=@client.ReconnectOptions::new(
        max_attempts=3,
        initial_delay_ms=50,
        max_delay_ms=150,
      ),
      on_reconnect=fn(attempt) { attempts.push(attempt) },
      async fn(client) {
        match
          client.emit_with_ack_timeout(
            "hello",
            args=[String("reconnected")],
            timeout_ms=1000,
          ) {
          Some(args) => ack_reply = describe(args)
          None => ack_reply = "timeout"
        }
        client.disconnect()
      },
    )
    group.return_immediately(())
  })
  inspect(attempts.length(), content="1")
  inspect(ack_reply, content="[\"reconnected\"]")
}

///|
async test "client multiplexes multiple namespaces over one connection" {
  let log : Array[String] = []
  with_server(
    fn(server) {
      server.add_namespace("/admin")
      server.on_connection(fn(socket) {
        socket.on("echo", fn(args, ack) {
          let reply : Array[@packet.Value] = [String(socket.nsp())]
          reply.append(args)
          match ack {
            Some(cb) => cb(reply)
            None => ()
          }
        })
      })
    },
    async fn(port) {
      @client.with_polling("http://127.0.0.1:\{port}", async fn(root) {
        // 1. Open /admin on the same Engine.IO connection
        let admin = root.open_namespace(
          "/admin",
          auth=Some(Object(Map([("role", String("root"))]))),
        )
        assert_true(admin.is_connected())
        assert_true(admin.transport() == root.transport())
        // 2. Unknown namespace raises ConnectError without closing root or /admin
        let mut unknown_err = ""
        ignore(
          root.open_namespace("/missing") catch {
            @client.ConnectError(msg) => {
              unknown_err = msg
              root
            }
            e => raise e
          },
        )
        log.push("unknown:" + unknown_err)
        // 3. Exchange acks independently on both "/" and "/admin"
        match
          root.emit_with_ack_timeout(
            "echo",
            args=[String("from-root")],
            timeout_ms=1000,
          ) {
          Some(args) => log.push("root:" + describe(args))
          None => ()
        }
        match
          admin.emit_with_ack_timeout(
            "echo",
            args=[String("from-admin")],
            timeout_ms=1000,
          ) {
          Some(args) => log.push("admin:" + describe(args))
          None => ()
        }
        // 4. Disconnecting /admin leaves root connected and working
        admin.disconnect()
        assert_false(admin.is_connected())
        assert_true(root.is_connected())
        match
          root.emit_with_ack_timeout(
            "echo",
            args=[String("after-admin-leave")],
            timeout_ms=1000,
          ) {
          Some(args) => log.push("root2:" + describe(args))
          None => ()
        }
      })
    },
  )
  inspect(
    log.join(" | "),
    content="unknown:Invalid namespace | root:[\"/\",\"from-root\"] | admin:[\"/admin\",\"from-admin\"] | root2:[\"/\",\"after-admin-leave\"]",
  )
}
