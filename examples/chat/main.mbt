///|
/// A live chat server with a built-in browser UI:
/// - `GET /` serves an interactive HTML chat room (connects with official
///   `socket.io-client` and falls back to a built-in WebSocket client offline).
/// - `chat` events are relayed to all clients in the namespace with an ack.
/// - `join` and `room_chat` demonstrate room-scoped broadcasting.
///
/// Run with `moon run examples/chat --target native`, then open
/// `http://127.0.0.1:3000` in two browser tabs or run `examples/client`.
async fn main {
  let server = @server.Server::new(SocketIO)
  server.on_http(fn(meth, path) {
    if meth == "GET" && (path == "/" || path == "/index.html") {
      Some((200, "text/html; charset=UTF-8", index_html))
    } else {
      None
    }
  })
  let broadcast_online = fn() {
    let count = server.fetch_sockets().length()
    server.emit("online", args=[Number(count.to_double(), repr=None)])
  }
  server.on_connection(fn(socket) {
    println("client \{socket.id()} joined \{socket.nsp()}")
    broadcast_online()
    socket.on("chat", fn(args, ack) {
      server.emit("chat", args~, nsp=socket.nsp())
      match ack {
        Some(reply) => reply([String("delivered")])
        None => ()
      }
    })
    socket.on("join", fn(args, ack) {
      match args {
        [String(room), ..] => {
          socket.leave_all_rooms()
          socket.join(room)
          match ack {
            Some(reply) => reply([String("joined:\{room}")])
            None => ()
          }
        }
        _ => ()
      }
    })
    socket.on("room_chat", fn(args, ack) {
      match args {
        [String(room), payload, ..] => {
          server.emit_to(room, "room_chat", args=[payload], nsp=socket.nsp())
          match ack {
            Some(reply) => reply([String("delivered")])
            None => ()
          }
        }
        _ => ()
      }
    })
    socket.on_disconnect(fn(_) { broadcast_online() })
  })
  println(
    "listening on http://127.0.0.1:3000 (open in browser for live chat UI)",
  )
  server.listen("0.0.0.0:3000")
}
