///|
/// A small chat server: every event received from a client is relayed to all
/// clients connected to the same namespace.
///
/// Run with `moon run examples/chat --target native`, then connect with any
/// Socket.IO client, for example:
///
/// ```js
/// const socket = require("socket.io-client")("http://localhost:3000");
/// socket.on("chat", (text) => console.log(text));
/// socket.emit("chat", "hello");
/// ```
async fn main {
  let server = @server.Server::new(SocketIO)
  let clients : Array[@server.Socket] = []
  server.on_connection(fn(socket) {
    clients.push(socket)
    println("client \{socket.id()} joined \{socket.nsp()}")
    socket.on("chat", fn(args, ack) {
      // Forget clients that have disconnected since the last message.
      let live = clients.filter(fn(peer) { peer.is_connected() })
      clients.clear()
      clients.append(live)
      for peer in clients {
        if peer.nsp() == socket.nsp() {
          peer.emit("chat", args~)
        }
      }
      match ack {
        Some(reply) => reply([String("delivered")])
        None => ()
      }
    })
  })
  println("listening on http://localhost:3000")
  server.listen("0.0.0.0:3000")
}
