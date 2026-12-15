///|
/// Runs a server configured like the reference server used by the official
/// protocol test suites.
///
/// Usage: conformance engine|socketio [port]
async fn main {
  let args = @env.args()
  let mode = if args.length() > 1 { args[1] } else { "socketio" }
  let port = if args.length() > 2 { args[2] } else { "3000" }
  let options = @server.Options::new(
    ping_interval=300,
    ping_timeout=200,
    max_payload=1000000,
    connect_timeout=1000,
  )
  if mode == "engine" {
    let server = @server.Server::new(EngineIO, options~)
    server.on_message(fn(session, payload) { session.send_message(payload) })
    server.listen("0.0.0.0:" + port)
  } else {
    let server = @server.Server::new(SocketIO, options~)
    server.add_namespace("/custom")
    server.on_connection(fn(socket) {
      let auth = match socket.auth() {
        Some(a) => a
        None => Object(Map([]))
      }
      socket.emit("auth", args=[auth])
      socket.on("message", fn(args, _ack) { socket.emit("message-back", args~) })
      socket.on("message-with-ack", fn(args, ack) {
        match ack {
          Some(reply) => reply(args)
          None => ()
        }
      })
    })
    server.listen("0.0.0.0:" + port)
  }
}
