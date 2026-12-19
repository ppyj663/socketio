///|
/// A small Socket.IO client.
///
/// Run the chat server first with `moon run examples/chat --target native`,
/// then run this client with
/// `moon run examples/client --target native -- http://localhost:3000`.
/// It sends a `chat` event, asks the server for an acknowledgement and
/// waits for both the acknowledgement and the echoed `chat` event before
/// disconnecting.
async fn main {
  let args = @env.args()
  let url = if args.length() > 1 { args[1] } else { "http://localhost:3000" }
  let message = "hello from MoonBit"
  let received : Array[String] = []
  let mut acked = false
  @sio.with_polling(
    url,
    setup=fn(client) {
      println("connected to \{url} as \{client.id()}")
      client.on("chat", fn(args, _ack) {
        let text = match args.get(0) {
          Some(String(s)) => s
          Some(other) => other.stringify()
          None => ""
        }
        println("chat: \{text}")
        received.push(text)
      })
    },
    async fn(client) {
      client.emit_with_ack("chat", args=[String(message)], fn(args) {
        println("acknowledgement: " + @packet.Value::Array(args).stringify())
        acked = true
      })
      // wait for both the acknowledgement and the echoed event, but not forever
      for _ in 0..<50 {
        if acked && received.iter().any(fn(text) { text.contains(message) }) {
          break
        }
        @async.sleep(100)
      }
      let transport = match client.transport() {
        @sio.Websocket => "websocket"
        @sio.Polling => "polling"
      }
      println("transport: " + transport)
      client.disconnect()
    },
  ) catch {
    e => println("connection failed: \{e}")
  }
}
