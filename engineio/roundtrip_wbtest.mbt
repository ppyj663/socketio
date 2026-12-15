///|
test "every engine.io packet type round-trips on both transports" {
  let packets = [
    Packet::new(Open),
    Packet::new(Close),
    Packet::new(Ping),
    Packet::new(Pong),
    Packet::new(Upgrade),
    Packet::new(Noop),
    Packet::text("hello"),
    Packet::new(Ping, data=Text("probe")),
  ]
  for p in packets {
    let polling = encode_polling_packet(p)
    assert_true(decode_text_packet(polling) == p)
    match encode_websocket_packet(p) {
      TextFrame(text) =>
        assert_true(decode_websocket_frame(TextFrame(text)) == p)
      BinaryFrame(_) => fail("expected a text frame")
    }
  }
  let bin = Packet::binary(b"\x00\xff\x10")
  assert_true(decode_text_packet(encode_polling_packet(bin)) == bin)
  inspect(encode_polling_packet(bin), content="bAP8Q")
}

///|
test "empty and malformed polling payloads are rejected" {
  for bad in ["", "bA", "4ok\u001e", "\u001e4ok", "4ok\u001e9", "b@@@@"] {
    let mut failed = false
    try decode_polling_payload(bad) |> ignore catch {
      _ => failed = true
    }
    if !failed {
      fail("should reject \{bad}")
    }
  }
  // an empty text message is valid, and so is an empty base64 binary message
  assert_true(decode_text_packet("b") == Packet::binary(Bytes::from_array([])))
  assert_true(decode_text_packet("4") == Packet::new(Message))
  // binary polling packets keep bytes that are not valid UTF-8
  assert_true(decode_text_packet("b/w==") == Packet::binary(b"\xff"))
}
