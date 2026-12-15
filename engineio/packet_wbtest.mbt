///|
test "polling payload with text and base64 binary" {
  let packets = decode_polling_payload("4hello\u001ebAQIDBA==")
  inspect(packets.length(), content="2")
  assert_true(packets[0] == Packet::text("hello"))
  assert_true(packets[1] == Packet::binary(b"\x01\x02\x03\x04"))
  inspect(
    encode_polling_payload([
      Packet::text("hello"),
      Packet::binary(b"\x01\x02\x03\x04"),
    ]),
    content="4hello\u001ebAQIDBA==",
  )
  inspect(
    encode_polling_payload([Packet::text("test1"), Packet::text("test2")]),
    content="4test1\u001e4test2",
  )
}

///|
test "websocket frames" {
  assert_true(
    encode_websocket_packet(Packet::text("hello")) == TextFrame("4hello"),
  )
  assert_true(
    encode_websocket_packet(Packet::binary(b"\x01\x02")) ==
    BinaryFrame(b"\x01\x02"),
  )
  assert_true(
    decode_websocket_frame(BinaryFrame(b"\x01\x02")) ==
    Packet::binary(b"\x01\x02"),
  )
  assert_true(
    decode_websocket_frame(TextFrame("2probe")) ==
    Packet::new(Ping, data=Text("probe")),
  )
  inspect(encode_polling_packet(Packet::new(Noop)), content="6")
  inspect(encode_polling_packet(Packet::new(Ping)), content="2")
}

///|
test "invalid engine.io packets are rejected" {
  for bad in ["abc", "", "7", "b!!!", "4a\u001e"] {
    let mut rejected = false
    try decode_polling_payload(bad) |> ignore catch {
      _ => rejected = true
    }
    if !rejected {
      fail("should reject")
    }
  }
  let mut rejected = false
  try decode_websocket_frame(TextFrame("abc")) |> ignore catch {
    _ => rejected = true
  }
  assert_true(rejected)
}
