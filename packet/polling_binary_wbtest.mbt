///|
/// Encodes a Socket.IO packet the way it travels over HTTP long-polling:
/// the text header becomes an Engine.IO text message, each attachment a
/// base64 `b` packet, joined by the record separator.
fn polling_wire(p : Packet) -> String {
  let frames : Array[@engineio.Packet] = []
  for item in encode(p) {
    match item {
      Text(s) => frames.push(@engineio.Packet::text(s))
      Binary(b) => frames.push(@engineio.Packet::binary(b))
    }
  }
  @engineio.encode_polling_payload(frames)
}

///|
test "binary event over polling uses base64 attachments separated by 0x1e" {
  let p = Packet::new(
    Event,
    data=Some(Array([String("message"), Binary(b"\x01\x02\x03")])),
  )
  inspect(
    polling_wire(p),
    content="451-[\"message\",{\"_placeholder\":true,\"num\":0}]\u001ebAQID",
  )
}

///|
test "binary event over websocket uses raw binary frames" {
  let p = Packet::new(
    Event,
    data=Some(Array([String("message"), Binary(b"\x01\x02\x03")])),
  )
  let encoded = encode(p)
  inspect(encoded.length(), content="2")
  match encoded[0] {
    Text(s) =>
      assert_true(
        @engineio.encode_websocket_packet(@engineio.Packet::text(s)) ==
        @engineio.TextFrame(
          "451-[\"message\",{\"_placeholder\":true,\"num\":0}]",
        ),
      )
    Binary(_) => fail("header must be text")
  }
  match encoded[1] {
    Binary(b) =>
      assert_true(
        @engineio.encode_websocket_packet(@engineio.Packet::binary(b)) ==
        @engineio.BinaryFrame(b"\x01\x02\x03"),
      )
    Text(_) => fail("attachment must be binary")
  }
}

///|
test "polling payload decodes back into the same binary event" {
  let wire = "451-[\"message\",{\"_placeholder\":true,\"num\":0}]\u001ebAQID"
  let packets = @engineio.decode_polling_payload(wire)
  let dec = Decoder::new()
  let mut result : Packet? = None
  for p in packets {
    match p.data {
      Text(t) => result = dec.add_text(t)
      Binary(b) => result = dec.add_binary(b)
      Empty => fail("unexpected empty payload")
    }
  }
  let got = result.unwrap()
  assert_true(got.kind is Event)
  match got.data {
    Some(Array([String("message"), Binary(b)])) =>
      assert_true(b == b"\x01\x02\x03")
    _ => fail("unexpected payload")
  }
}

///|
test "namespace omitted on decode means main namespace for every type" {
  for s in ["0", "1", "2[\"a\"]", "3[]", "4{\"message\":\"x\"}", "212[\"a\"]"] {
    inspect(decode_string(s).nsp, content="/")
  }
  // explicit main namespace is accepted as well
  inspect(decode_string("2/,[\"a\"]").nsp, content="/")
}

///|
test "explicit slash namespace and default namespace encode without prefix" {
  inspect(encode_header(Packet::new(Connect, nsp="/")), content="0")
  inspect(encode_header(Packet::new(Connect, nsp="/admin")), content="0/admin,")
  inspect(
    encode_header(Packet::new(Disconnect, nsp="/admin")),
    content="1/admin,",
  )
}
