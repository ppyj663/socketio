///|
fn is_rejected(text : String) -> Bool {
  (Some(decode_string(text)) catch { _ => None }) is None
}

///|
test "reserved event names are rejected, numeric event names are accepted" {
  for
    name in [
      "connect", "connect_error", "disconnect", "disconnecting", "newListener", "removeListener",
    ] {
    assert_true(is_rejected("2[\"" + name + "\"]"))
    assert_true(
      is_rejected("51-[\"" + name + "\",{\"_placeholder\":true,\"num\":0}]"),
    )
  }
  // names that merely contain a reserved word are ordinary events
  assert_false(is_rejected("2[\"connect2\"]"))
  assert_false(is_rejected("2[\"disconnecting \"]"))
  let numeric = decode_string("2[1,\"x\"]")
  assert_true(numeric.kind is Event)
  match numeric.data {
    Some(Array([Number(n, ..), String("x")])) => inspect(n, content="1")
    _ => fail("numeric event name should be kept")
  }
}

///|
test "event names that are not strings or numbers are rejected" {
  for
    bad in [
      "2[true]", "2[null]", "2[{\"a\":1}]", "2[[\"a\"]]", "2[\"a\"", "2[\"a\",]",
    ] {
    if !is_rejected(bad) {
      fail("should reject \{bad}")
    }
  }
}

///|
test "payload types of CONNECT, DISCONNECT, ACK and CONNECT_ERROR are checked" {
  // CONNECT carries an object or nothing
  assert_false(is_rejected("0"))
  assert_false(is_rejected("0{\"token\":\"abc\"}"))
  for bad in ["0[]", "0\"x\"", "0null", "0{\"a\":"] {
    if !is_rejected(bad) {
      fail("should reject \{bad}")
    }
  }
  // DISCONNECT carries nothing
  assert_false(is_rejected("1"))
  assert_false(is_rejected("1/admin,"))
  for bad in ["1[]", "1\"x\"", "1{\"a\":1}"] {
    if !is_rejected(bad) {
      fail("should reject \{bad}")
    }
  }
  // ACK carries an array, which may be empty
  assert_false(is_rejected("3[]"))
  inspect(encode_header(decode_string("312[]")), content="312[]")
  for bad in ["3{}", "3\"x\"", "3null", "361-"] {
    if !is_rejected(bad) {
      fail("should reject \{bad}")
    }
  }
  // CONNECT_ERROR carries a string or an object
  inspect(
    encode_header(decode_string("4\"Not authorized\"")),
    content="4\"Not authorized\"",
  )
  assert_false(is_rejected("4/admin,{\"message\":\"Invalid namespace\"}"))
  for bad in ["4", "4/admin,", "4[]", "4null", "4true"] {
    if !is_rejected(bad) {
      fail("should reject \{bad}")
    }
  }
}

///|
test "binary attachment counts must be positive integers" {
  for
    bad in [
      "50-[\"a\"]", "5-[\"a\"]", "5a-[\"a\"]", "51", "51-[\"a\"", "5 1-[\"a\"]",
      "5-1-[\"a\"]",
    ] {
    if !is_rejected(bad) {
      fail("should reject \{bad}")
    }
  }
  let p = decode_string("52-/admin,7[\"a\",{\"_placeholder\":true,\"num\":0}]")
  debug_inspect(p.attachments, content="Some(2)")
  inspect(p.nsp, content="/admin")
  debug_inspect(p.id, content="Some(7)")
}

///|
test "decoder limits the number of attachments per packet" {
  let header = "51-[\"a\",{\"_placeholder\":true,\"num\":0}]"
  let strict = Decoder::new(max_attachments=0)
  let mut failed = false
  try strict.add_text(header) |> ignore catch {
    _ => failed = true
  }
  assert_true(failed)
  // exactly the limit is allowed
  let exact = Decoder::new(max_attachments=1)
  assert_true(exact.add_text(header) is None)
  assert_true(exact.add_binary(b"\x01") is Some(_))
  // the default limit is 10
  let eleven = "511-[\"a\",{\"_placeholder\":true,\"num\":0}]"
  let default_decoder = Decoder::new()
  let mut too_many = false
  try default_decoder.add_text(eleven) |> ignore catch {
    _ => too_many = true
  }
  assert_true(too_many)
  let ten = Decoder::new(max_attachments=11)
  assert_true(ten.add_text(eleven) is None)
}

///|
test "attachments are reassembled in placeholder order and nested values" {
  let dec = Decoder::new()
  assert_true(
    dec.add_text(
      "52-[\"upload\",{\"file\":{\"_placeholder\":true,\"num\":1}},[{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]]",
    )
    is None,
  )
  assert_true(dec.is_reconstructing())
  assert_true(dec.add_binary(b"\xaa") is None)
  assert_true(dec.is_reconstructing())
  let p = dec.add_binary(b"\xbb\xcc").unwrap()
  assert_false(dec.is_reconstructing())
  match p.data {
    Some(
      Array(
        [String("upload"), Object(file), Array([Binary(first), Binary(second)])],
      ),
    ) => {
      match file.get("file") {
        Some(Binary(b)) => assert_true(b == b"\xbb\xcc")
        _ => fail("nested placeholder not reconstructed")
      }
      assert_true(first == b"\xaa")
      assert_true(second == b"\xbb\xcc")
    }
    _ => fail("unexpected payload shape")
  }
  // the decoder can be reused for the next packet
  let next = dec.add_text("2[\"after\"]").unwrap()
  inspect(encode_header(next), content="2[\"after\"]")
}

///|
test "namespaces are read up to the comma and acknowledgement ids follow" {
  let p = decode_string("2/admin/sub,42[\"a\"]")
  inspect(p.nsp, content="/admin/sub")
  debug_inspect(p.id, content="Some(42)")
  // without a comma, the rest of the packet is the namespace, so an EVENT
  // without payload is invalid
  assert_true(is_rejected("2/admin[\"a\"]"))
  // CONNECT without payload may omit the comma
  inspect(decode_string("0/admin/sub").nsp, content="/admin/sub")
  // a packet type followed only by an id has no payload
  assert_true(is_rejected("212"))
  assert_false(is_rejected("012"))
}

///|
test "alternative valid encodings: explicit slash, no-comma nsp, ack id 0" {
  // explicit main namespace "/" with or without trailing comma
  let explicit_connect = decode_string("0/")
  assert_true(explicit_connect.kind is Connect)
  inspect(explicit_connect.nsp, content="/")
  let explicit_connect_comma = decode_string("0/,")
  inspect(explicit_connect_comma.nsp, content="/")
  let explicit_disconnect = decode_string("1/")
  assert_true(explicit_disconnect.kind is Disconnect)
  inspect(explicit_disconnect.nsp, content="/")
  // custom namespace without trailing comma
  let custom_disc = decode_string("1/admin")
  assert_true(custom_disc.kind is Disconnect)
  inspect(custom_disc.nsp, content="/admin")
  // acknowledgement id 0 on event, ack, binary event, binary ack
  let ev0 = decode_string("20[\"hi\"]")
  debug_inspect(ev0.id, content="Some(0)")
  inspect(encode_header(ev0), content="20[\"hi\"]")
  let ack0 = decode_string("30[\"ok\"]")
  debug_inspect(ack0.id, content="Some(0)")
  inspect(encode_header(ack0), content="30[\"ok\"]")
  let nsp_ev0 = decode_string("2/admin,0[\"hi\"]")
  inspect(nsp_ev0.nsp, content="/admin")
  debug_inspect(nsp_ev0.id, content="Some(0)")
  let bin_ev0 = decode_string("51-0[\"hi\",{\"_placeholder\":true,\"num\":0}]")
  debug_inspect(bin_ev0.id, content="Some(0)")
  debug_inspect(bin_ev0.attachments, content="Some(1)")
  let bin_ack0 = decode_string("61-/admin,0[{\"_placeholder\":true,\"num\":0}]")
  inspect(bin_ack0.nsp, content="/admin")
  debug_inspect(bin_ack0.id, content="Some(0)")
}

///|
test "strict parser boundaries: fractional attachments, spaces before ack id, bad placeholders" {
  // fractional attachment count and spaces between type and ack id are rejected
  for
    bad in [
      "51.0-[\"a\",{\"_placeholder\":true,\"num\":0}]", "61.0-[{\"_placeholder\":true,\"num\":0}]",
      "2 1[\"a\"]", "3 0[]", "2/admin, 1[\"a\"]", "2-1[\"a\"]",
    ] {
    if !is_rejected(bad) {
      fail("should reject \{bad}")
    }
  }
  // negative and fractional placeholder num are rejected during reconstruction
  for
    header in [
      "51-[\"a\",{\"_placeholder\":true,\"num\":-1}]", "51-[\"a\",{\"_placeholder\":true,\"num\":0.5}]",
      "51-[\"a\",{\"_placeholder\":true,\"num\":\"0\"}]",
    ] {
    let dec = Decoder::new()
    assert_true(dec.add_text(header) is None)
    let res = Ok(dec.add_binary(b"\x01")) catch { e => Err(e) }
    assert_true(res is Err(_))
  }
}

///|
test "encoding BinaryEvent or BinaryAck without binary data downgrades cleanly" {
  let ev = Packet::new(BinaryEvent, data=Some(Array([String("plain")])))
  let ev_header = encode_header(ev)
  inspect(ev_header, content="2[\"plain\"]")
  assert_true(decode_string(ev_header).kind is Event)
  let ack = Packet::new(
    BinaryAck,
    data=Some(Array([String("ok")])),
    id=Some(5L),
  )
  let ack_header = encode_header(ack)
  inspect(ack_header, content="35[\"ok\"]")
  assert_true(decode_string(ack_header).kind is Ack)
}

///|
test "Value ergonomic accessors work on all variants" {
  let obj = Value::Object(
    Map([
      ("name", String("alice")),
      ("score", Value::number(99.5)),
      ("active", Bool(true)),
      ("raw", Binary(b"\xde\xad")),
      ("tags", Array([String("v5")])),
    ]),
  )
  inspect(obj.get("name").bind(Value::as_string).unwrap_or(""), content="alice")
  debug_inspect(obj.get("score").bind(Value::as_number), content="Some(99.5)")
  debug_inspect(obj.get("active").bind(Value::as_bool), content="Some(true)")
  assert_true(obj.get("raw").bind(Value::as_bytes) == Some(b"\xde\xad"))
  inspect(
    obj.get("tags").bind(Value::as_array).unwrap_or([]).length(),
    content="1",
  )
  assert_true(obj.as_object() is Some(_))
  assert_true(obj.get("missing") is None)
  assert_true(Value::Null.as_string() is None)
  assert_true(Value::Null.get("x") is None)
}
