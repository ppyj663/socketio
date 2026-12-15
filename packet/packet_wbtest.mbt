///|
fn header(p : Packet) -> String {
  encode_header(p)
}

///|
test "main namespace CONNECT is encoded as 0 and decoded back to /" {
  let p = Packet::new(Connect)
  inspect(header(p), content="0")
  let d = decode_string("0")
  inspect(d.nsp, content="/")
  assert_true(d.kind is Connect)
}

///|
test "custom namespace CONNECT" {
  let d = decode_string("0/admin,")
  inspect(d.nsp, content="/admin")
  let e = decode_string("0/admin,{\"sid\":\"oSO0OpakMV_3jnilAAAA\"}")
  inspect(e.nsp, content="/admin")
  inspect(header(e), content="0/admin,{\"sid\":\"oSO0OpakMV_3jnilAAAA\"}")
}

///|
test "namespace without trailing comma" {
  let d = decode_string("0/random")
  inspect(d.nsp, content="/random")
}

///|
test "event and ack encodings" {
  inspect(header(decode_string("2[\"foo\"]")), content="2[\"foo\"]")
  inspect(header(decode_string("212[\"foo\"]")), content="212[\"foo\"]")
  let a = decode_string("3/admin,13[\"bar\"]")
  inspect(a.nsp, content="/admin")
  debug_inspect(a.id, content="Some(13)")
  inspect(header(a), content="3/admin,13[\"bar\"]")
  inspect(header(decode_string("1")), content="1")
  inspect(header(decode_string("1/admin,")), content="1/admin,")
  inspect(
    header(decode_string("4{\"message\":\"Not authorized\"}")),
    content="4{\"message\":\"Not authorized\"}",
  )
}

///|
test "binary event reconstruction" {
  let dec = Decoder::new()
  assert_true(
    dec.add_text("51-[\"baz\",{\"_placeholder\":true,\"num\":0}]") is None,
  )
  let p = dec.add_binary(b"\x01\x02\x03\x04").unwrap()
  assert_true(p.kind is Event)
  let enc = encode(p)
  inspect(enc.length(), content="2")
  match enc[0] {
    Text(s) =>
      inspect(s, content="51-[\"baz\",{\"_placeholder\":true,\"num\":0}]")
    Binary(_) => fail("expected text header")
  }
}

///|
test "binary ack with namespace and id" {
  let dec = Decoder::new()
  assert_true(
    dec.add_text("61-/admin,1[{\"_placeholder\":true,\"num\":0}]") is None,
  )
  let p = dec.add_binary(b"\x01").unwrap()
  assert_true(p.kind is Ack)
  inspect(p.nsp, content="/admin")
  debug_inspect(p.id, content="Some(1)")
}

///|
test "rejects unknown type, bad payload, bad ack" {
  for
    bad in [
      "7", "abc", "2{}", "2", "2[]", "1{}", "0[]", "3", "51-[", "51", "50-[",
    ] {
    let mut rejected = false
    try decode_string(bad) |> ignore catch {
      _ => rejected = true
    }
    if !rejected {
      fail("should reject \{bad}")
    }
  }
}

///|
test "placeholder out of range is rejected" {
  let dec = Decoder::new()
  assert_true(
    dec.add_text("51-[\"baz\",{\"_placeholder\":true,\"num\":3}]") is None,
  )
  let r = Ok(dec.add_binary(b"\x01")) catch { e => Err(e) }
  assert_true(r is Err(_))
}

///|
test "binary attachment count mismatch" {
  let dec = Decoder::new()
  assert_true(
    dec.add_text(
      "52-[\"m\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
    )
    is None,
  )
  assert_true(dec.add_binary(b"\x01") is None)
  // a text packet while attachments are pending is an error
  let mut failed = false
  try dec.add_text("2[\"x\"]") |> ignore catch {
    _ => failed = true
  }
  assert_true(failed)
  let dec2 = Decoder::new()
  let mut failed2 = false
  try dec2.add_binary(b"\x01") |> ignore catch {
    _ => failed2 = true
  }
  assert_true(failed2)
}
