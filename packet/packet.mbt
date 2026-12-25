///|
/// The type of a Socket.IO packet (protocol revision 5).
#derive(Eq, Debug)
pub(all) enum PacketType {
  Connect
  Disconnect
  Event
  Ack
  ConnectError
  BinaryEvent
  BinaryAck
}

///|
pub fn PacketType::code(self : PacketType) -> Int32 {
  match self {
    Connect => 0
    Disconnect => 1
    Event => 2
    Ack => 3
    ConnectError => 4
    BinaryEvent => 5
    BinaryAck => 6
  }
}

///|
fn packet_type_of_code(c : UInt16) -> PacketType? {
  match c {
    0x30 => Some(Connect)
    0x31 => Some(Disconnect)
    0x32 => Some(Event)
    0x33 => Some(Ack)
    0x34 => Some(ConnectError)
    0x35 => Some(BinaryEvent)
    0x36 => Some(BinaryAck)
    _ => None
  }
}

///|
/// A Socket.IO packet.
///
/// `nsp` is the namespace; the main namespace is `"/"` and is omitted from the
/// encoded form. `data` is the payload, and `id` is the acknowledgement id.
/// For `BinaryEvent` and `BinaryAck` packets the binary values inside `data`
/// are the attachments; `attachments` is only set by the decoder while the
/// attachments of a binary packet have not been received yet.
#derive(Debug)
pub(all) struct Packet {
  kind : PacketType
  nsp : String
  data : Value?
  id : Int64?
  attachments : Int32?
}

///|
pub fn Packet::new(
  kind : PacketType,
  nsp~ : String = "/",
  data~ : Value? = None,
  id~ : Int64? = None,
) -> Packet {
  { kind, nsp, data, id, attachments: None, }
}

///|
/// Raised when an encoded Socket.IO packet is invalid.
#derive(Eq, Debug)
pub suberror DecodeError {
  DecodeError(String)
}

///|
/// Event names that have a special meaning and must not be used.
let reserved_events : Array[String] = [
  "connect", "connect_error", "disconnect", "disconnecting", "newListener", "removeListener",
]

///|
/// Parses a non-empty string of decimal digits, saturating on overflow.
fn parse_digits64(s : String) -> Int64 {
  let mut n = 0L
  for c in s {
    if n < 922337203685477580L {
      n = n * 10L + (c.to_int() - '0'.to_int()).to_int64()
    }
  }
  n
}

///|
fn parse_digits(s : String) -> Int32 {
  let mut n = 0
  for c in s {
    if n < 214748364 {
      n = n * 10 + (c.to_int() - '0'.to_int())
    } else {
      n = 2147483647
    }
  }
  n
}

///|
fn is_digit(c : UInt16) -> Bool {
  c >= 0x30 && c <= 0x39
}

///|
/// Checks whether a decoded payload is valid for the packet type, following
/// the rules of the default parser.
fn payload_valid(kind : PacketType, payload : Value) -> Bool {
  match kind {
    Connect => payload.is_object()
    Disconnect => false
    ConnectError =>
      match payload {
        String(_) | Object(_) => true
        _ => false
      }
    Event | BinaryEvent =>
      match payload {
        Array(items) if items.length() > 0 =>
          match items[0] {
            Number(_, ..) => true
            String(name) => !reserved_events.contains(name)
            _ => false
          }
        _ => false
      }
    Ack | BinaryAck =>
      match payload {
        Array(_) => true
        _ => false
      }
  }
}

///|
/// Decodes the text header of a Socket.IO packet.
///
/// A namespace omitted from the encoding is decoded as the main namespace
/// `"/"`. For binary packets the returned packet still holds placeholders and
/// its `attachments` field gives the number of binary frames that follow.
pub fn decode_string(text : String) -> Packet raise DecodeError {
  if text.length() == 0 {
    raise DecodeError("empty packet")
  }
  let kind = match packet_type_of_code(text[0]) {
    Some(k) => k
    None => raise DecodeError("unknown packet type")
  }
  // `pos` is the index of the next character to read.
  let mut pos = 1
  let mut attachments : Int32? = None
  if kind is BinaryEvent || kind is BinaryAck {
    let start = pos
    while pos < text.length() && text[pos] != 0x2d {
      pos = pos + 1
    }
    if pos >= text.length() || pos == start {
      raise DecodeError("illegal attachments")
    }
    let count = text[start:pos].to_owned()
    for c in count {
      if !(c >= '0' && c <= '9') {
        raise DecodeError("illegal attachments")
      }
    }
    let n = parse_digits(count)
    if n < 1 {
      raise DecodeError("illegal attachments")
    }
    attachments = Some(n)
    pos = pos + 1 // skip '-'
  }
  // namespace
  let mut nsp = "/"
  if pos < text.length() && text[pos] == 0x2f {
    let start = pos
    while pos < text.length() && text[pos] != 0x2c {
      pos = pos + 1
    }
    nsp = text[start:pos].to_owned()
    if pos < text.length() {
      pos = pos + 1 // skip ','
    }
  }
  // acknowledgement id
  let mut id : Int64? = None
  if pos < text.length() && is_digit(text[pos]) {
    let start = pos
    while pos < text.length() && is_digit(text[pos]) {
      pos = pos + 1
    }
    id = Some(parse_digits64(text[start:pos].to_owned()))
  }
  let i = pos
  let mut data : Value? = None
  if i < text.length() {
    match Value::parse(text[i:].to_owned()) {
      Some(payload) =>
        if payload_valid(kind, payload) {
          data = Some(payload)
        } else {
          raise DecodeError("invalid payload")
        }
      None => raise DecodeError("invalid payload")
    }
    // payload is mandatory for EVENT, ACK and CONNECT_ERROR packets
  } else if kind is Event ||
    kind is Ack ||
    kind is ConnectError ||
    kind is BinaryEvent ||
    kind is BinaryAck {
    raise DecodeError("invalid payload")
  }
  { kind, nsp, data, id, attachments, }
}

///|
/// One element of an encoded Socket.IO packet: the text header or one binary
/// attachment.
#derive(Eq, Debug)
pub(all) enum Encoded {
  Text(String)
  Binary(Bytes)
}

///|
fn placeholder(num : Int32) -> Value {
  let fields : Map[String, Value] = Map([])
  fields["_placeholder"] = Bool(true)
  fields["num"] = Value::number(num.to_double())
  Object(fields)
}

///|
fn deconstruct(value : Value, buffers : Array[Bytes]) -> Value {
  match value {
    Binary(bytes) => {
      let p = placeholder(buffers.length())
      buffers.push(bytes)
      p
    }
    Array(items) => Array(items.map(fn(v) { deconstruct(v, buffers) }))
    Object(fields) => {
      let out : Map[String, Value] = Map([])
      for k, v in fields {
        out[k] = deconstruct(v, buffers)
      }
      Object(out)
    }
    _ => value
  }
}

///|
/// Encodes a packet into its text header followed by its binary attachments.
///
/// `Event` and `Ack` packets whose payload contains binary data are encoded
/// as `BinaryEvent` and `BinaryAck`. The main namespace `"/"` is omitted.
pub fn encode(packet : Packet) -> Array[Encoded] {
  let mut kind = packet.kind
  let mut data = packet.data
  let buffers : Array[Bytes] = []
  if (kind is Event || kind is Ack) &&
    (match data {
      Some(d) => d.has_binary()
      None => false
    }) {
    kind = if kind is Event { BinaryEvent } else { BinaryAck }
  }
  let mut attachments = 0
  if kind is BinaryEvent || kind is BinaryAck {
    match data {
      Some(d) => {
        data = Some(deconstruct(d, buffers))
        attachments = buffers.length()
      }
      None => ()
    }
    if attachments == 0 {
      kind = if kind is BinaryEvent { Event } else { Ack }
    }
  }
  let sb = StringBuilder()
  sb.write_string(kind.code().to_string())
  if kind is BinaryEvent || kind is BinaryAck {
    sb.write_string(attachments.to_string())
    sb.write_char('-')
  }
  if packet.nsp != "/" {
    sb.write_string(packet.nsp)
    sb.write_char(',')
  }
  match packet.id {
    Some(id) => sb.write_string(id.to_string())
    None => ()
  }
  match data {
    Some(d) => sb.write_string(d.stringify())
    None => ()
  }
  let out : Array[Encoded] = [Text(sb.to_string())]
  for b in buffers {
    out.push(Binary(b))
  }
  out
}

///|
/// Returns the text header of an encoded packet.
pub fn encode_header(packet : Packet) -> String {
  match encode(packet)[0] {
    Text(s) => s
    Binary(_) => ""
  }
}
