///|
/// The type of an Engine.IO packet (protocol revision 4).
#derive(Eq, Debug)
pub(all) enum PacketType {
  Open
  Close
  Ping
  Pong
  Message
  Upgrade
  Noop
}

///|
/// The payload carried by an Engine.IO packet.
#derive(Eq, Debug)
pub(all) enum Payload {
  Empty
  Text(String)
  Binary(Bytes)
}

///|
/// An Engine.IO packet: a type and an optional payload.
#derive(Eq, Debug)
pub(all) struct Packet {
  kind : PacketType
  data : Payload
}

///|
/// Raised when an encoded Engine.IO packet cannot be decoded.
#derive(Eq, Debug)
pub suberror DecodeError {
  DecodeError(String)
}

///|
pub fn Packet::new(kind : PacketType, data~ : Payload = Empty) -> Packet {
  { kind, data, }
}

///|
/// A `message` packet with a text payload.
pub fn Packet::text(data : String) -> Packet {
  { kind: Message, data: Text(data), }
}

///|
/// A `message` packet with a binary payload.
pub fn Packet::binary(data : Bytes) -> Packet {
  { kind: Message, data: Binary(data), }
}

///|
pub fn PacketType::code(self : PacketType) -> Char {
  match self {
    Open => '0'
    Close => '1'
    Ping => '2'
    Pong => '3'
    Message => '4'
    Upgrade => '5'
    Noop => '6'
  }
}

///|
fn packet_type_of_code(c : UInt16) -> PacketType? {
  match c {
    0x30 => Some(Open)
    0x31 => Some(Close)
    0x32 => Some(Ping)
    0x33 => Some(Pong)
    0x34 => Some(Message)
    0x35 => Some(Upgrade)
    0x36 => Some(Noop)
    _ => None
  }
}

///|
/// One encoded Engine.IO packet, as carried by a single WebSocket frame or as
/// one element of an HTTP long-polling payload.
#derive(Eq, Debug)
pub(all) enum Frame {
  TextFrame(String)
  BinaryFrame(Bytes)
}

///|
/// Encodes a packet for the HTTP long-polling transport. Binary payloads are
/// base64-encoded and prefixed with `b`.
pub fn encode_polling_packet(packet : Packet) -> String {
  match packet.data {
    Binary(bytes) => "b" + @base64.encode(bytes)
    Text(text) => packet.kind.code().to_string() + text
    Empty => packet.kind.code().to_string()
  }
}

///|
/// Encodes several packets as one HTTP long-polling payload.
pub fn encode_polling_payload(packets : Array[Packet]) -> String {
  let parts : Array[String] = []
  for packet in packets {
    parts.push(encode_polling_packet(packet))
  }
  parts.join("\u001e")
}

///|
/// Encodes a packet for the WebSocket transport. Binary payloads are sent as
/// is in a binary frame.
pub fn encode_websocket_packet(packet : Packet) -> Frame {
  match packet.data {
    Binary(bytes) => BinaryFrame(bytes)
    Text(text) => TextFrame(packet.kind.code().to_string() + text)
    Empty => TextFrame(packet.kind.code().to_string())
  }
}

///|
/// Decodes one packet encoded as text: either a `b`-prefixed base64 binary
/// message (HTTP long-polling) or `<type>[<data>]`.
pub fn decode_text_packet(text : String) -> Packet raise DecodeError {
  if text.length() == 0 {
    raise DecodeError("empty packet")
  }
  let first = text[0]
  if first == 0x62 {
    let encoded = text[1:].to_owned()
    let bytes = @base64.decode(encoded) catch {
      _ => raise DecodeError("invalid base64 payload")
    }
    return { kind: Message, data: Binary(bytes), }
  }
  match packet_type_of_code(first) {
    None => raise DecodeError("unknown packet type")
    Some(kind) =>
      if text.length() == 1 {
        { kind, data: Empty, }
      } else {
        { kind, data: Text(text[1:].to_owned()), }
      }
  }
}

///|
/// Decodes an HTTP long-polling payload, which may contain several packets
/// separated by the record separator.
pub fn decode_polling_payload(
  payload : String,
) -> Array[Packet] raise DecodeError {
  let packets : Array[Packet] = []
  for segment in payload.split("\u001e") {
    packets.push(decode_text_packet(segment.to_owned()))
  }
  packets
}

///|
/// Decodes a WebSocket frame. A binary frame is a binary `message` packet.
pub fn decode_websocket_frame(frame : Frame) -> Packet raise DecodeError {
  match frame {
    BinaryFrame(bytes) => { kind: Message, data: Binary(bytes), }
    TextFrame(text) => decode_text_packet(text)
  }
}
