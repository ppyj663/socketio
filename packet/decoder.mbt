///|
/// A streaming decoder for Socket.IO packets.
///
/// Feed it the text header with `add_text`, then each binary attachment with
/// `add_binary`. A completed packet is returned; `None` means that more
/// attachments are expected. Protocol violations raise `DecodeError`, which
/// the receiver must treat as a reason to close the connection.
pub struct Decoder {
  mut pending : Packet?
  buffers : Array[Bytes]
  max_attachments : Int32
}

///|
pub fn Decoder::new(max_attachments~ : Int32 = 10) -> Decoder {
  { pending: None, buffers: [], max_attachments, }
}

///|
/// Whether the decoder is waiting for binary attachments.
pub fn Decoder::is_reconstructing(self : Decoder) -> Bool {
  self.pending is Some(_)
}

///|
fn is_placeholder(v : Value) -> Int64? {
  match v {
    Object(fields) =>
      match fields.get("_placeholder") {
        Some(Bool(true)) =>
          match fields.get("num") {
            Some(Number(n, ..)) =>
              if n >= 0.0 && n == n.floor() {
                Some(n.to_int64())
              } else {
                Some(-1L)
              }
            _ => Some(-1L)
          }
        _ => None
      }
    _ => None
  }
}

///|
fn reconstruct(
  value : Value,
  buffers : Array[Bytes],
  used : Array[Bool],
) -> Value raise DecodeError {
  match is_placeholder(value) {
    Some(num) => {
      if num < 0L || num >= buffers.length().to_int64() {
        raise DecodeError("illegal attachments")
      }
      used[num.to_int()] = true
      Binary(buffers[num.to_int()])
    }
    None =>
      match value {
        Array(items) => {
          let out : Array[Value] = []
          for item in items {
            out.push(reconstruct(item, buffers, used))
          }
          Array(out)
        }
        Object(fields) => {
          let out : Map[String, Value] = Map([])
          for k, v in fields {
            out[k] = reconstruct(v, buffers, used)
          }
          Object(out)
        }
        _ => value
      }
  }
}

///|
/// Adds a text header. Returns the decoded packet, or `None` if it is a
/// binary packet whose attachments have not arrived yet.
pub fn Decoder::add_text(
  self : Decoder,
  text : String,
) -> Packet? raise DecodeError {
  if self.pending is Some(_) {
    raise DecodeError("got plaintext data when reconstructing a packet")
  }
  let packet = decode_string(text)
  match packet.attachments {
    Some(n) => {
      if n > self.max_attachments {
        raise DecodeError("too many attachments")
      }
      self.pending = Some(packet)
      self.buffers.clear()
      None
    }
    None => Some(packet)
  }
}

///|
/// Adds one binary attachment. Returns the reconstructed packet once all
/// attachments have been received, otherwise `None`.
pub fn Decoder::add_binary(
  self : Decoder,
  bytes : Bytes,
) -> Packet? raise DecodeError {
  let packet = match self.pending {
    Some(p) => p
    None =>
      raise DecodeError("got binary data when not reconstructing a packet")
  }
  self.buffers.push(bytes)
  let expected = packet.attachments.unwrap_or(0)
  if self.buffers.length() < expected {
    return None
  }
  self.pending = None
  let buffers = self.buffers.copy()
  self.buffers.clear()
  let used = Array::make(buffers.length(), false)
  let data = match packet.data {
    Some(d) => Some(reconstruct(d, buffers, used))
    None => None
  }
  let kind = if packet.kind is BinaryEvent { Event } else { Ack }
  Some({ kind, nsp: packet.nsp, data, id: packet.id, attachments: None, })
}
