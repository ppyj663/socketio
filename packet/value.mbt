///|
/// A JSON-like value that may also contain binary data.
///
/// Socket.IO event payloads are JSON arrays in which any nested value may be
/// binary (`Bytes`, `ArrayBuffer`, `Blob`... in JavaScript). Binary values are
/// represented by `Binary` here and are extracted into attachments when a
/// packet is encoded.
#derive(Debug)
pub(all) enum Value {
  Null
  Bool(Bool)
  Number(Double, repr~ : String?)
  String(String)
  Array(Array[Value])
  Object(Map[String, Value])
  Binary(Bytes)
}

///|
pub fn Value::number(n : Double) -> Value {
  Number(n, repr=None)
}

///|
/// Converts a parsed JSON value into a `Value`. Binary values never appear in
/// JSON, so the result contains none.
pub fn Value::from_json(json : Json) -> Value {
  match json {
    Null => Null
    True => Bool(true)
    False => Bool(false)
    Number(n, repr~) => Number(n, repr~)
    String(s) => String(s)
    Array(items) => Array(items.map(Value::from_json))
    Object(fields) => {
      let out : Map[String, Value] = Map([])
      for k, v in fields {
        out[k] = Value::from_json(v)
      }
      Object(out)
    }
  }
}

///|
/// Converts a `Value` without binary data into JSON. Binary values are
/// converted to `null`; encoding extracts them before this is used.
pub fn Value::to_json(self : Value) -> Json {
  match self {
    Null => Json::null()
    Bool(b) => Json::boolean(b)
    Number(n, repr~) =>
      match repr {
        Some(r) => Json::number(n, repr=r)
        None => Json::number(n)
      }
    String(s) => Json::string(s)
    Binary(_) => Json::null()
    Array(items) => Json::array(items.map(Value::to_json))
    Object(fields) => {
      let out : Map[String, Json] = Map([])
      for k, v in fields {
        out[k] = v.to_json()
      }
      Json::object(out)
    }
  }
}

///|
/// Serializes the value as compact JSON text.
pub fn Value::stringify(self : Value) -> String {
  self.to_json().stringify()
}

///|
/// Parses JSON text into a `Value`. Returns `None` if the text is not valid
/// JSON.
pub fn Value::parse(text : String) -> Value? {
  match
    (Some(@json.parse(text, preserve_number_repr=true)) catch { _ => None }) {
    Some(j) => Some(Value::from_json(j))
    None => None
  }
}

///|
/// Structural equality. Numbers compare by value, except that the textual
/// representation is ignored.
pub fn Value::equal(self : Value, other : Value) -> Bool {
  match (self, other) {
    (Null, Null) => true
    (Bool(a), Bool(b)) => a == b
    (Number(a, ..), Number(b, ..)) => a == b
    (String(a), String(b)) => a == b
    (Binary(a), Binary(b)) => a == b
    (Array(a), Array(b)) => {
      if a.length() != b.length() {
        return false
      }
      for i = 0; i < a.length(); i = i + 1 {
        if !a[i].equal(b[i]) {
          return false
        }
      }
      true
    }
    (Object(a), Object(b)) => {
      if a.length() != b.length() {
        return false
      }
      for k, v in a {
        match b.get(k) {
          Some(w) => if !v.equal(w) { return false }
          None => return false
        }
      }
      true
    }
    _ => false
  }
}

///|
pub impl Eq for Value with fn equal(self, other) {
  self.equal(other)
}

///|
/// Whether the value contains binary data anywhere inside it.
pub fn Value::has_binary(self : Value) -> Bool {
  match self {
    Binary(_) => true
    Array(items) => items.iter().any(Value::has_binary)
    Object(fields) => fields.values().any(Value::has_binary)
    _ => false
  }
}

///|
/// Whether the value is a JSON object (not an array, not null).
pub fn Value::is_object(self : Value) -> Bool {
  match self {
    Object(_) => true
    _ => false
  }
}

///|
/// Returns the string contents if this value is `String`, otherwise `None`.
pub fn Value::as_string(self : Value) -> String? {
  match self {
    String(s) => Some(s)
    _ => None
  }
}

///|
/// Returns the numeric value if this value is `Number`, otherwise `None`.
pub fn Value::as_number(self : Value) -> Double? {
  match self {
    Number(n, ..) => Some(n)
    _ => None
  }
}

///|
/// Returns the boolean value if this value is `Bool`, otherwise `None`.
pub fn Value::as_bool(self : Value) -> Bool? {
  match self {
    Bool(b) => Some(b)
    _ => None
  }
}

///|
/// Returns the binary payload if this value is `Binary`, otherwise `None`.
pub fn Value::as_bytes(self : Value) -> Bytes? {
  match self {
    Binary(b) => Some(b)
    _ => None
  }
}

///|
/// Returns the elements if this value is `Array`, otherwise `None`.
pub fn Value::as_array(self : Value) -> Array[Value]? {
  match self {
    Array(items) => Some(items)
    _ => None
  }
}

///|
/// Returns the field map if this value is `Object`, otherwise `None`.
pub fn Value::as_object(self : Value) -> Map[String, Value]? {
  match self {
    Object(fields) => Some(fields)
    _ => None
  }
}

///|
/// Looks up `key` if this value is `Object`, otherwise returns `None`.
pub fn Value::get(self : Value, key : String) -> Value? {
  match self {
    Object(fields) => fields.get(key)
    _ => None
  }
}
