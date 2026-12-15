///|
let sid_alphabet : String = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

///|
/// Generates a random session id.
fn generate_sid() -> String {
  let sb = StringBuilder()
  for _ in 0..<20 {
    let i = @random.int32(limit=64)
    sb.write_string(sid_alphabet[i:i + 1].to_owned())
  }
  sb.to_string()
}

///|
/// Splits a request target into path and query parameters.
fn split_target(target : String) -> (String, Map[String, String]) {
  let query : Map[String, String] = Map([])
  match target.find("?") {
    None => (target, query)
    Some(idx) => {
      let path = target[:idx].to_owned()
      let rest = target[idx + 1:].to_owned()
      for pair in rest.split("&") {
        let p = pair.to_owned()
        if p.length() == 0 {
          continue
        }
        match p.find("=") {
          Some(eq) => query[p[:eq].to_owned()] = p[eq + 1:].to_owned()
          None => query[p] = ""
        }
      }
      (path, query)
    }
  }
}
