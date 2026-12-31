use anydb_valkey_proto::{Error, RequestDecoder, Result};

fn main() -> Result<()> {
  let raw = b"GET team:x\r\nGET team:";
  let mut decoder = RequestDecoder::new(raw);
  assert!(decoder.next_request()?.is_some());
  assert!(matches!(decoder.next_request(), Err(Error::Incomplete)));
  assert_eq!(&raw[decoder.position()..], b"GET team:");
  Ok(())
}
