use anydb_valkey_repl::{ReplicaCfg, ReplicaClient, Result};

fn main() -> Result<()> {
  let cfg = ReplicaCfg::new("127.0.0.1", 6380, 6379);
  let mut client = ReplicaClient::new(cfg)?;
  assert_eq!(client.start()?, b"*1\r\n$4\r\nPING\r\n");
  assert!(client.feed(b"+PO")?.is_empty());
  assert!(!client.feed(b"NG\r\n")?.is_empty());
  Ok(())
}
