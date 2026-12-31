# pg_output

Zero-copy PostgreSQL `CopyBoth` replication frame and `pgoutput` v1 through v4 logical decoding wire codec.

## Capabilities

- Zero-copy decoding of `CopyBoth` replication frames (`ReplMsg`: `XLogData`, `PrimaryKeepalive`, `StandbyStatusUpdate`, `HotStandbyFeedback`) with round-trip encoding.
- Zero-copy decoding and encoding of `pgoutput` logical decoding messages (`PgOutputMsg`) across `PgOutputVersion::V1` through `PgOutputVersion::V4`, including `Begin`, `Commit`, `Origin`, `Message`, `Type`, `Relation`, `Insert`, `Update`, `Delete`, `Truncate`, v2 streaming (`StreamStart`, `StreamStop`, `StreamCommit`, `StreamAbort`, leading `stream_xid`), v3 two-phase commit (`BeginPrepare`, `Prepare`, `CommitPrepared`, `RollbackPrepared`, `StreamPrepare`), and v4 extended `StreamAbort`.
- Log sequence number formatting and parsing via `PgLsn`, column replica-identity helper `COLUMN_FLAG_PART_OF_KEY` / `PgOutputColumn::is_part_of_key`, and pre-allocation count/length validation returning `Error` without panicking.

## Usage

```rust
use std::str::FromStr;

use pg_output::{
  COLUMN_FLAG_PART_OF_KEY, PgLsn, PgOutputColumn, PgOutputMsg, PgOutputVersion, ReplMsg, Result,
};

fn main() -> Result<()> {
  let lsn = PgLsn::from_str("16/B374D848")?;
  let relation = PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: 16_384,
    nspname: "public",
    relname: "items",
    replica_identity: b'd',
    col_li: vec![PgOutputColumn {
      flag: COLUMN_FLAG_PART_OF_KEY,
      name: "id",
      data_type: 23,
      type_modifier: -1,
    }],
  };

  let mut payload = Vec::new();
  relation.encode(PgOutputVersion::V1, &mut payload)?;

  let frame = ReplMsg::XLogData {
    wal_start: lsn.as_u64(),
    wal_end: lsn.as_u64() + 64,
    send_time: 800_000_000_000_000,
    data: &payload,
  };
  let mut wire = Vec::new();
  frame.encode(&mut wire)?;

  if let ReplMsg::XLogData { data, .. } = ReplMsg::parse(&wire)? {
    let decoded = PgOutputMsg::parse(PgOutputVersion::V1, data)?;
    assert_eq!(decoded, relation);
  }
  Ok(())
}
```
