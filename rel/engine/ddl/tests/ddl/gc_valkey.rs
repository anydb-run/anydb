//! Active Valkey key-layout checks retained after Valkey GC task removal.

use anydb_base::OrgId;
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_gen_range, valkey_meta_key};

#[test]
fn valkey_meta_keys_stay_inside_their_generation_range() {
  let org = OrgId::new(1);
  let head = ValkeyDbHead::new(org, 0, VALKEY_SPACE_IDENTITY, 2);
  let key = valkey_meta_key(head, [7; 8], b"field");
  let (start, end) = valkey_gen_range(org.get(), 0);
  assert!(key >= start && key < end);
  let (other_start, _) = valkey_gen_range(org.get(), 1);
  assert!(end <= other_start);
}
