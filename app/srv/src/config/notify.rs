//! Valkey keyspace notification flag canonicalization.

/// Validates and canonicalizes a `notify-keyspace-events` flag string.
///
/// The daemon keeps the configuration as text so the shared config module
/// stays independent of the optional Valkey protocol crate; the exact flag
/// grammar mirrors the server-side parser.
pub(super) fn normalize_notify_flags(raw: &str) -> Option<String> {
  const CLASS_LI: [(u32, char); 11] = [
    (1 << 2, 'g'),
    (1 << 3, '$'),
    (1 << 4, 'l'),
    (1 << 5, 's'),
    (1 << 6, 'h'),
    (1 << 7, 'z'),
    (1 << 8, 'x'),
    (1 << 9, 'e'),
    (1 << 10, 't'),
    (1 << 13, 'd'),
    (1 << 15, 'p'),
  ];
  const ALL: u32 = (1 << 2)
    | (1 << 3)
    | (1 << 4)
    | (1 << 5)
    | (1 << 6)
    | (1 << 7)
    | (1 << 8)
    | (1 << 9)
    | (1 << 10)
    | (1 << 13)
    | (1 << 15);
  const KEYSPACE: u32 = 1 << 0;
  const KEYEVENT: u32 = 1 << 1;
  const KEY_MISS: u32 = 1 << 11;
  const NEW: u32 = 1 << 14;
  let mut flags = 0_u32;
  for byte in raw.bytes() {
    flags |= match byte {
      b'A' => ALL,
      b'g' => 1 << 2,
      b'$' => 1 << 3,
      b'l' => 1 << 4,
      b's' => 1 << 5,
      b'h' => 1 << 6,
      b'z' => 1 << 7,
      b'x' => 1 << 8,
      b'e' => 1 << 9,
      b't' => 1 << 10,
      b'm' => KEY_MISS,
      b'n' => NEW,
      b'd' => 1 << 13,
      b'p' => 1 << 15,
      b'K' => KEYSPACE,
      b'E' => KEYEVENT,
      _ => return None,
    };
  }
  let mut out = String::with_capacity(16);
  if flags & ALL == ALL {
    out.push('A');
  } else {
    for (bit, ch) in CLASS_LI {
      if flags & bit != 0 {
        out.push(ch);
      }
    }
  }
  if flags & NEW != 0 {
    out.push('n');
  }
  if flags & KEYSPACE != 0 {
    out.push('K');
  }
  if flags & KEYEVENT != 0 {
    out.push('E');
  }
  if flags & KEY_MISS != 0 {
    out.push('m');
  }
  Some(out)
}
