use std::{
  env,
  fs::DirBuilder,
  os::unix::{fs::DirBuilderExt, net::SocketAddr},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

/// Short root used when the default temporary directory cannot hold a `sockaddr_un`.
const SHORT_ROOT: &str = "/tmp";

/// Reports whether the admin socket in `dir` fits the platform local socket limit.
fn socket_fits(dir: &Path) -> bool {
  SocketAddr::from_pathname(dir.join("admin.sock")).is_ok()
}

/// Make a private directory whose admin socket fits the platform's `sockaddr_un`.
///
/// The name packs the tag, process id, nanosecond nonce and a collision counter.
/// When the full socket path is too long the helper switches to the short `/tmp`
/// prefix and, if needed, to a compact name without the tag. Creation is atomic
/// with `0o700` permissions and a conflict never deletes an existing directory.
pub(crate) fn unique_dir(tag: &str) -> PathBuf {
  let pid = process::id();
  let mut seq = 0_u64;
  loop {
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let names = [
      format!("adb-{tag}-{pid:x}-{nonce:x}-{seq:x}"),
      format!("adb-{pid:x}-{nonce:x}-{seq:x}"),
    ];
    seq = seq.wrapping_add(1);
    for name in names {
      for root in [env::temp_dir(), PathBuf::from(SHORT_ROOT)] {
        let dir = root.join(&name);
        if !socket_fits(&dir) {
          continue;
        }
        if DirBuilder::new().mode(0o700).create(&dir).is_ok() {
          return dir;
        }
      }
    }
  }
}
