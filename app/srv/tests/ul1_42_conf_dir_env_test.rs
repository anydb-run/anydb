//! Isolated env-var fail-closed tests for `ANYDB_CONF_DIR` (`VarError::NotUnicode`).

#[cfg(unix)]
mod unix_env_tests {
  use std::{
    env,
    error::Error as StdError,
    ffi::{OsStr, OsString},
    os::unix::ffi::OsStrExt,
  };

  use anydb_srv::{
    config::{configure_cmd, load_conf_dir, resolve_conf_dir, resolve_conf_dir_from_args},
    error::Error,
    reload::ConfReloadGuard,
    role::CompiledRoleMask,
  };
  use clap_args::clap::Command;

  struct ConfDirEnvGuard(Option<OsString>);

  impl ConfDirEnvGuard {
    fn capture() -> Self {
      Self(env::var_os("ANYDB_CONF_DIR"))
    }
  }

  impl Drop for ConfDirEnvGuard {
    fn drop(&mut self) {
      // SAFETY: this binary runs a single sequential test touching `ANYDB_CONF_DIR`.
      unsafe {
        match self.0.take() {
          Some(val) => env::set_var("ANYDB_CONF_DIR", val),
          None => env::remove_var("ANYDB_CONF_DIR"),
        }
      }
    }
  }

  #[test]
  fn non_unicode_anydb_conf_dir_fails_closed_across_resolvers() -> Result<(), Box<dyn StdError>> {
    let _guard = ConfDirEnvGuard::capture();
    let bad_val = OsStr::from_bytes(b"/etc/anydb-\xff-bad");
    // SAFETY: single-test integration binary; restored by `ConfDirEnvGuard` on drop.
    unsafe {
      env::set_var("ANYDB_CONF_DIR", bad_val);
    }

    let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
    let res_err = resolve_conf_dir(&matches)
      .err()
      .ok_or("resolve_conf_dir must reject non-UTF-8 ANYDB_CONF_DIR")?;
    assert!(matches!(res_err, Error::Invalid(ref msg) if msg.contains("ANYDB_CONF_DIR")));

    let load_err = load_conf_dir(&matches)
      .err()
      .ok_or("load_conf_dir must reject non-UTF-8 ANYDB_CONF_DIR")?;
    assert!(matches!(load_err, Error::Invalid(ref msg) if msg.contains("ANYDB_CONF_DIR")));

    let args_err = resolve_conf_dir_from_args(&[])
      .err()
      .ok_or("resolve_conf_dir_from_args must reject non-UTF-8 ANYDB_CONF_DIR")?;
    assert!(matches!(args_err, Error::Invalid(ref msg) if msg.contains("ANYDB_CONF_DIR")));

    let guard_err = ConfReloadGuard::capture_from_args(&[], CompiledRoleMask::current())
      .err()
      .ok_or("ConfReloadGuard::capture_from_args must reject non-UTF-8 ANYDB_CONF_DIR")?;
    assert!(matches!(guard_err, Error::Invalid(ref msg) if msg.contains("ANYDB_CONF_DIR")));
    Ok(())
  }
}
