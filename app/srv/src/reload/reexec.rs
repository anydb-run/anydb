//! Unpinned reexec helper thread preserving the full process CPU mask.

use std::{
  ffi::OsString,
  io,
  path::PathBuf,
  thread::{self, JoinHandle as ThreadJoinHandle},
};

use hio::topo::probe as probe_topo;
use hio_chan::{
  MTx, mpmc,
  oneshot::{self, OneshotTx},
};
use hio_trait::Topology;
use sd_reload::{Error as ReloadErr, GracefulReload, platform};

use crate::error::{Error, Result as SrvResult};

enum ReexecCmd {
  Exec {
    bin_path: PathBuf,
    arg_li: Vec<OsString>,
    reply: OneshotTx<Result<(), ReloadErr>>,
  },
  ProbeCpuCnt {
    reply: OneshotTx<Result<usize, String>>,
  },
}

/// Cloneable client sending `reexec` requests to the unpinned reload thread.
#[derive(Clone)]
pub struct UnpinnedReexecClient {
  tx: MTx<mpmc::Ring<ReexecCmd>>,
}

impl UnpinnedReexecClient {
  async fn call<T: Send>(
    &self,
    make_cmd: impl FnOnce(OneshotTx<T>) -> ReexecCmd,
  ) -> Result<T, io::Error> {
    let (reply_tx, reply_rx) = oneshot::channel();
    if self.tx.try_send(make_cmd(reply_tx)).is_err() {
      return Err(io::Error::other("unpinned reexec worker is unavailable"));
    }
    reply_rx
      .await
      .map_err(|_| io::Error::other("unpinned reexec worker closed before replying"))
  }

  /// Executes `PlatformReload::reexec` on the unpinned reload thread to preserve full CPU affinity.
  pub async fn reexec(&self, bin_path: PathBuf, arg_li: Vec<OsString>) -> Result<(), ReloadErr> {
    self
      .call(|reply| ReexecCmd::Exec {
        bin_path,
        arg_li,
        reply,
      })
      .await
      .map_err(ReloadErr::Io)?
  }

  /// Queries how many CPUs the unpinned reload thread can see via `PlatTopo::probe`.
  pub async fn probe_allowed_cpu_cnt(&self) -> Result<usize, String> {
    self
      .call(|reply| ReexecCmd::ProbeCpuCnt { reply })
      .await
      .map_err(|err| err.to_string())?
  }
}

/// RAII guard owning the unpinned `anydb-reexec` helper thread spawned before
/// worker cores apply `sched_setaffinity`.
pub struct UnpinnedReexecGuard {
  tx: Option<MTx<mpmc::Ring<ReexecCmd>>>,
  thread: Option<ThreadJoinHandle<()>>,
}

impl UnpinnedReexecGuard {
  /// Spawns the unpinned reload helper thread inheriting the caller's full CPU mask.
  pub fn spawn() -> SrvResult<Self> {
    let (tx, rx) = mpmc::bounded_block::<ReexecCmd>(4);
    let thread = thread::Builder::new()
      .name(String::from("anydb-reexec"))
      .spawn(move || {
        while let Ok(cmd) = rx.recv() {
          match cmd {
            ReexecCmd::Exec {
              bin_path,
              arg_li,
              reply,
            } => {
              let _ = reply.send(platform().reexec(&bin_path, &arg_li));
            }
            ReexecCmd::ProbeCpuCnt { reply } => {
              let _ = reply.send(
                probe_topo()
                  .map(|t| t.allowed_cpu_li().len())
                  .map_err(|e| e.to_string()),
              );
            }
          }
        }
      })
      .map_err(|err| Error::Server(format!("failed to spawn unpinned reexec thread: {err}")))?;
    Ok(Self {
      tx: Some(tx),
      thread: Some(thread),
    })
  }

  /// Returns a cloneable client targeting this unpinned helper thread.
  pub fn client(&self) -> SrvResult<UnpinnedReexecClient> {
    self
      .tx
      .as_ref()
      .map(|tx| UnpinnedReexecClient { tx: tx.clone() })
      .ok_or_else(|| Error::Server(String::from("unpinned reexec client requested after drop")))
  }
}

impl Drop for UnpinnedReexecGuard {
  fn drop(&mut self) {
    drop(self.tx.take());
    if let Some(handle) = self.thread.take() {
      let _ = handle.join();
    }
  }
}
