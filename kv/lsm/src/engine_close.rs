//! Engine shutdown drain and write backpressure loops kept out of the main engine module.

use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{ObjStore, ObjStreamStore};

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  group_commit::{run_group_commit_leader, wait_bp_signal, wait_wal_io_idle},
};

impl<O: ObjStore + ObjStreamStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Stops accepting new writes and drains queued sync writes, WAL, and all MemTable layers.
  pub async fn close(&self) -> LsmResult<()> {
    {
      let mut st = self.inner.state.borrow_mut();
      st.closed = true;
      st.force_flush_now = true;
    }
    self.inner.bp_notify.notify_waiter_li();
    self.inner.leader_notify.notify_waiter_li();

    loop {
      let action = {
        let mut st = self.inner.state.borrow_mut();
        if !st.sync_queue.is_empty() && !st.leader_active {
          st.leader_active = true;
          1
        } else if st.leader_active || st.wal_io_busy {
          2
        } else {
          0
        }
      };
      match action {
        1 => run_group_commit_leader(&self.inner).await,
        2 => wait_wal_io_idle(&self.inner).await,
        _ => break,
      }
    }

    let mut bg_err = None;
    loop {
      let Some(bg_handle) = self.inner.state.borrow_mut().bg_wal_handle.take() else {
        break;
      };
      if let Err(err) = bg_handle.await
        && bg_err.is_none()
      {
        bg_err = Some(LsmErr::Obj(format!("bg wal flusher: {err}").into()));
      }
    }

    while self.flush().await?.is_some() {}
    let _ = self.flush_wal().await?;
    let shard_id = self.inner.cfg.shard_id;
    let mut st = self.inner.state.borrow_mut();
    st.wal_write_gen = st.wal_write_gen.wrapping_add(1);
    st.wal_seg_cache.evict_shard(shard_id);
    bg_err.map_or(Ok(()), Err)
  }

  pub(crate) async fn wait_backpressure(&self, incoming_bytes: usize) -> LsmResult<()> {
    loop {
      let action = {
        let mut st = self.inner.state.borrow_mut();
        if st.closed {
          return Err(LsmErr::Closed);
        }
        if st.imm_li.len() >= self.inner.cfg.max_imm_layers {
          if !st.flush_busy { 1 } else { 3 }
        } else {
          let queued = st
            .pending_wal_bytes
            .saturating_add(st.queued_sync_bytes)
            .saturating_add(st.in_flight_wal_bytes);
          if queued > 0
            && queued.saturating_add(incoming_bytes) > self.inner.cfg.wal_pending_max_bytes
          {
            st.force_flush_now = true;
            drop(st);
            self.inner.leader_notify.notify_waiter_li();
            let st = self.inner.state.borrow();
            if !st.wal_io_busy && !st.leader_active && !st.pending_wal.is_empty() {
              2
            } else {
              3
            }
          } else {
            return Ok(());
          }
        }
      };
      match action {
        1 => {
          let _ = self.flush().await?;
        }
        2 => {
          let _ = self.flush_wal().await?;
        }
        _ => wait_bp_signal(&self.inner).await,
      }
    }
  }
}
