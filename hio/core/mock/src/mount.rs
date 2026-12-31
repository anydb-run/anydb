//! In-memory filesystem mount-table watch simulation ([`MountWatchDriver`]).

use std::{
  cell::Cell,
  future::poll_fn,
  task::{Poll, Waker},
};

use hio_slab::{GenSlab, ReadyKey, wait::WaitId};
use hio_trait::{
  IoError, IoResult, MountEvent, MountEventKind, MountWatchDriver, PathOwned, TXT_FOREIGN_MOUNT,
  VolumeInfo,
};

use crate::{
  driver::{MockDriver, MockInner, wake_all},
  wait::{EventSlot, WaitGuard, WatchHandle},
};

pub(crate) struct MountState {
  /// One dense slot per open watch, keyed by the generation-tagged watch key.
  slab: GenSlab<EventSlot<MountEvent>>,
  mount_li: Vec<MountEvent>,
}

impl MountState {
  pub(crate) fn new() -> Self {
    Self {
      slab: GenSlab::new(),
      mount_li: vec![MountEvent {
        kind: MountEventKind::Mounted,
        mount_point: PathOwned::from("/"),
        fs_type: String::from("mockfs"),
        vol_info: VolumeInfo {
          case_insensitive: false,
          block_size: 4096,
          total_byte: 1024 * 1024 * 1024,
          avail_byte: 512 * 1024 * 1024,
        },
      }],
    }
  }

  fn open(&mut self) -> ReadyKey {
    EventSlot::insert(&mut self.slab)
  }

  /// Releases one mount watch and hands back its parked wakers.
  fn close(&mut self, key: ReadyKey) -> Vec<Waker> {
    EventSlot::remove(&mut self.slab, key)
  }

  /// Removes the registration of one cancelled mount wait.
  fn cancel(&mut self, key: ReadyKey, id: WaitId) -> Option<Waker> {
    self.slab.get_mut(key)?.wait.remove(id)
  }

  fn push_event(&mut self, ev: MountEvent) -> Vec<Waker> {
    match ev.kind {
      MountEventKind::Mounted => {
        if let Some(existing) = self
          .mount_li
          .iter_mut()
          .find(|cur| cur.mount_point == ev.mount_point)
        {
          *existing = ev.clone();
        } else {
          self.mount_li.push(ev.clone());
        }
      }
      MountEventKind::Remounted => {
        if let Some(existing) = self
          .mount_li
          .iter_mut()
          .find(|cur| cur.mount_point == ev.mount_point)
        {
          *existing = MountEvent {
            kind: MountEventKind::Mounted,
            mount_point: ev.mount_point.clone(),
            fs_type: ev.fs_type.clone(),
            vol_info: ev.vol_info,
          };
        }
      }
      MountEventKind::Unmounted => {
        self
          .mount_li
          .retain(|cur| cur.mount_point != ev.mount_point);
      }
      MountEventKind::Overflow => {}
    }

    let mut waker_li = Vec::new();
    for (_, slot) in self.slab.iter_mut() {
      slot.push(ev.clone());
      slot.drain_wait(&mut waker_li);
    }
    waker_li
  }
}

/// Detaches one mount slot and hands back its parked wakers.
fn remove_mount(inner: &mut MockInner, key: ReadyKey) -> Vec<Waker> {
  inner.mount.close(key)
}

/// Simulated mount watch handle handed out by [`MockDriver`].
pub struct MockMountWatch(pub(crate) WatchHandle);

impl MountWatchDriver for MockDriver {
  type MountWatch = MockMountWatch;

  fn mount_watch_open(&self) -> IoResult<Self::MountWatch> {
    let key = self.inner().borrow_mut().mount.open();
    Ok(MockMountWatch(WatchHandle::new(
      key,
      self.inner(),
      remove_mount,
    )))
  }

  async fn mount_watch_next(
    &self,
    watch: &Self::MountWatch,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    // One registration per wait, so cancelling one task leaves the other
    // watchers of the same handle parked.
    let id = Cell::new(WaitId::None);
    let mut guard = WaitGuard::new(|| {
      let cur = id.replace(WaitId::None);
      if matches!(cur, WaitId::None) {
        return;
      }
      let waker = {
        let mut inner = self.inner().borrow_mut();
        inner.mount.cancel(watch.0.key, cur)
      };
      drop(waker);
    });
    poll_fn(|cx| {
      if let Err(err) = watch.0.check_open(self, TXT_FOREIGN_MOUNT) {
        return Poll::Ready(Err(err));
      }
      let mut stale = None;
      let mut wake_li = Vec::new();
      let res = {
        let mut inner = self.inner().borrow_mut();
        let Some(slot) = inner.mount.slab.get_mut(watch.0.key) else {
          return Poll::Ready(Err(IoError::closed()));
        };
        if !slot.queue.is_empty() {
          slot.drain_wait(&mut wake_li);
          let before = out_li.len();
          out_li.extend(slot.queue.drain(..));
          Poll::Ready(Ok(out_li.len() - before))
        } else {
          let (next, old) = slot.wait.park(id.get(), cx.waker());
          id.set(next);
          stale = old;
          Poll::Pending
        }
      };
      drop(stale);
      wake_all(wake_li);
      if res.is_ready() {
        guard.disarm();
      }
      res
    })
    .await
  }

  fn mount_watch_close(&self, watch: Self::MountWatch) -> IoResult<()> {
    watch.0.close_inner();
    drop(watch);
    Ok(())
  }

  async fn mount_list(&self) -> IoResult<Vec<MountEvent>> {
    Ok(self.inner().borrow().mount.mount_li.clone())
  }
}

impl MockDriver {
  /// Injects a mount event onto active mock mount watches and updates `mount_list`.
  pub fn push_mount_event(&self, ev: MountEvent) {
    let waker_li = self.inner().borrow_mut().mount.push_event(ev);
    wake_all(waker_li);
  }
}
