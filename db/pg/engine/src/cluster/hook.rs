//! Node-level cluster hook assembled from the embedded engine.

use hio_chan::{AsyncRx, spsc};

use super::*;

/// Node-level cluster hook assembled from the embedded engine.
pub struct EmbedClusterHook<B: KvStore, P: TenantPlaneSpi, S: CdcFeedSpi = BackgroundCdcFeed> {
  pub(super) engine: Rc<EngineCtx<B, P>>,
  /// Whether this hook builds the notification pipeline of its engine.
  notify: bool,
  /// Whether this hook builds the cancel-signal pipeline of its engine.
  cancel: bool,
  /// Optional lock-free notification fanout receiver from the Infra core.
  notify_rx: Option<AsyncRx<spsc::Ring<NodeNotifyMsg>>>,
  /// Optional lock-free cancel fanout receiver from the Infra core.
  cancel_rx: Option<AsyncRx<spsc::Ring<NodeCancelMsg>>>,
  /// Static CDC feed body selected by this hook.
  cdc: PhantomData<S>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>
  EmbedClusterHook<B, P, BackgroundCdcFeed>
{
  /// Builds the hook over one core engine.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B, P>>) -> Self {
    Self::with_feed(engine)
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, S: CdcFeedSpi>
  EmbedClusterHook<B, P, S>
{
  /// Builds the hook over the selected static feed body.
  #[must_use]
  pub fn with_feed(engine: Rc<EngineCtx<B, P>>) -> Self {
    Self {
      engine,
      notify: true,
      cancel: true,
      notify_rx: None,
      cancel_rx: None,
      cdc: PhantomData,
    }
  }

  /// Uses the Infra core's lock-free notification fanout instead of opening a
  /// per-worker `SYS_NOTIFY_LOG` CDC stream.
  #[must_use]
  pub fn with_fanout_notify(mut self, rx: AsyncRx<spsc::Ring<NodeNotifyMsg>>) -> Self {
    self.notify_rx = Some(rx);
    self.notify = true;
    self
  }

  /// Uses the Infra core's lock-free cancel fanout instead of opening a
  /// per-listener `SYS_CANCEL_SIGNAL` CDC stream.
  #[must_use]
  pub fn with_fanout_cancel(mut self, rx: AsyncRx<spsc::Ring<NodeCancelMsg>>) -> Self {
    self.cancel_rx = Some(rx);
    self.cancel = true;
    self
  }

  /// Leaves the node notification pipeline to the primary listener.
  ///
  /// Every listener sharing one [`EngineCtx`] would otherwise poll its own copy
  /// of the `SYS_NOTIFY_LOG` stream and deliver each remote notice once per
  /// listener. A sibling listener must disable this and let the primary
  /// listener of the same engine own the only pipeline.
  #[must_use]
  pub fn without_notify(mut self) -> Self {
    self.notify = false;
    self
  }

  /// Leaves the node cancel-signal pipeline to the single node-level owner.
  #[must_use]
  pub fn without_cancel(mut self) -> Self {
    self.cancel = false;
    self
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, S: CdcFeedSpi + CdcOpen<B>>
  ClusterHookSpi for EmbedClusterHook<B, P, S>
{
  type Notify = EmbedNotifyListener<B, P, S>;
  type Cancel = EmbedCancelListener<B, P, S>;

  async fn notify_listener(&mut self) -> ServerResult<Option<Self::Notify>> {
    if !self.notify {
      return Ok(None);
    }
    if let Some(rx) = self.notify_rx.take() {
      return Ok(Some(EmbedNotifyListener::from_fanout(
        Rc::clone(&self.engine),
        rx,
      )));
    }
    EmbedNotifyListener::with_feed(Rc::clone(&self.engine))
      .await
      .map(Some)
  }

  async fn cancel_listener(&mut self) -> ServerResult<Option<Self::Cancel>> {
    if !self.cancel {
      return Ok(None);
    }
    if let Some(rx) = self.cancel_rx.take() {
      return Ok(Some(EmbedCancelListener::from_fanout(
        Rc::clone(&self.engine),
        rx,
      )));
    }
    EmbedCancelListener::with_feed(Rc::clone(&self.engine))
      .await
      .map(Some)
  }

  fn forward_cancel(
    &self,
    target_node_id: u32,
    pid: u32,
    secret: &[u8],
  ) -> impl Future<Output = ServerResult<()>> {
    EmbedClusterHook::forward_cancel(self, target_node_id, pid, secret)
  }
}
