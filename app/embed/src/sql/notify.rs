//! `LISTEN` / `NOTIFY` staging and delivery.

use super::*;

impl EmbedSqlSession {
  /// Appends committed notifications to the durable `SYS_NOTIFY_LOG`.
  ///
  /// The log is written in its own auxiliary transaction so a cross-node
  /// listener observes the ordered `engine/cdc` change stream. Local sessions
  /// are fanned out synchronously by the caller, so this path only feeds the
  /// cluster stream.
  pub(super) async fn persist_notify_log(&self, notification_li: &[Notification]) {
    if notification_li.is_empty() {
      return;
    }
    let Ok(mut txn) = self.engine.begin_aux_txn(TimeoutBudget::empty()).await else {
      return;
    };
    let Ok(ts) = self.engine.tso.tso().await else {
      return;
    };
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    for (seq, notification) in notification_li.iter().enumerate() {
      let key = notify_log_key(
        self.auth.tenant_id,
        self.auth.db_id,
        ts,
        u64::try_from(seq).unwrap_or(0),
      );
      let sender = NotifySender {
        node_id: self.engine.node_id,
        core_id: u32::try_from(self.engine.core_id.get()).unwrap_or(u32::MAX),
        pid,
      };
      if txn
        .put(&key, &encode_notification_tagged(sender, notification))
        .is_err()
      {
        return;
      }
    }
    let _ = txn.commit().await;
  }

  /// Stages notifications raised by `pg_notify` expression evaluation.
  pub(super) fn stage_eval_notify(&mut self, effect: &EvalEffect) -> PgResult<()> {
    for (channel, payload) in &effect.notify_li {
      let notification = Notification::new(channel, payload)
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
      self
        .notify_buf
        .notify_one(notification)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    Ok(())
  }

  /// Notifications delivered to this session and not yet consumed.
  pub fn take_notification_li(&mut self) -> Vec<(String, String)> {
    self
      .engine
      .tier2
      .take_pending(self.tier2_id)
      .into_iter()
      .map(|(_, channel, payload)| (channel.to_string(), payload.to_string()))
      .collect()
  }
}
