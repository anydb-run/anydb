/// Runs one row-level evaluation closure inside an async operator,
/// cooperatively waiting whenever [`Error::AdvisoryLockWait`] is returned and
/// reserving a distributed sequence value whenever [`Error::SequenceRefill`]
/// is returned.
pub async fn eval_row_async<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend, T>(
  ctx: &mut ExecContext<D, P, B>,
  mut eval_fn: impl FnMut(&ExecContext<D, P, B>) -> Result<T>,
) -> Result<T> {
  ctx.sync_ambient();
  let ambient = ctx.ambient_state();
  AmbientFuture::new(ambient, async move {
    let _guard = EvalReplayGuard::new(ctx.sys_host.clone());
    loop {
      ctx.checkpoint().await?;
      match eval_fn(ctx) {
        Ok(value) => return Ok(value),
        Err(Error::AdvisoryLockWait) => {
          let Some(host) = ctx.sys_host.clone() else {
            return Err(Error::AdvisoryLockWait);
          };
          ctx.race(host.wait_advisory()).await??;
          // Re-evaluating the expression must replay the advisory replies already
          // granted during the failed attempt instead of requesting them again.
          host.reset_eval_cursor();
        }
        Err(Error::SequenceRefill) => {
          let Some(host) = ctx.sys_host.clone() else {
            return Err(Error::SequenceRefill);
          };
          ctx.race(host.refill_sequence()).await??;
          // Re-evaluating the expression must replay the values already handed
          // out during the failed attempt instead of consuming the new ones.
          host.reset_eval_cursor();
        }
        Err(Error::PluginOffloadPending) => {
          let Some(host) = ctx.sys_host.clone() else {
            return Err(Error::PluginOffloadPending);
          };
          ctx.race(host.wait_plugin_offload()).await??;
          // Re-evaluating the expression replays the completed compute result.
          host.reset_eval_cursor();
        }
        Err(err) => return Err(err),
      }
    }
  })
  .await
}

/// Evaluates every row of a batch with one checkpoint at the batch boundary.
///
/// Unlike [`eval_row_async`], the enclosing operator pays the cooperative wait
/// once per batch instead of once per row. A row that needs an advisory lock or
/// a sequence refill is retried under its own replay guard, so the wait and
/// replay semantics of the single-row helper are preserved.
pub async fn eval_batch_async<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  ctx: &mut ExecContext<D, P, B>,
  row_cnt: usize,
  mut eval_row: impl FnMut(&ExecContext<D, P, B>, usize) -> Result<()>,
) -> Result<()> {
  ctx.sync_ambient();
  let ambient = ctx.ambient_state();
  AmbientFuture::new(ambient, async move {
    ctx.checkpoint().await?;
    for row in 0..row_cnt {
      ctx.tick(row)?;
      let _guard = EvalReplayGuard::new(ctx.sys_host.clone());
      loop {
        match eval_row(ctx, row) {
          Ok(()) => break,
          Err(Error::AdvisoryLockWait) => {
            let Some(host) = ctx.sys_host.clone() else {
              return Err(Error::AdvisoryLockWait);
            };
            ctx.race(host.wait_advisory()).await??;
            host.reset_eval_cursor();
          }
          Err(Error::SequenceRefill) => {
            let Some(host) = ctx.sys_host.clone() else {
              return Err(Error::SequenceRefill);
            };
            ctx.race(host.refill_sequence()).await??;
            host.reset_eval_cursor();
          }
          Err(Error::PluginOffloadPending) => {
            let Some(host) = ctx.sys_host.clone() else {
              return Err(Error::PluginOffloadPending);
            };
            ctx.race(host.wait_plugin_offload()).await??;
            host.reset_eval_cursor();
          }
          Err(err) => return Err(err),
        }
      }
    }
    Ok(())
  })
  .await
}
