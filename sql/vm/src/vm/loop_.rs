use anydb_base::OwnedDatum;
use anydb_sql_dialect::SqlDialect;

use super::{
  RoutineVm,
  frame::{Frame, LoopState},
};
use crate::{Error, Result, host::RoutineHostSpi, scope::VarValue};

impl<H: RoutineHostSpi, D: SqlDialect> RoutineVm<H, D> {
  #[inline(never)]
  pub(super) async fn step_loop<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) -> Result<()> {
    let mut body = None;
    let mut finish = false;
    let mut failure = None;
    {
      let Some(Frame::Loop(frame)) = frame_li.last_mut() else {
        return Ok(());
      };
      match &mut frame.state {
        LoopState::While {
          condition,
          body: inner,
        } => {
          let condition = *condition;
          let inner = *inner;
          match self.eval_condition(condition).await {
            Ok(true) => body = Some(inner),
            Ok(false) => finish = true,
            Err(err) => failure = Some(err),
          }
        }
        LoopState::Forever { body: inner } => body = Some(*inner),
        LoopState::Repeat {
          until,
          body: inner,
          entered,
        } => {
          if !*entered {
            *entered = true;
            body = Some(*inner);
          } else {
            let until = *until;
            let inner = *inner;
            match self.eval_condition(until).await {
              Ok(true) => finish = true,
              Ok(false) => body = Some(inner),
              Err(err) => failure = Some(err),
            }
          }
        }
        LoopState::For(state) => {
          let mut outcome = Ok(());
          if !state.started {
            state.started = true;
            self.scope.push_frame();
            state.scope_frame = true;
            outcome = self
              .scope
              .declare(
                state.var.to_owned(),
                VarValue::Scalar(OwnedDatum::Null),
                false,
                false,
              )
              .map(|slot| state.slot = slot);
          }
          if state.finished {
            finish = true;
          } else if outcome.is_ok() {
            let proceed = if state.step > 0 {
              state.current <= state.end
            } else {
              state.current >= state.end
            };
            if !proceed {
              finish = true;
            } else {
              match i64::try_from(state.current) {
                Ok(value) => {
                  if let Err(err) = self
                    .scope
                    .assign_slot(state.slot, VarValue::Scalar(OwnedDatum::Int8(value)))
                  {
                    outcome = Err(err);
                  } else {
                    body = Some(state.body);
                    match state.current.checked_add(state.step) {
                      Some(next) => state.current = next,
                      None => state.finished = true,
                    }
                  }
                }
                Err(_) => outcome = Err(Error::ValueOutOfRange),
              }
            }
          }
          if let Err(err) = outcome {
            failure = Some(err);
          }
        }
      }
    }
    if let Some(err) = failure {
      Box::pin(self.handle_error(frame_li, err)).await?;
      return Ok(());
    }
    if finish {
      self.finish_loop(frame_li);
    }
    if let Some(body) = body {
      self.enter_block(frame_li, body);
    }
    Ok(())
  }

  fn finish_loop<'a>(&mut self, frame_li: &mut Vec<Frame<'a>>) {
    if let Some(Frame::Loop(frame)) = frame_li.pop() {
      self.pop_loop_scope(&frame);
    }
  }
}
