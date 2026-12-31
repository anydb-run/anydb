//! Signal operations of the mock driver.

use std::{future::Future, rc::Rc};

use hio_trait::{
  IoResult, SignalDriver, SignalKind, SignalSet, TXT_FOREIGN_SIGNAL, foreign_handle,
};

use super::{fut::SignalWait, *};
use crate::signal::MockSignal;

impl SignalDriver for MockDriver {
  type Signal = MockSignal;

  fn signal_open(&self, set: SignalSet) -> IoResult<Self::Signal> {
    let key = self.inner.borrow_mut().signal.open(set)?;
    Ok(MockSignal::new(Rc::downgrade(&self.inner), key, set))
  }

  fn signal_next<'a>(
    &'a self,
    sig: &'a Self::Signal,
  ) -> impl Future<Output = IoResult<SignalKind>> + use<'a> {
    SignalWait::new(self, sig)
  }

  fn signal_close(&self, sig: Self::Signal) -> IoResult<()> {
    if !self.owns(&sig) {
      return Err(foreign_handle(TXT_FOREIGN_SIGNAL));
    }
    sig.close();
    Ok(())
  }
}
