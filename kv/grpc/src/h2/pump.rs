//! Reader loop and `hio_h2::mux` trait bindings for `H2Shared`.

use core::cell::RefCell;
use std::rc::Rc;

use hio::{ErrorKind, buf::AsyncReadRent};
use hio_h2::{
  frame::{CODE_FRAME_SIZE, FrameReader, read_frame},
  gate::Gate,
  mux::{pump::Writer, send::Env},
};

use super::{
  conn::{H2Shared, State, internal_eof_fail},
  stream::StreamExtra,
};

/// Peer frame exceeded the configured `MAX_FRAME_SIZE`.
const TXT_FRAME_SIZE: &str = "frame exceeds maximum size";

/// Reader task driving `hio_h2::mux::Conn::handle_frame`.
pub(super) async fn read_pump<Rx: AsyncReadRent>(mut rx: Rx, shared: Rc<H2Shared>) {
  let mut fr = FrameReader::new();
  if shared.state.borrow().sync_reader(&mut fr).is_err() {
    shared.fail_link(internal_eof_fail());
    return;
  }
  loop {
    if shared.state.borrow().closed {
      return;
    }
    match read_frame(&mut rx, &mut fr).await {
      Ok(Some(frame)) => {
        if !shared.handle_frame(frame) {
          return;
        }
      }
      Ok(None) => {
        shared.fail_link(internal_eof_fail());
        return;
      }
      Err(err) => {
        if err.kind() == ErrorKind::InvalidData {
          shared.fail_conn(CODE_FRAME_SIZE, TXT_FRAME_SIZE);
        } else {
          shared.fail_link(internal_eof_fail());
        }
        return;
      }
    }
  }
}

impl Env<StreamExtra> for H2Shared {
  type X = ();

  #[inline]
  fn state(&self) -> &RefCell<State> {
    &self.state
  }

  #[inline]
  fn send_gate(&self) -> &Gate {
    &self.send_gate
  }

  #[inline]
  fn write_gate(&self) -> &Gate {
    &self.write_gate
  }

  #[inline]
  fn aborted(&self, extra: &StreamExtra) -> bool {
    extra.is_ended()
  }
}

impl Writer<StreamExtra> for H2Shared {
  #[inline]
  fn stop(&self) -> bool {
    self.state.borrow().closed
  }

  #[inline]
  fn fail_write(&self) {
    self.fail_link(internal_eof_fail());
  }
}
