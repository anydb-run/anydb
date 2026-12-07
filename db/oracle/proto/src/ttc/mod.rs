//! TTC message framing, negotiation, authentication and remote calls.

mod control;
mod frame;
mod function;
mod lob;
mod negotiate;
mod oall8;
mod oer;

pub use control::{ControlRequest, TransactionRequest};
pub use frame::{
  NSPTL_LONG_LEN, NSPTL_LONG_MARKER, NSPTL_SHORT_LEN, TTC_MSG_DATA_TYPE, TTC_MSG_ERROR,
  TTC_MSG_FUNCTION, TTC_MSG_LOB, TTC_MSG_PROTOCOL, TTC_MSG_ROW_DATA, TTC_MSG_ROW_HEADER,
  TTC_MSG_STATUS, TTC_MSG_WARNING, TtcFrame, TtcMsgKind, TtcWriter,
};
pub use function::{
  TTC_FUNC_AUTH_PHASE_ONE, TTC_FUNC_LOB_READ2, TTC_FUNC_LOB_WRITE2, TTC_FUNC_LOGOFF,
  TTC_FUNC_O5LOGON, TTC_FUNC_O7LOGON, TTC_FUNC_OALL8, TTC_FUNC_OCLOSE, TTC_FUNC_OCOMMIT,
  TTC_FUNC_OOPEN, TTC_FUNC_OPING, TTC_FUNC_OROLLBACK, TtcFunction, TtcRequest,
};
pub use lob::{LOB_PIECE_FIRST, LOB_PIECE_LAST, LOB_PIECE_NEXT, LobChunk, LobRead2, LobWrite2};
pub use negotiate::{
  DATA_TYPE_DEF_LEN, DataTypeDef, DataTypeNegotiation, Dty, PROTOCOL_NEGOTIATION_LEN,
  ProtocolNegotiation,
};
pub use oall8::{
  OALL8_EXECUTE, OALL8_FETCH, OALL8_PARSE, OALL8_RETURNING, Oall8Bind, Oall8Request, Row, RowSet,
};
pub use oer::{OER_SQLSTATE_LEN, OerError};
