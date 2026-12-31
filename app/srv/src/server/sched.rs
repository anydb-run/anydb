//! Re-export shared WFQ scheduling groups from the connection server.

pub(crate) use hio_conn::BACKGROUND_GROUP;
#[cfg(feature = "role-sql")]
pub(crate) use hio_conn::{OLTP_GROUP, install_default_share};
