//! Re-export shared WFQ scheduling groups for PostgreSQL worker modules.

pub(crate) use crate::server::sched::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share};
