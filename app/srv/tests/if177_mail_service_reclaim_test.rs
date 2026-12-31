#![cfg(feature = "mail_send")]

#[path = "if177_mail_service_reclaim/fault_kv.rs"]
mod fault_kv;

#[path = "if177_mail_service_reclaim/lifecycle.rs"]
mod lifecycle;

#[cfg(feature = "role-sql")]
#[path = "if177_mail_service_reclaim/refs.rs"]
mod refs;

#[path = "if177_mail_service_reclaim/restart.rs"]
mod restart;

#[path = "if177_mail_service_reclaim/support.rs"]
mod support;

#[cfg(feature = "role-sql")]
#[path = "if177_mail_service_reclaim/table99.rs"]
mod table99;
