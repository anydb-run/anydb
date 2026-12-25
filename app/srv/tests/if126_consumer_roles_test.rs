#![cfg(any(
  feature = "role-s3",
  feature = "role-compact",
  feature = "dns",
  feature = "mail_send"
))]

mod dns_mail_and_local_kv;
mod s3_and_compact;
mod support;
