#![recursion_limit = "256"]
//! Role capability validation (`P01`/`IF15`), NVMe/Obj/KV/S3/Witness assembly (`P02`/`P03`),
//! hard-pin failure gating (`IF44`), and query-only vs hyperconverged storage wiring (`IF43`).

#[path = "role_assembly_test/common.rs"]
mod common;
#[cfg(feature = "role-obj")]
#[path = "support/port_window.rs"]
mod port_window;
#[cfg(feature = "role-s3")]
#[path = "role_assembly_test/s3_gateway.rs"]
mod s3_gateway;
#[path = "role_assembly_test/storage_and_net.rs"]
mod storage_and_net;
#[path = "role_assembly_test/trimmed_roles.rs"]
mod trimmed_roles;
#[cfg(feature = "role-obj")]
#[path = "role_assembly_test/ul1_49.rs"]
mod ul1_49;
#[path = "role_assembly_test/validation.rs"]
mod validation;
