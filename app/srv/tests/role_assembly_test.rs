//! Role capability validation (`P01`/`IF15`), NVMe/Obj/KV/S3/Witness assembly (`P02`/`P03`),
//! hard-pin failure gating (`IF44`), and query-only vs hyperconverged storage wiring (`IF43`).

mod common;
#[cfg(feature = "role-s3")]
mod s3_gateway;
mod storage_and_net;
mod validation;
