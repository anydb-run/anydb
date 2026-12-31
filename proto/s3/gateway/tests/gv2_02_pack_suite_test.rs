//! Unified `GV2_02` packed-volume lifecycle test suite.

#[path = "gv2_02_support/mod.rs"]
mod gv2_02_support;
#[path = "gv2_02_pack_suite/gv4_04_fence.rs"]
mod gv4_04_fence;
#[path = "common/http.rs"]
mod http;
#[path = "gv2_02_pack_suite/multibatch_compact.rs"]
mod multibatch_compact;
#[path = "gv2_02_pack_suite/pack_release_retry.rs"]
mod pack_release_retry;
#[path = "gv2_02_pack_suite/pack_retirement.rs"]
mod pack_retirement;
