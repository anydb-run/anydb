//! Integration regression tests covering IF60, IF62, IF63, IF64, IF66, IF67, IF69, IF70, IF110, IF115, IF133, IF171, IF181, and IF182.

#[path = "if_regression/cdc_and_rules.rs"]
mod cdc_and_rules;
#[path = "if_regression/destroy_and_cascade.rs"]
mod destroy_and_cascade;
#[path = "if_regression/gv3_31_retire_paging.rs"]
mod gv3_31_retire_paging;
#[path = "if_regression/gv3_32_epoch_cdc_sync.rs"]
mod gv3_32_epoch_cdc_sync;
#[path = "if_regression/gv4_51_clock_and_backoff.rs"]
mod gv4_51_clock_and_backoff;
#[path = "if_regression/helpers.rs"]
mod helpers;
#[path = "if_regression/if110_resource_recovery.rs"]
mod if110_resource_recovery;
#[path = "if_regression/if171_cdc_retire.rs"]
mod if171_cdc_retire;
#[path = "if_regression/if230_parent_order.rs"]
mod if230_parent_order;
#[path = "if_regression/if263_reprepare.rs"]
mod if263_reprepare;
#[path = "if_regression/quota_and_recovery.rs"]
mod quota_and_recovery;
#[path = "if_regression/rule_dispatch_and_cache.rs"]
mod rule_dispatch_and_cache;
#[path = "if_regression/rv8_02_hardening.rs"]
mod rv8_02_hardening;
