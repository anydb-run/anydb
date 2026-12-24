//! Integration regression tests covering IF60, IF62, IF63, IF64, IF66, IF69, and IF70.

#[path = "if_regression/cdc_and_rules.rs"]
mod cdc_and_rules;
#[path = "if_regression/helpers.rs"]
mod helpers;
#[path = "if_regression/if171_cdc_retire.rs"]
mod if171_cdc_retire;
#[path = "if_regression/quota_and_recovery.rs"]
mod quota_and_recovery;
#[path = "if_regression/rv8_02_hardening.rs"]
mod rv8_02_hardening;
