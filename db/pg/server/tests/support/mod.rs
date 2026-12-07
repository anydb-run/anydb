//! Shared mocks and loopback client used by the integration tests.
#![expect(dead_code, reason = "shared test harness")]

/// Login role of the mock tenant.
pub const USER: &str = "alice";
/// Tenant of the mock catalog.
pub const TENANT: &str = "acme";
/// Database of the mock catalog.
pub const DATABASE: &str = "appdb";
/// Password of the mock role.
pub const PASSWORD: &str = "secret";
/// Salt used by the deterministic mock verifier.
const SALT: &[u8] = b"0123456789abcdef";
/// Row values returned by the suspended-portal statement.
const MANY_ROW_LI: [&str; 3] = ["0", "1", "2"];

pub mod auth;
pub mod client;
pub mod harness;
pub mod repl;
pub mod session;
pub mod wire;
