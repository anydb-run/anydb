//! Static TLS certificate fixtures shared by the test and benchmark suites.
//!
//! The workspace used to generate a self-signed certificate per test through
//! `rcgen`, which pulled a second crypto backend (`ring`) into the dev graph
//! for no runtime benefit. These PEM/DER files are generated once, carry every
//! subject name the suites need, and keep the dev dependency graph free of a
//! certificate-authoring stack.
//!
//! Certificates are X.509 v3 self-signed leaves signed with one shared ECDSA
//! P-256 key (PKCS#8), mirroring what `rcgen` emitted before.

/// Leaf carrying `localhost`, every `tenant-*.example.com` name the TLS tests
/// present, the `127.0.0.1` and `::1` IP SANs, valid until 2037-01-01.
pub const LOCALHOST_CERT_DER: &[u8] = include_bytes!("../certs/localhost.der");

/// PEM form of [`LOCALHOST_CERT_DER`].
pub const LOCALHOST_CERT_PEM: &str = include_str!("../certs/localhost.pem");

/// A leaf with the same names, expiring 2026-01-02, for cache expiry tests.
pub const EXPIRING_2026_CERT_DER: &[u8] = include_bytes!("../certs/expires_2026_01_02.der");

/// Unix expiry (seconds) of [`EXPIRING_2026_CERT_DER`].
pub const EXPIRING_2026_SECS: u64 = 1_767_312_000;

/// A leaf with the same names, expiring 2027-01-01.
pub const EXPIRING_2027_CERT_DER: &[u8] = include_bytes!("../certs/expires_2027_01_01.der");

/// Unix expiry (seconds) of [`EXPIRING_2027_CERT_DER`].
pub const EXPIRING_2027_SECS: u64 = 1_798_761_600;

/// A leaf with the same names, expiring 2050-01-01, which encodes its validity
/// as ASN.1 GeneralizedTime rather than UTCTime.
pub const EXPIRING_2050_CERT_DER: &[u8] = include_bytes!("../certs/expires_2050_01_01.der");

/// Unix expiry (seconds) of [`EXPIRING_2050_CERT_DER`].
pub const EXPIRING_2050_SECS: u64 = 2_524_608_000;

/// A self-signed leaf carrying `localhost` and loopback SANs, signed with its
/// own ECDSA P-256 key and a distinct subject, used by tests that require a
/// certificate no peer trusts.
pub const UNTRUSTED_CERT_DER: &[u8] = include_bytes!("../certs/untrusted.der");

/// PKCS#8 DER key matching [`UNTRUSTED_CERT_DER`].
pub const UNTRUSTED_KEY_DER: &[u8] = include_bytes!("../certs/untrusted_key.der");

/// A leaf with 260 subject names, large enough that a server's first flight
/// crosses three times the client's single Initial packet.
pub const LARGE_CERT_DER: &[u8] = include_bytes!("../certs/large.der");

/// PKCS#8 DER key matching every certificate in this crate.
pub const KEY_DER: &[u8] = include_bytes!("../certs/key.der");

/// PEM form of [`KEY_DER`].
pub const KEY_PEM: &str = include_str!("../certs/key.pem");
