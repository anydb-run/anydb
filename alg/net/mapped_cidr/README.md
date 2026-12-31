[![crates.io](https://img.shields.io/crates/v/mapped_cidr.svg)](https://crates.io/crates/mapped_cidr) [![docs.rs](https://img.shields.io/docsrs/mapped_cidr)](https://docs.rs/mapped_cidr) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# Subnet Matching for Dual-Stack Addresses

`CidrNet` places IPv4-mapped IPv6 addresses and native IPv4 addresses in the same address family for comparison. The constructor clears host bits; for repeated membership checks, only address normalization and mask comparison are needed. Neither parsing nor querying allocates memory.

- [Usage](#usage)

## Usage

```rust
use mapped_cidr::CidrNet;

fn main() {
  let net = CidrNet::parse("::ffff:192.0.2.129/120").unwrap();
  assert_eq!(net.prefix(), 24);
  assert!(net.contains("192.0.2.7".parse().unwrap()));
  assert!(!net.contains("192.0.3.7".parse().unwrap()));
}
```

Use `parse` to read a subnet with a prefix length, or pass an address and prefix length to `new`. For a mapped address, the prefix length minus 96 must fall within the IPv4 range; otherwise construction fails. `network` and `prefix` return normalized results.

`contains` first normalizes the address being queried, then compares within the same family. Therefore, a native IPv6 default subnet does not contain mapped addresses. Protocol fields that need to preserve the original address family should store the original value separately.

