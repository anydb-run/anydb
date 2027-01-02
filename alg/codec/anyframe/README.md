# anyframe

Unified 24-byte little-endian self-describing persistence envelope (`AnyFrame v1`) for `anydb`.

Provides O(1) header CRC32C verification before allocating or reading payload bytes, strict rejection of unknown `incompat_flags` bits, `compat_flags` forward ignoring, and zero-copy framing in `no_std` environments.
