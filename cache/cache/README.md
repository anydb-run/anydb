# hio_cache

Per-core `!Send` two-tier cache for `hio`, combining a Foyer-aligned append-only NVMe `RegionCache` (`O_DIRECT` + `FixedBufPool` + resident file handles + batched sector writes + `IoSched` foreground/background separation) with an `S3Fifo` + `HybridCache` front tier.

Components:

- `RegionCache`: fixed-size region append cache (`ACRG` v1 / `ACCH` v1 CRC32C framing), single-read `frame_len` index lookups, resident file handles, sector-aligned batched flushing, and `RecoverMode::{None, Quiet, Strict}`.
- `HybridCache`: two-tier cache over generic `RangeLoader`, zero-copy `Rc<[u8]>` memory hits, `hio_ctrl::SingleFlight` miss coalescing, `WritePolicy::{WriteOnEviction, WriteThrough}` bounded async write queue, `AdmissionPicker`, token-bucket `Throttle`, and per-request `CacheHint::{Normal, LowBypass, MetaHigh}`.
