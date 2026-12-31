//! HTTP content-coding contract shared by the client and server facades.
//!
//! The types below are the same values `hio_srv` and `hio_req` use, so a
//! downstream crate can configure compression, negotiate `Accept-Encoding`
//! and implement a custom [`Codec`] without depending on either protocol package.
//! Features follow the algorithm slice: `compress-zstd`, `compress-br` and
//! `compress-gzip` each pull one backend, while `compress` alone keeps the
//! traits and token parser without linking a codec.
//!
//! Export boundary: every name here is a direct `hio_compress` re-export. No
//! wrapper type or second alias path is introduced.

#[cfg(feature = "compress-br")]
pub use hio_compress::br::{
  BrCfg, BrCodec, BrDecoder, BrOneShot, BrStream, HTTP_BR_BUF_LGWIN, HTTP_BR_DEFAULT_QUALITY,
  HTTP_BR_MAX_LGWIN, HTTP_BR_MAX_QUALITY, HTTP_BR_STREAM_LGWIN,
};
#[cfg(feature = "compress-gzip")]
pub use hio_compress::gzip::{
  GzipCfg, GzipCodec, GzipDecoder, GzipOneShot, GzipStream, HTTP_GZIP_DEFAULT_LEVEL,
  HTTP_GZIP_MAX_LEVEL,
};
#[cfg(feature = "compress-zstd")]
pub use hio_compress::zstd::{
  HTTP_ZSTD_BUF_WINDOW_LOG, HTTP_ZSTD_DEFAULT_LEVEL, HTTP_ZSTD_MAX_WINDOW_LOG,
  HTTP_ZSTD_STREAM_WINDOW_LOG, ZstdCfg, ZstdCodec, ZstdDecoder, ZstdOneShot, ZstdStream,
};
#[cfg(any(
  feature = "compress-zstd",
  feature = "compress-br",
  feature = "compress-gzip"
))]
pub use hio_compress::{
  BuiltinCodec, BuiltinDecoder, BuiltinOneShot, BuiltinStream, DEFAULT_PREF_LI,
  default_accept_encoding,
};
pub use hio_compress::{
  ChainDecoder, ChainEncoder, Codec, CodecChain, CodecStack, CompressError, DEFAULT_CHUNK_CAP,
  DEFAULT_MAX_LAYER_CNT, DEFAULT_MAX_OUTPUT_BYTE, DEFAULT_MAX_WINDOW_BYTE, DecodeLimit, DecodeStep,
  Encoding, NEGOTIATE_MAX_PREF, NoCodec, OneShotEncoder, PassDecoder, PassEncoder, StreamDecoder,
  StreamEncoder, is_tchar, is_token, negotiate_accept_encoding, negotiate_accept_encoding_owned,
  parse_content_encoding_buf, parse_content_encoding_field_li, parse_content_encoding_li, trim_ows,
};
