#ifndef IHASH_H
#define IHASH_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct IhashU128 {
  uint64_t lo;
  uint64_t hi;
} IhashU128;

uint32_t ihash_hash32(const uint8_t *data, size_t len);
uint64_t ihash_hash64(const uint8_t *data, size_t len);
IhashU128 ihash_hash128(const uint8_t *data, size_t len);
void ihash_hash128_out(const uint8_t *data, size_t len, uint8_t *out);
void ihash_hash256(const uint8_t *data, size_t len, uint8_t *out);
void ihash_hash_xof(const uint8_t *data, size_t len, uint8_t *out, size_t out_len);
void ihash_xor_stream(
  const uint8_t *key,
  size_t key_len,
  uint64_t offset,
  uint8_t *buf,
  size_t buf_len
);

uint32_t ihash_hash32_seed(const uint8_t *data, size_t len, uint64_t seed);
uint64_t ihash_hash64_seed(const uint8_t *data, size_t len, uint64_t seed);
IhashU128 ihash_hash128_seed(const uint8_t *data, size_t len, uint64_t seed);
void ihash_hash128_out_seed(const uint8_t *data, size_t len, uint64_t seed, uint8_t *out);
void ihash_hash256_seed(const uint8_t *data, size_t len, uint64_t seed, uint8_t *out);
void ihash_hash_xof_seed(
  const uint8_t *data,
  size_t len,
  uint64_t seed,
  uint8_t *out,
  size_t out_len
);
void ihash_xor_stream_seed(
  const uint8_t *key,
  size_t key_len,
  uint64_t seed,
  uint64_t offset,
  uint8_t *buf,
  size_t buf_len
);

#ifdef __cplusplus
}
#endif

#endif
