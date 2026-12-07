//! Builtin function identities.
//!
//! Builtins are enum values rather than trait objects, so the interpreter keeps
//! static dispatch and no vtable ever reaches the hot path.

/// One native builtin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Native {
  /// `type`
  Type,
  /// `tostring`
  ToString,
  /// `tonumber`
  ToNumber,
  /// `pairs`
  Pairs,
  /// `ipairs`
  IPairs,
  /// `next`
  Next,
  /// Internal `ipairs` step.
  IPairsIter,
  /// `select`
  Select,
  /// `unpack`
  Unpack,
  /// `rawget`
  RawGet,
  /// `rawset`
  RawSet,
  /// `rawequal`
  RawEqual,
  /// `rawlen`
  RawLen,
  /// `setmetatable`
  SetMetaTable,
  /// `getmetatable`
  GetMetaTable,
  /// `pcall`
  PCall,
  /// `xpcall`
  Xpcall,
  /// `error`
  ErrorFn,
  /// `assert`
  Assert,
  /// `print` routed to the host log.
  Print,
  /// `math.floor`
  MathFloor,
  /// `math.ceil`
  MathCeil,
  /// `math.abs`
  MathAbs,
  /// `math.max`
  MathMax,
  /// `math.min`
  MathMin,
  /// `math.sqrt`
  MathSqrt,
  /// `math.pow`
  MathPow,
  /// `math.fmod`
  MathFmod,
  /// `string.len`
  StringLen,
  /// `string.sub`
  StringSub,
  /// `string.upper`
  StringUpper,
  /// `string.lower`
  StringLower,
  /// `string.rep`
  StringRep,
  /// `string.byte`
  StringByte,
  /// `string.char`
  StringChar,
  /// `string.format`
  StringFormat,
  /// `table.insert`
  TableInsert,
  /// `table.remove`
  TableRemove,
  /// `table.concat`
  TableConcat,
  /// `coroutine.create`
  CoroutineCreate,
  /// `coroutine.resume`
  CoroutineResume,
  /// `coroutine.yield`
  CoroutineYield,
  /// `coroutine.status`
  CoroutineStatus,
  /// `coroutine.running`
  CoroutineRunning,
  /// `redis.call`
  RedisCall,
  /// `redis.pcall`
  RedisPCall,
  /// `redis.log`
  RedisLog,
  /// `redis.sha1hex`
  RedisSha1Hex,
}
