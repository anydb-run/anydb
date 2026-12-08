//! Valkey command categories and the command catalogue used by ACL clauses.

/// Primary command category used by `+@<category>` and `-@<category>` clauses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CommandCategory {
  /// Read-only data access.
  Read,
  /// Mutating data access.
  Write,
  /// Commands that may destroy data or reconfigure the server.
  Dangerous,
  /// Server administration and introspection.
  Admin,
  /// Connection and handshake commands.
  Connection,
  /// Key-space inspection and expiration.
  KeySpace,
  /// Multi/exec transactions.
  Transaction,
  /// Publish/subscribe.
  PubSub,
  /// Lua scripting and functions.
  Scripting,
  /// String commands.
  String,
  /// List commands.
  List,
  /// Set commands.
  Set,
  /// Sorted-set commands.
  SortedSet,
  /// Hash commands.
  Hash,
  /// Stream commands.
  Stream,
  /// Bitmap commands.
  Bitmap,
  /// HyperLogLog commands.
  HyperLogLog,
  /// Geospatial commands.
  Geo,
}

impl CommandCategory {
  /// Every category in canonical order.
  pub const ALL: [Self; 18] = [
    Self::Read,
    Self::Write,
    Self::Dangerous,
    Self::Admin,
    Self::Connection,
    Self::KeySpace,
    Self::Transaction,
    Self::PubSub,
    Self::Scripting,
    Self::String,
    Self::List,
    Self::Set,
    Self::SortedSet,
    Self::Hash,
    Self::Stream,
    Self::Bitmap,
    Self::HyperLogLog,
    Self::Geo,
  ];

  /// Category name without the leading `@`.
  #[inline]
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Read => "read",
      Self::Write => "write",
      Self::Dangerous => "dangerous",
      Self::Admin => "admin",
      Self::Connection => "connection",
      Self::KeySpace => "keyspace",
      Self::Transaction => "transaction",
      Self::PubSub => "pubsub",
      Self::Scripting => "scripting",
      Self::String => "string",
      Self::List => "list",
      Self::Set => "set",
      Self::SortedSet => "sortedset",
      Self::Hash => "hash",
      Self::Stream => "stream",
      Self::Bitmap => "bitmap",
      Self::HyperLogLog => "hyperloglog",
      Self::Geo => "geo",
    }
  }

  /// Resolves a category name case-insensitively.
  #[must_use]
  pub fn from_name(raw: &[u8]) -> Option<Self> {
    Self::ALL
      .into_iter()
      .find(|category| raw.eq_ignore_ascii_case(category.name().as_bytes()))
  }

  /// Commands assigned to this category.
  #[must_use]
  pub fn command_li(self) -> Vec<&'static str> {
    COMMAND_TABLE
      .iter()
      .filter(|(_, category_li)| category_li.contains(&self))
      .map(|(name, _)| *name)
      .collect()
  }
}

const READ_STRING: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::String,
  CommandCategory::KeySpace,
];
const WRITE_STRING: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::String,
  CommandCategory::KeySpace,
];
const READ_HASH: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::Hash,
  CommandCategory::KeySpace,
];
const WRITE_HASH: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::Hash,
  CommandCategory::KeySpace,
];
const READ_LIST: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::List,
  CommandCategory::KeySpace,
];
const WRITE_LIST: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::List,
  CommandCategory::KeySpace,
];
const READ_SET: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::Set,
  CommandCategory::KeySpace,
];
const WRITE_SET: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::Set,
  CommandCategory::KeySpace,
];
const READ_ZSET: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::SortedSet,
  CommandCategory::KeySpace,
];
const WRITE_ZSET: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::SortedSet,
  CommandCategory::KeySpace,
];
const READ_STREAM: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::Stream,
  CommandCategory::KeySpace,
];
const WRITE_STREAM: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::Stream,
  CommandCategory::KeySpace,
];
const READ_BITMAP: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::Bitmap,
  CommandCategory::KeySpace,
];
const WRITE_BITMAP: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::Bitmap,
  CommandCategory::KeySpace,
];
const READ_HLL: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::HyperLogLog,
  CommandCategory::KeySpace,
];
const WRITE_HLL: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::HyperLogLog,
  CommandCategory::KeySpace,
];
const READ_GEO: &[CommandCategory] = &[
  CommandCategory::Read,
  CommandCategory::Geo,
  CommandCategory::KeySpace,
];
const WRITE_GEO: &[CommandCategory] = &[
  CommandCategory::Write,
  CommandCategory::Geo,
  CommandCategory::KeySpace,
];
const READ_KEY: &[CommandCategory] = &[CommandCategory::Read, CommandCategory::KeySpace];
const WRITE_KEY: &[CommandCategory] = &[CommandCategory::Write, CommandCategory::KeySpace];
const DANGEROUS: &[CommandCategory] = &[CommandCategory::Dangerous];
const ADMIN: &[CommandCategory] = &[CommandCategory::Admin];
const CONNECTION: &[CommandCategory] = &[CommandCategory::Connection];
const TRANSACTION: &[CommandCategory] = &[CommandCategory::Transaction];
const PUBSUB: &[CommandCategory] = &[CommandCategory::PubSub];
const SCRIPTING: &[CommandCategory] = &[CommandCategory::Scripting];

/// Command catalogue: every command this wave recognizes and its categories.
pub const COMMAND_TABLE: &[(&str, &[CommandCategory])] = &[
  ("GET", READ_STRING),
  ("MGET", READ_STRING),
  ("STRLEN", READ_STRING),
  ("GETRANGE", READ_STRING),
  ("HGET", READ_HASH),
  ("HMGET", READ_HASH),
  ("HGETALL", READ_HASH),
  ("HLEN", READ_HASH),
  ("HEXISTS", READ_HASH),
  ("HKEYS", READ_HASH),
  ("HVALS", READ_HASH),
  ("HSCAN", READ_HASH),
  ("LRANGE", READ_LIST),
  ("LLEN", READ_LIST),
  ("LINDEX", READ_LIST),
  ("LPOS", READ_LIST),
  ("SMEMBERS", READ_SET),
  ("SCARD", READ_SET),
  ("SISMEMBER", READ_SET),
  ("SMISMEMBER", READ_SET),
  ("SRANDMEMBER", READ_SET),
  ("SSCAN", READ_SET),
  ("SDIFF", READ_SET),
  ("SINTER", READ_SET),
  ("SUNION", READ_SET),
  ("ZRANGE", READ_ZSET),
  ("ZSCORE", READ_ZSET),
  ("ZCARD", READ_ZSET),
  ("ZRANK", READ_ZSET),
  ("ZREVRANK", READ_ZSET),
  ("ZCOUNT", READ_ZSET),
  ("ZLEXCOUNT", READ_ZSET),
  ("ZSCAN", READ_ZSET),
  ("ZMSCORE", READ_ZSET),
  ("ZRANGEBYLEX", READ_ZSET),
  ("ZREVRANGEBYLEX", READ_ZSET),
  ("TIME", &[CommandCategory::Read]),
  ("XRANGE", READ_STREAM),
  ("XREVRANGE", READ_STREAM),
  ("XLEN", READ_STREAM),
  ("XPENDING", READ_STREAM),
  ("XINFO", READ_STREAM),
  ("GETBIT", READ_BITMAP),
  ("BITCOUNT", READ_BITMAP),
  ("BITPOS", READ_BITMAP),
  ("PFCOUNT", READ_HLL),
  ("GEOPOS", READ_GEO),
  ("GEODIST", READ_GEO),
  ("GEOHASH", READ_GEO),
  ("GEOSEARCH", READ_GEO),
  ("EXISTS", READ_KEY),
  ("TTL", READ_KEY),
  ("PTTL", READ_KEY),
  ("TYPE", READ_KEY),
  ("KEYS", READ_KEY),
  ("SCAN", READ_KEY),
  ("EXPIRETIME", READ_KEY),
  ("PEXPIRETIME", READ_KEY),
  ("DBSIZE", READ_KEY),
  ("DUMP", READ_KEY),
  ("SET", WRITE_STRING),
  ("MSET", WRITE_STRING),
  ("SETNX", WRITE_STRING),
  ("SETEX", WRITE_STRING),
  ("PSETEX", WRITE_STRING),
  ("GETSET", WRITE_STRING),
  ("GETDEL", WRITE_STRING),
  ("GETEX", WRITE_STRING),
  ("APPEND", WRITE_STRING),
  ("SETRANGE", WRITE_STRING),
  ("INCR", WRITE_STRING),
  ("DECR", WRITE_STRING),
  ("INCRBY", WRITE_STRING),
  ("DECRBY", WRITE_STRING),
  ("INCRBYFLOAT", WRITE_STRING),
  ("HSET", WRITE_HASH),
  ("HMSET", WRITE_HASH),
  ("HDEL", WRITE_HASH),
  ("HINCRBY", WRITE_HASH),
  ("HINCRBYFLOAT", WRITE_HASH),
  ("HSETNX", WRITE_HASH),
  ("HEXPIRE", WRITE_HASH),
  ("HPEXPIRE", WRITE_HASH),
  ("HPERSIST", WRITE_HASH),
  ("LPUSH", WRITE_LIST),
  ("RPUSH", WRITE_LIST),
  ("LPUSHX", WRITE_LIST),
  ("RPUSHX", WRITE_LIST),
  ("LPOP", WRITE_LIST),
  ("RPOP", WRITE_LIST),
  ("LINSERT", WRITE_LIST),
  ("LSET", WRITE_LIST),
  ("LREM", WRITE_LIST),
  ("LTRIM", WRITE_LIST),
  ("LMOVE", WRITE_LIST),
  ("LMPOP", WRITE_LIST),
  ("BLPOP", WRITE_LIST),
  ("BRPOP", WRITE_LIST),
  ("BLMOVE", WRITE_LIST),
  ("SADD", WRITE_SET),
  ("SREM", WRITE_SET),
  ("SPOP", WRITE_SET),
  ("SMOVE", WRITE_SET),
  ("SDIFFSTORE", WRITE_SET),
  ("SINTERSTORE", WRITE_SET),
  ("SUNIONSTORE", WRITE_SET),
  ("ZADD", WRITE_ZSET),
  ("ZREM", WRITE_ZSET),
  ("ZINCRBY", WRITE_ZSET),
  ("ZREMRANGEBYRANK", WRITE_ZSET),
  ("ZREMRANGEBYSCORE", WRITE_ZSET),
  ("ZREMRANGEBYLEX", WRITE_ZSET),
  ("ZPOPMIN", WRITE_ZSET),
  ("ZPOPMAX", WRITE_ZSET),
  ("ZRANGESTORE", WRITE_ZSET),
  ("XADD", WRITE_STREAM),
  ("XDEL", WRITE_STREAM),
  ("XTRIM", WRITE_STREAM),
  ("XACK", WRITE_STREAM),
  ("XGROUP", WRITE_STREAM),
  ("XCLAIM", WRITE_STREAM),
  ("XAUTOCLAIM", WRITE_STREAM),
  ("XSETID", WRITE_STREAM),
  ("SETBIT", WRITE_BITMAP),
  ("BITOP", WRITE_BITMAP),
  ("BITFIELD", WRITE_BITMAP),
  ("PFADD", WRITE_HLL),
  ("PFMERGE", WRITE_HLL),
  ("GEOADD", WRITE_GEO),
  ("DEL", WRITE_KEY),
  ("UNLINK", WRITE_KEY),
  ("EXPIRE", WRITE_KEY),
  ("PEXPIRE", WRITE_KEY),
  ("EXPIREAT", WRITE_KEY),
  ("PEXPIREAT", WRITE_KEY),
  ("PERSIST", WRITE_KEY),
  ("RENAME", WRITE_KEY),
  ("RENAMENX", WRITE_KEY),
  ("MOVE", WRITE_KEY),
  ("COPY", WRITE_KEY),
  ("RESTORE", WRITE_KEY),
  ("MIGRATE", WRITE_KEY),
  ("FLUSHALL", DANGEROUS),
  ("FLUSHDB", DANGEROUS),
  ("SWAPDB", DANGEROUS),
  ("CONFIG", DANGEROUS),
  ("SHUTDOWN", DANGEROUS),
  ("DEBUG", DANGEROUS),
  ("SAVE", DANGEROUS),
  ("BGSAVE", DANGEROUS),
  ("BGREWRITEAOF", DANGEROUS),
  ("REPLICAOF", DANGEROUS),
  ("SLAVEOF", DANGEROUS),
  ("FAILOVER", DANGEROUS),
  ("CLUSTER", DANGEROUS),
  ("ACL", DANGEROUS),
  ("MODULE", DANGEROUS),
  ("MONITOR", DANGEROUS),
  ("CLIENT", ADMIN),
  ("COMMAND", ADMIN),
  ("INFO", ADMIN),
  ("ROLE", ADMIN),
  ("SLOWLOG", ADMIN),
  ("LATENCY", ADMIN),
  ("MEMORY", ADMIN),
  ("FUNCTION", SCRIPTING),
  ("SCRIPT", SCRIPTING),
  ("AUTH", CONNECTION),
  ("HELLO", CONNECTION),
  ("PING", CONNECTION),
  ("ECHO", CONNECTION),
  ("SELECT", CONNECTION),
  ("QUIT", CONNECTION),
  ("RESET", CONNECTION),
  ("MULTI", TRANSACTION),
  ("EXEC", TRANSACTION),
  ("DISCARD", TRANSACTION),
  ("WATCH", TRANSACTION),
  ("UNWATCH", TRANSACTION),
  ("SUBSCRIBE", PUBSUB),
  ("UNSUBSCRIBE", PUBSUB),
  ("PSUBSCRIBE", PUBSUB),
  ("PUNSUBSCRIBE", PUBSUB),
  ("PUBLISH", PUBSUB),
  ("PUBSUB", PUBSUB),
  ("SSUBSCRIBE", PUBSUB),
  ("SUNSUBSCRIBE", PUBSUB),
  ("SPUBLISH", PUBSUB),
  ("EVAL", SCRIPTING),
  ("EVALSHA", SCRIPTING),
  ("EVAL_RO", SCRIPTING),
  ("EVALSHA_RO", SCRIPTING),
  ("FCALL", SCRIPTING),
  ("FCALL_RO", SCRIPTING),
];

/// Categories one command belongs to.
#[must_use]
pub fn command_category_li(name: &[u8]) -> &'static [CommandCategory] {
  COMMAND_TABLE
    .iter()
    .find(|(known, _)| name.eq_ignore_ascii_case(known.as_bytes()))
    .map_or(&[], |(_, category_li)| *category_li)
}
