//! Static Valkey command capability table and zero-allocation dispatcher lookup.

pub mod client;
pub(crate) mod info;
pub(crate) mod server;
mod table;

use core::{cmp::Ordering, iter::once, result::Result as CoreResult};

use anydb_valkey_proto::{CommandSpec, command_spec};
use table::CMD_TABLE;

use crate::Failure;

/// Typed identifier for every command or subcommand executable by the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CmdId {
  Append,
  BitCount,
  BitField,
  BitFieldRo,
  BitOp,
  BitPos,
  Blmove,
  Blmpop,
  Blpop,
  Brpop,
  Brpoplpush,
  Bzmpop,
  Bzpopmax,
  Bzpopmin,
  Command,
  CommandCount,
  CommandDocs,
  CommandGetKeys,
  CommandGetKeysAndFlags,
  CommandHelp,
  CommandInfo,
  CommandList,
  Copy,
  DbSize,
  Decr,
  DecrBy,
  Del,
  DelEx,
  DelIfEq,
  Discard,
  Dump,
  Eval,
  EvalSha,
  EvalShaRo,
  EvalRo,
  Exec,
  Exists,
  Expire,
  ExpireAt,
  ExpireTime,
  Fcall,
  FcallRo,
  FlushDb,
  FunctionDelete,
  FunctionDump,
  FunctionFlush,
  FunctionHelp,
  FunctionKill,
  FunctionList,
  FunctionLoad,
  FunctionRestore,
  FunctionStats,
  Get,
  GetBit,
  GetDel,
  GetEx,
  GetRange,
  GetSet,
  GeoAdd,
  GeoDist,
  GeoHash,
  GeoPos,
  GeoRadius,
  GeoRadiusByMember,
  GeoRadiusByMemberRo,
  GeoRadiusRo,
  GeoSearch,
  GeoSearchStore,
  Hdel,
  Hexists,
  Hexpire,
  HexpireAt,
  HexpireTime,
  Hget,
  Hgetall,
  Hgetdel,
  HgetEx,
  Hincrby,
  Hincrbyfloat,
  Hkeys,
  Hlen,
  Hmget,
  Hmset,
  Hpersist,
  Hpexpire,
  HpexpireAt,
  HpexpireTime,
  Hpttl,
  Hrandfield,
  Hscan,
  Hset,
  HsetEx,
  Hsetnx,
  Hstrlen,
  Httl,
  Hvals,
  Incr,
  IncrBy,
  IncrByFloat,
  IncrEx,
  Info,
  Keys,
  Lcs,
  Lindex,
  Linsert,
  Llen,
  Lmove,
  Lmpop,
  Lpop,
  Lpos,
  Lpush,
  LpushX,
  Lrange,
  Lrem,
  Lset,
  Ltrim,
  Mget,
  Mset,
  MsetEx,
  MsetNx,
  Multi,
  Persist,
  Pexpire,
  PexpireAt,
  PexpireTime,
  Pfadd,
  Pfcount,
  Pfmerge,
  Phdel,
  Phget,
  Phgetall,
  Phmget,
  Phmset,
  Phpathcount,
  Phpathdel,
  Phpathexists,
  Phpathscan,
  Phprefixes,
  Phscan,
  Phset,
  Ping,
  PsetEx,
  Pttl,
  RandomKey,
  Rename,
  RenameNx,
  Restore,
  Role,
  Rpop,
  Rpoplpush,
  Rpush,
  RpushX,
  Sadd,
  Scan,
  Scard,
  ScriptExists,
  ScriptFlush,
  ScriptHelp,
  ScriptKill,
  ScriptLoad,
  ScriptShow,
  Sdiff,
  SdiffStore,
  Select,
  Set,
  SetBit,
  SetEx,
  SetNx,
  SetRange,
  Sinter,
  SinterCard,
  SinterStore,
  Sismember,
  Smembers,
  Smismember,
  Smove,
  Sort,
  SortRo,
  Spop,
  Srandmember,
  Srem,
  Sscan,
  Strlen,
  Substr,
  Sunion,
  SunionStore,
  Time,
  Ttl,
  Type,
  Unlink,
  Unwatch,
  Watch,
  Xack,
  XackDel,
  Xadd,
  XautoClaim,
  Xclaim,
  Xdel,
  Xdelex,
  XgroupCreate,
  XgroupCreateConsumer,
  XgroupDelConsumer,
  XgroupDestroy,
  XgroupHelp,
  XgroupSetId,
  XinfoConsumers,
  XinfoGroups,
  XinfoHelp,
  XinfoStream,
  Xlen,
  Xpending,
  Xrange,
  Xread,
  XreadGroup,
  XrevRange,
  XsetId,
  Xtrim,
  Zadd,
  Zcard,
  Zcount,
  Zdiff,
  ZdiffStore,
  ZincrBy,
  Zinter,
  ZinterCard,
  ZinterStore,
  ZlexCount,
  Zmpop,
  Zmscore,
  ZpopMax,
  ZpopMin,
  ZrandMember,
  Zrange,
  ZrangeByLex,
  ZrangeByScore,
  ZrangeStore,
  Zrank,
  Zrem,
  ZremRangeByLex,
  ZremRangeByRank,
  ZremRangeByScore,
  ZrevRange,
  ZrevRangeByLex,
  ZrevRangeByScore,
  ZrevRank,
  Zscan,
  Zscore,
  Zunion,
  ZunionStore,
}

/// Execution entry point requesting command resolution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry {
  /// Client connection session command.
  Session,
  /// Nested `redis.call` / `redis.pcall` from inside a Lua script.
  Script,
  /// Replicated write stream command from an upstream primary.
  Replica,
}

impl Entry {
  const fn flag(self) -> EntryFlags {
    match self {
      Self::Session => EntryFlags::SESSION,
      Self::Script => EntryFlags::SCRIPT,
      Self::Replica => EntryFlags::REPLICA,
    }
  }
}

/// Bit mask declaring allowed entries, mutability and transaction behavior.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct EntryFlags(u8);

impl EntryFlags {
  /// Executable from a client session.
  pub const SESSION: Self = Self(1 << 0);
  /// Executable from inside a Lua script.
  pub const SCRIPT: Self = Self(1 << 1);
  /// Executable during replication log replay.
  pub const REPLICA: Self = Self(1 << 2);
  /// Read-only access (or read-only script/management variant).
  pub const READ: Self = Self(1 << 3);
  /// Mutating access requiring write privileges.
  pub const WRITE: Self = Self(1 << 4);
  /// Session execution avoids opening an outer `Batch::begin` transaction.
  pub const NO_TXN: Self = Self(1 << 5);

  /// Raw bit mask.
  #[inline]
  #[must_use]
  pub const fn bits(self) -> u8 {
    self.0
  }

  /// Whether every bit in `other` is enabled.
  #[inline]
  #[must_use]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Combines two flag masks.
  #[inline]
  #[must_use]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether this capability mutates data.
  #[inline]
  #[must_use]
  pub const fn is_write(self) -> bool {
    self.contains(Self::WRITE)
  }

  /// Whether session dispatch skips creating an outer transaction.
  #[inline]
  #[must_use]
  pub const fn is_no_txn(self) -> bool {
    self.contains(Self::NO_TXN)
  }
}

/// Declarative key extraction rule matching the engine's current execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyExtract {
  /// Command accesses no data keys directly.
  None,
  /// Single key located at argument index `0` (after the command name).
  First,
  /// Keys repeat from argument index `0` with the given stride (`1` or `2`).
  All { step: u8 },
  /// Argument `count_idx` holds the key count; keys begin at `first_key`.
  NumKeys { count_idx: u8, first_key: u8 },
}

/// Static descriptor binding an engine capability to its proto command key.
///
/// Arity and protocol flags stay in [`CommandSpec`] inside `anydb_valkey_proto`
/// rather than being duplicated here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CmdDesc {
  /// Uppercase protocol catalogue key; subcommands use `CONTAINER|SUBCOMMAND`.
  pub name: &'static [u8],
  /// Typed dispatch identifier.
  pub id: CmdId,
  /// Allowed entry points, read/write attribute and outer transaction flag.
  pub flags: EntryFlags,
  /// Key extraction rule used for access checks and command introspection.
  pub keys: KeyExtract,
}

impl CmdDesc {
  /// Whether this command may be executed through `entry`.
  #[inline]
  #[must_use]
  pub const fn allows(self, entry: Entry) -> bool {
    self.flags.contains(entry.flag())
  }

  /// Returns the subcommand name after `|`, if this entry is a subcommand.
  #[must_use]
  pub fn sub(&self) -> Option<&'static [u8]> {
    let pos = self.name.iter().position(|&b| b == b'|')?;
    Some(&self.name[pos + 1..])
  }

  /// Looks up the corresponding protocol metadata in `anydb_valkey_proto`.
  #[must_use]
  pub fn spec(&self) -> Option<&'static CommandSpec> {
    command_spec(self.name)
  }
}

/// Validated command descriptor paired with its protocol specification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedCmd {
  pub desc: &'static CmdDesc,
  pub spec: &'static CommandSpec,
}

/// Reason command resolution failed before opening a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolveErr {
  /// Command name is not supported (or `PING` received more than one argument).
  Unsupported,
  /// Missing/unknown subcommand or argument count outside the protocol arity.
  Syntax,
  /// Command exists in the engine but is forbidden on the requested entry.
  NotAllowed,
}

impl From<ResolveErr> for Failure {
  fn from(err: ResolveErr) -> Self {
    match err {
      ResolveErr::Unsupported | ResolveErr::NotAllowed => Self::Command("ERR unsupported command"),
      ResolveErr::Syntax => Self::Command("ERR syntax error"),
    }
  }
}

/// Iterates over every executable command descriptor in ascending ASCII order.
pub fn commands() -> impl ExactSizeIterator<Item = &'static CmdDesc> {
  CMD_TABLE.iter()
}

/// Returns whether `name` is a connection-level control command handled by `wire`.
#[inline]
#[must_use]
pub fn is_control_cmd(name: &[u8]) -> bool {
  name.eq_ignore_ascii_case(b"AUTH") || name.eq_ignore_ascii_case(b"HELLO")
}

/// Returns whether `name` names a supported container command with subcommands.
#[inline]
pub(crate) fn is_container(name: &[u8]) -> bool {
  name.eq_ignore_ascii_case(b"SCRIPT")
    || name.eq_ignore_ascii_case(b"FUNCTION")
    || name.eq_ignore_ascii_case(b"XGROUP")
    || name.eq_ignore_ascii_case(b"XINFO")
}

fn cmp_upper_ci(table_name: &[u8], mut query: impl Iterator<Item = u8>) -> Ordering {
  for &stored in table_name {
    let Some(byte) = query.next() else {
      return Ordering::Greater;
    };
    let ord = stored.cmp(&byte.to_ascii_uppercase());
    if ord != Ordering::Equal {
      return ord;
    }
  }
  if query.next().is_some() {
    Ordering::Less
  } else {
    Ordering::Equal
  }
}

fn lookup(name: &[u8]) -> Option<&'static CmdDesc> {
  if name.contains(&b'|') {
    return None;
  }
  CMD_TABLE
    .binary_search_by(|desc| cmp_upper_ci(desc.name, name.iter().copied()))
    .ok()
    .map(|idx| &CMD_TABLE[idx])
}

fn lookup_sub(container: &[u8], sub: &[u8]) -> Option<&'static CmdDesc> {
  CMD_TABLE
    .binary_search_by(|desc| {
      cmp_upper_ci(
        desc.name,
        container
          .iter()
          .copied()
          .chain(once(b'|'))
          .chain(sub.iter().copied()),
      )
    })
    .ok()
    .map(|idx| &CMD_TABLE[idx])
}

/// Resolves and validates a command or container subcommand without allocating.
///
/// `arg_cnt` is the number of arguments after the command name (including the
/// subcommand token when `name` is a container such as `SCRIPT` or `FUNCTION`).
pub fn resolve(
  entry: Entry,
  name: &[u8],
  sub: Option<&[u8]>,
  arg_cnt: usize,
) -> CoreResult<ResolvedCmd, ResolveErr> {
  if name.eq_ignore_ascii_case(b"COMMAND") {
    if !matches!(entry, Entry::Session) {
      return Err(ResolveErr::NotAllowed);
    }
    let desc = match sub {
      None => lookup(name).ok_or(ResolveErr::Unsupported)?,
      Some(sub_name) => lookup_sub(name, sub_name).ok_or(ResolveErr::Syntax)?,
    };
    if !desc.allows(entry) {
      return Err(ResolveErr::NotAllowed);
    }
    let spec = desc.spec().ok_or(ResolveErr::Unsupported)?;
    if !spec.accepts_arg_cnt(arg_cnt + 1) {
      return Err(ResolveErr::Syntax);
    }
    return Ok(ResolvedCmd { desc, spec });
  }
  if is_container(name) {
    let allow_non_session = (matches!(entry, Entry::Script) && name.eq_ignore_ascii_case(b"XINFO"))
      || (matches!(entry, Entry::Script | Entry::Replica) && name.eq_ignore_ascii_case(b"XGROUP"));
    if !matches!(entry, Entry::Session) && !allow_non_session {
      return Err(ResolveErr::NotAllowed);
    }
    let sub_name = sub.ok_or(ResolveErr::Syntax)?;
    let desc = lookup_sub(name, sub_name).ok_or(ResolveErr::Syntax)?;
    if !desc.allows(entry) {
      return Err(ResolveErr::NotAllowed);
    }
    let spec = desc.spec().ok_or(ResolveErr::Unsupported)?;
    if !spec.accepts_arg_cnt(arg_cnt + 1) {
      return Err(ResolveErr::Syntax);
    }
    return Ok(ResolvedCmd { desc, spec });
  }
  let desc = lookup(name).ok_or(ResolveErr::Unsupported)?;
  if !desc.allows(entry) {
    return Err(ResolveErr::NotAllowed);
  }
  let spec = desc.spec().ok_or(ResolveErr::Unsupported)?;
  if !spec.accepts_arg_cnt(arg_cnt + 1) {
    return Err(ResolveErr::Syntax);
  }
  if matches!(desc.id, CmdId::Ping) && arg_cnt > 1 {
    return Err(ResolveErr::Unsupported);
  }
  Ok(ResolvedCmd { desc, spec })
}
