//! Storage operation classification mapping unified command ids to executors.

use super::{
  bit::BitCmd,
  collection::{CollectionCmd, HashCmd, ListCmd, SetCmd, ZsetCmd},
  dump::DumpCmd,
  expire::{ExpireCmd, ExpireQueryCmd},
  geo::GeoCmd,
  hash::HashOpCmd,
  hash_ttl::HashTtlCmd,
  hll::HllCmd,
  incr::IncrOp,
  key_ops::KeyOpsCmd,
  list_move::ListMoveCmd,
  list_ops::ListOpCmd,
  pathhash::PathHashCmd,
  set_alg::SetAlgCmd,
  set_ops::SetOpsCmd,
  sort::SortCmd,
  stream::StreamCmd,
  stream_group::StreamGroupCmd,
  string_cond::StringCondCmd,
  string_range::StringRangeCmd,
  zset_alg::ZsetAlgCmd,
  zset_ops::ZsetOpCmd,
  zset_range::ZsetRangeCmd,
};
use crate::cmd::CmdId;

#[derive(Clone, Copy)]
pub(super) enum MultiOp {
  Mget,
  Exists,
  Del,
}

#[derive(Clone, Copy)]
pub(super) enum StorageOp {
  Get,
  Set,
  Mset,
  MsetEx,
  MsetNx,
  Lcs,
  Multi(MultiOp),
  Expire(ExpireCmd),
  ExpireQuery(ExpireQueryCmd),
  Geo(GeoCmd),
  Incr(IncrOp),
  Coll(CollectionCmd),
  Dump(DumpCmd),
  Bit(BitCmd),
  Hll(HllCmd),
  Hash(HashOpCmd),
  HashTtl(HashTtlCmd),
  KeyOps(KeyOpsCmd),
  ListMove(ListMoveCmd),
  ListOp(ListOpCmd),
  PathHash(PathHashCmd),
  SetAlg(SetAlgCmd),
  SetOps(SetOpsCmd),
  Sort(SortCmd),
  Stream(StreamCmd),
  StreamGroup(StreamGroupCmd),
  StringCond(StringCondCmd),
  StringRange(StringRangeCmd),
  ZsetAlg(ZsetAlgCmd),
  ZsetOp(ZsetOpCmd),
  ZsetRange(ZsetRangeCmd),
}

impl StorageOp {
  pub(super) const fn from_id(id: CmdId) -> Option<Self> {
    Some(match id {
      CmdId::Get => Self::Get,
      CmdId::Set => Self::Set,
      CmdId::Mset => Self::Mset,
      CmdId::MsetEx => Self::MsetEx,
      CmdId::MsetNx => Self::MsetNx,
      CmdId::Lcs => Self::Lcs,
      CmdId::Sort => Self::Sort(SortCmd::Sort),
      CmdId::SortRo => Self::Sort(SortCmd::SortRo),
      CmdId::Dump => Self::Dump(DumpCmd::Dump),
      CmdId::Restore => Self::Dump(DumpCmd::Restore),
      CmdId::Type => Self::KeyOps(KeyOpsCmd::Type),
      CmdId::Copy => Self::KeyOps(KeyOpsCmd::Copy),
      CmdId::Rename => Self::KeyOps(KeyOpsCmd::Rename),
      CmdId::RenameNx => Self::KeyOps(KeyOpsCmd::RenameNx),
      CmdId::Xadd => Self::Stream(StreamCmd::Xadd),
      CmdId::Xack => Self::StreamGroup(StreamGroupCmd::Xack),
      CmdId::XackDel => Self::StreamGroup(StreamGroupCmd::XackDel),
      CmdId::XautoClaim => Self::StreamGroup(StreamGroupCmd::XautoClaim),
      CmdId::Xclaim => Self::StreamGroup(StreamGroupCmd::Xclaim),
      CmdId::Xdel => Self::Stream(StreamCmd::Xdel),
      CmdId::Xdelex => Self::Stream(StreamCmd::Xdelex),
      CmdId::XgroupCreate => Self::StreamGroup(StreamGroupCmd::XgroupCreate),
      CmdId::XgroupCreateConsumer => Self::StreamGroup(StreamGroupCmd::XgroupCreateConsumer),
      CmdId::XgroupDelConsumer => Self::StreamGroup(StreamGroupCmd::XgroupDelConsumer),
      CmdId::XgroupDestroy => Self::StreamGroup(StreamGroupCmd::XgroupDestroy),
      CmdId::XgroupHelp => Self::StreamGroup(StreamGroupCmd::XgroupHelp),
      CmdId::XgroupSetId => Self::StreamGroup(StreamGroupCmd::XgroupSetId),
      CmdId::XinfoConsumers => Self::StreamGroup(StreamGroupCmd::XinfoConsumers),
      CmdId::XinfoGroups => Self::StreamGroup(StreamGroupCmd::XinfoGroups),
      CmdId::XinfoHelp => Self::StreamGroup(StreamGroupCmd::XinfoHelp),
      CmdId::XinfoStream => Self::Stream(StreamCmd::XinfoStream),
      CmdId::Xlen => Self::Stream(StreamCmd::Xlen),
      CmdId::Xpending => Self::StreamGroup(StreamGroupCmd::Xpending),
      CmdId::Xrange => Self::Stream(StreamCmd::Xrange),
      CmdId::XrevRange => Self::Stream(StreamCmd::XrevRange),
      CmdId::XsetId => Self::Stream(StreamCmd::XsetId),
      CmdId::Xtrim => Self::Stream(StreamCmd::Xtrim),
      CmdId::Mget => Self::Multi(MultiOp::Mget),
      CmdId::Exists => Self::Multi(MultiOp::Exists),
      CmdId::Del | CmdId::Unlink => Self::Multi(MultiOp::Del),
      CmdId::Ttl => Self::ExpireQuery(ExpireQueryCmd::Ttl),
      CmdId::Pttl => Self::ExpireQuery(ExpireQueryCmd::Pttl),
      CmdId::ExpireTime => Self::ExpireQuery(ExpireQueryCmd::ExpireTime),
      CmdId::PexpireTime => Self::ExpireQuery(ExpireQueryCmd::PexpireTime),
      CmdId::Expire => Self::Expire(ExpireCmd::Expire),
      CmdId::ExpireAt => Self::Expire(ExpireCmd::ExpireAt),
      CmdId::Pexpire => Self::Expire(ExpireCmd::Pexpire),
      CmdId::PexpireAt => Self::Expire(ExpireCmd::PexpireAt),
      CmdId::Persist => Self::Expire(ExpireCmd::Persist),
      CmdId::Incr => Self::Incr(IncrOp::Incr),
      CmdId::Decr => Self::Incr(IncrOp::Decr),
      CmdId::IncrBy => Self::Incr(IncrOp::IncrBy),
      CmdId::DecrBy => Self::Incr(IncrOp::DecrBy),
      CmdId::IncrByFloat => Self::Incr(IncrOp::IncrByFloat),
      CmdId::IncrEx => Self::Incr(IncrOp::IncrEx),
      CmdId::GeoAdd => Self::Geo(GeoCmd::Add),
      CmdId::GeoDist => Self::Geo(GeoCmd::Dist),
      CmdId::GeoHash => Self::Geo(GeoCmd::Hash),
      CmdId::GeoPos => Self::Geo(GeoCmd::Pos),
      CmdId::GeoRadius => Self::Geo(GeoCmd::Radius),
      CmdId::GeoRadiusByMember => Self::Geo(GeoCmd::RadiusByMember),
      CmdId::GeoRadiusByMemberRo => Self::Geo(GeoCmd::RadiusByMemberRo),
      CmdId::GeoRadiusRo => Self::Geo(GeoCmd::RadiusRo),
      CmdId::GeoSearch => Self::Geo(GeoCmd::Search),
      CmdId::GeoSearchStore => Self::Geo(GeoCmd::SearchStore),
      CmdId::Hset => Self::Coll(CollectionCmd::Hash(HashCmd::Hset)),
      CmdId::Hget => Self::Coll(CollectionCmd::Hash(HashCmd::Hget)),
      CmdId::Hdel => Self::Coll(CollectionCmd::Hash(HashCmd::Hdel)),
      CmdId::Hgetall => Self::Coll(CollectionCmd::Hash(HashCmd::Hgetall)),
      CmdId::Hlen => Self::Coll(CollectionCmd::Hash(HashCmd::Hlen)),
      CmdId::Hexists => Self::Hash(HashOpCmd::Hexists),
      CmdId::Hexpire => Self::HashTtl(HashTtlCmd::Hexpire),
      CmdId::HexpireAt => Self::HashTtl(HashTtlCmd::HexpireAt),
      CmdId::HexpireTime => Self::HashTtl(HashTtlCmd::HexpireTime),
      CmdId::Hgetdel => Self::Hash(HashOpCmd::Hgetdel),
      CmdId::HgetEx => Self::HashTtl(HashTtlCmd::HgetEx),
      CmdId::Hincrby => Self::Hash(HashOpCmd::Hincrby),
      CmdId::Hincrbyfloat => Self::Hash(HashOpCmd::Hincrbyfloat),
      CmdId::Hkeys => Self::Hash(HashOpCmd::Hkeys),
      CmdId::Hmget => Self::Hash(HashOpCmd::Hmget),
      CmdId::Hmset => Self::Hash(HashOpCmd::Hmset),
      CmdId::Hpersist => Self::HashTtl(HashTtlCmd::Hpersist),
      CmdId::Hpexpire => Self::HashTtl(HashTtlCmd::Hpexpire),
      CmdId::HpexpireAt => Self::HashTtl(HashTtlCmd::HpexpireAt),
      CmdId::HpexpireTime => Self::HashTtl(HashTtlCmd::HpexpireTime),
      CmdId::Hpttl => Self::HashTtl(HashTtlCmd::Hpttl),
      CmdId::Hrandfield => Self::Hash(HashOpCmd::Hrandfield),
      CmdId::Hscan => Self::Hash(HashOpCmd::Hscan),
      CmdId::HsetEx => Self::HashTtl(HashTtlCmd::HsetEx),
      CmdId::Hsetnx => Self::Hash(HashOpCmd::Hsetnx),
      CmdId::Hstrlen => Self::Hash(HashOpCmd::Hstrlen),
      CmdId::Httl => Self::HashTtl(HashTtlCmd::Httl),
      CmdId::Hvals => Self::Hash(HashOpCmd::Hvals),
      CmdId::Lpush => Self::Coll(CollectionCmd::List(ListCmd::Lpush)),
      CmdId::Rpush => Self::Coll(CollectionCmd::List(ListCmd::Rpush)),
      CmdId::Lpop => Self::Coll(CollectionCmd::List(ListCmd::Lpop)),
      CmdId::Rpop => Self::Coll(CollectionCmd::List(ListCmd::Rpop)),
      CmdId::Lrange => Self::Coll(CollectionCmd::List(ListCmd::Lrange)),
      CmdId::Llen => Self::Coll(CollectionCmd::List(ListCmd::Llen)),
      CmdId::Lmove => Self::ListMove(ListMoveCmd::Lmove),
      CmdId::Lmpop => Self::ListMove(ListMoveCmd::Lmpop),
      CmdId::Rpoplpush => Self::ListMove(ListMoveCmd::Rpoplpush),
      CmdId::Lindex => Self::ListOp(ListOpCmd::Lindex),
      CmdId::Linsert => Self::ListOp(ListOpCmd::Linsert),
      CmdId::Lpos => Self::ListOp(ListOpCmd::Lpos),
      CmdId::LpushX => Self::ListOp(ListOpCmd::LpushX),
      CmdId::RpushX => Self::ListOp(ListOpCmd::RpushX),
      CmdId::Lrem => Self::ListOp(ListOpCmd::Lrem),
      CmdId::Lset => Self::ListOp(ListOpCmd::Lset),
      CmdId::Ltrim => Self::ListOp(ListOpCmd::Ltrim),
      CmdId::Sadd => Self::Coll(CollectionCmd::Set(SetCmd::Sadd)),
      CmdId::Srem => Self::Coll(CollectionCmd::Set(SetCmd::Srem)),
      CmdId::Smembers => Self::Coll(CollectionCmd::Set(SetCmd::Smembers)),
      CmdId::Sismember => Self::Coll(CollectionCmd::Set(SetCmd::Sismember)),
      CmdId::Scard => Self::Coll(CollectionCmd::Set(SetCmd::Scard)),
      CmdId::Smismember => Self::SetOps(SetOpsCmd::Smismember),
      CmdId::Smove => Self::SetOps(SetOpsCmd::Smove),
      CmdId::Spop => Self::SetOps(SetOpsCmd::Spop),
      CmdId::Srandmember => Self::SetOps(SetOpsCmd::Srandmember),
      CmdId::Sscan => Self::SetOps(SetOpsCmd::Sscan),
      CmdId::Sdiff => Self::SetAlg(SetAlgCmd::Sdiff),
      CmdId::SdiffStore => Self::SetAlg(SetAlgCmd::SdiffStore),
      CmdId::Sinter => Self::SetAlg(SetAlgCmd::Sinter),
      CmdId::SinterCard => Self::SetAlg(SetAlgCmd::SinterCard),
      CmdId::SinterStore => Self::SetAlg(SetAlgCmd::SinterStore),
      CmdId::Sunion => Self::SetAlg(SetAlgCmd::Sunion),
      CmdId::SunionStore => Self::SetAlg(SetAlgCmd::SunionStore),
      CmdId::Zadd => Self::Coll(CollectionCmd::Zset(ZsetCmd::Zadd)),
      CmdId::Zrem => Self::Coll(CollectionCmd::Zset(ZsetCmd::Zrem)),
      CmdId::Zscore => Self::Coll(CollectionCmd::Zset(ZsetCmd::Zscore)),
      CmdId::Zcard => Self::Coll(CollectionCmd::Zset(ZsetCmd::Zcard)),
      CmdId::Zrange => Self::ZsetRange(ZsetRangeCmd::Zrange),
      CmdId::ZrevRange => Self::ZsetRange(ZsetRangeCmd::ZrevRange),
      CmdId::ZrangeByScore => Self::ZsetRange(ZsetRangeCmd::ZrangeByScore),
      CmdId::ZrevRangeByScore => Self::ZsetRange(ZsetRangeCmd::ZrevRangeByScore),
      CmdId::ZrangeByLex => Self::ZsetRange(ZsetRangeCmd::ZrangeByLex),
      CmdId::ZrevRangeByLex => Self::ZsetRange(ZsetRangeCmd::ZrevRangeByLex),
      CmdId::ZrangeStore => Self::ZsetRange(ZsetRangeCmd::ZrangeStore),
      CmdId::Zcount => Self::ZsetRange(ZsetRangeCmd::Zcount),
      CmdId::ZlexCount => Self::ZsetRange(ZsetRangeCmd::ZlexCount),
      CmdId::Zrank => Self::ZsetRange(ZsetRangeCmd::Zrank),
      CmdId::ZrevRank => Self::ZsetRange(ZsetRangeCmd::ZrevRank),
      CmdId::ZremRangeByRank => Self::ZsetRange(ZsetRangeCmd::ZremRangeByRank),
      CmdId::ZremRangeByScore => Self::ZsetRange(ZsetRangeCmd::ZremRangeByScore),
      CmdId::ZremRangeByLex => Self::ZsetRange(ZsetRangeCmd::ZremRangeByLex),
      CmdId::Zdiff => Self::ZsetAlg(ZsetAlgCmd::Zdiff),
      CmdId::ZdiffStore => Self::ZsetAlg(ZsetAlgCmd::ZdiffStore),
      CmdId::Zinter => Self::ZsetAlg(ZsetAlgCmd::Zinter),
      CmdId::ZinterCard => Self::ZsetAlg(ZsetAlgCmd::ZinterCard),
      CmdId::ZinterStore => Self::ZsetAlg(ZsetAlgCmd::ZinterStore),
      CmdId::Zunion => Self::ZsetAlg(ZsetAlgCmd::Zunion),
      CmdId::ZunionStore => Self::ZsetAlg(ZsetAlgCmd::ZunionStore),
      CmdId::ZincrBy => Self::ZsetOp(ZsetOpCmd::ZincrBy),
      CmdId::Zmpop => Self::ZsetOp(ZsetOpCmd::Zmpop),
      CmdId::Zmscore => Self::ZsetOp(ZsetOpCmd::Zmscore),
      CmdId::ZpopMax => Self::ZsetOp(ZsetOpCmd::ZpopMax),
      CmdId::ZpopMin => Self::ZsetOp(ZsetOpCmd::ZpopMin),
      CmdId::ZrandMember => Self::ZsetOp(ZsetOpCmd::ZrandMember),
      CmdId::Zscan => Self::ZsetOp(ZsetOpCmd::Zscan),
      CmdId::GetBit => Self::Bit(BitCmd::GetBit),
      CmdId::SetBit => Self::Bit(BitCmd::SetBit),
      CmdId::BitCount => Self::Bit(BitCmd::BitCount),
      CmdId::BitPos => Self::Bit(BitCmd::BitPos),
      CmdId::BitOp => Self::Bit(BitCmd::BitOp),
      CmdId::BitField => Self::Bit(BitCmd::BitField),
      CmdId::BitFieldRo => Self::Bit(BitCmd::BitFieldRo),
      CmdId::Pfadd => Self::Hll(HllCmd::Pfadd),
      CmdId::Pfcount => Self::Hll(HllCmd::Pfcount),
      CmdId::Pfmerge => Self::Hll(HllCmd::Pfmerge),
      CmdId::Phset => Self::PathHash(PathHashCmd::Phset),
      CmdId::Phget => Self::PathHash(PathHashCmd::Phget),
      CmdId::Phdel => Self::PathHash(PathHashCmd::Phdel),
      CmdId::Phmset => Self::PathHash(PathHashCmd::Phmset),
      CmdId::Phmget => Self::PathHash(PathHashCmd::Phmget),
      CmdId::Phgetall => Self::PathHash(PathHashCmd::Phgetall),
      CmdId::Phscan => Self::PathHash(PathHashCmd::Phscan),
      CmdId::Phpathcount => Self::PathHash(PathHashCmd::Phpathcount),
      CmdId::Phpathdel => Self::PathHash(PathHashCmd::Phpathdel),
      CmdId::Phpathexists => Self::PathHash(PathHashCmd::Phpathexists),
      CmdId::Phpathscan => Self::PathHash(PathHashCmd::Phpathscan),
      CmdId::Phprefixes => Self::PathHash(PathHashCmd::Phprefixes),
      CmdId::GetDel => Self::StringCond(StringCondCmd::GetDel),
      CmdId::GetEx => Self::StringCond(StringCondCmd::GetEx),
      CmdId::GetSet => Self::StringCond(StringCondCmd::GetSet),
      CmdId::SetNx => Self::StringCond(StringCondCmd::SetNx),
      CmdId::SetEx => Self::StringCond(StringCondCmd::SetEx),
      CmdId::PsetEx => Self::StringCond(StringCondCmd::PsetEx),
      CmdId::DelEx => Self::StringCond(StringCondCmd::DelEx),
      CmdId::DelIfEq => Self::StringCond(StringCondCmd::DelIfEq),
      CmdId::Append => Self::StringRange(StringRangeCmd::Append),
      CmdId::GetRange | CmdId::Substr => Self::StringRange(StringRangeCmd::GetRange),
      CmdId::SetRange => Self::StringRange(StringRangeCmd::SetRange),
      CmdId::Strlen => Self::StringRange(StringRangeCmd::Strlen),
      CmdId::Ping
      | CmdId::Command
      | CmdId::CommandCount
      | CmdId::CommandDocs
      | CmdId::CommandGetKeys
      | CmdId::CommandGetKeysAndFlags
      | CmdId::CommandHelp
      | CmdId::CommandInfo
      | CmdId::CommandList
      | CmdId::Info
      | CmdId::Role
      | CmdId::Time
      | CmdId::Select
      | CmdId::Eval
      | CmdId::EvalRo
      | CmdId::EvalSha
      | CmdId::EvalShaRo
      | CmdId::Fcall
      | CmdId::FcallRo
      | CmdId::FlushDb
      | CmdId::DbSize
      | CmdId::Keys
      | CmdId::RandomKey
      | CmdId::Scan
      | CmdId::Xread
      | CmdId::XreadGroup
      | CmdId::Blmove
      | CmdId::Blmpop
      | CmdId::Blpop
      | CmdId::Brpop
      | CmdId::Brpoplpush
      | CmdId::Bzmpop
      | CmdId::Bzpopmax
      | CmdId::Bzpopmin
      | CmdId::ScriptExists
      | CmdId::ScriptFlush
      | CmdId::ScriptHelp
      | CmdId::ScriptKill
      | CmdId::ScriptLoad
      | CmdId::ScriptShow
      | CmdId::FunctionDelete
      | CmdId::FunctionDump
      | CmdId::FunctionFlush
      | CmdId::FunctionHelp
      | CmdId::FunctionKill
      | CmdId::FunctionList
      | CmdId::FunctionLoad
      | CmdId::FunctionRestore
      | CmdId::FunctionStats
      | CmdId::Discard
      | CmdId::Exec
      | CmdId::Multi
      | CmdId::Unwatch
      | CmdId::Watch => return None,
    })
  }
}
