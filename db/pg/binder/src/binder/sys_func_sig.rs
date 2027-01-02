//! Signatures, arity validation and target coercion for PostgreSQL system functions.

use anydb_expr::FuncSig;
use anydb_spi_type::SqlType;

use super::sys_func::PgSysFunc;

impl PgSysFunc {
  /// Minimal signature used for overload resolution.
  pub(crate) const fn signature(self) -> FuncSig {
    match self {
      Self::Version => FuncSig {
        arg_li: &[],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::CurrentDatabase => FuncSig {
        arg_li: &[],
        ret: SqlType::Name,
        variadic: false,
      },
      Self::CurrentCatalog => FuncSig {
        arg_li: &[],
        ret: SqlType::Name,
        variadic: false,
      },
      Self::CurrentSchema => FuncSig {
        arg_li: &[],
        ret: SqlType::Name,
        variadic: false,
      },
      Self::CurrentSchemas => FuncSig {
        arg_li: &[SqlType::Bool],
        ret: SqlType::NameArray,
        variadic: false,
      },
      Self::CurrentUser => FuncSig {
        arg_li: &[],
        ret: SqlType::Name,
        variadic: false,
      },
      Self::SessionUser => FuncSig {
        arg_li: &[],
        ret: SqlType::Name,
        variadic: false,
      },
      Self::CurrentRole => FuncSig {
        arg_li: &[],
        ret: SqlType::Name,
        variadic: false,
      },
      Self::CurrentOrg => FuncSig {
        arg_li: &[],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::CurrentSetting => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::SetConfig => FuncSig {
        arg_li: &[SqlType::Text, SqlType::Text, SqlType::Bool],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgBackendPid => FuncSig {
        arg_li: &[],
        ret: SqlType::Int4,
        variadic: false,
      },
      Self::PgIsInRecovery | Self::PgIsWalReplayPaused => FuncSig {
        arg_li: &[],
        ret: SqlType::Bool,
        variadic: false,
      },
      Self::PgIsOtherTempSchema => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Bool,
        variadic: false,
      },
      Self::PgMyTempSchema => FuncSig {
        arg_li: &[],
        ret: SqlType::Oid,
        variadic: false,
      },
      Self::PgEncodingToChar => FuncSig {
        arg_li: &[SqlType::Int4],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgTablespaceLocation => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgBlockingPids => FuncSig {
        arg_li: &[SqlType::Int4],
        ret: SqlType::Int4Array,
        variadic: false,
      },
      Self::Format => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::FormatType => FuncSig {
        arg_li: &[SqlType::Oid, SqlType::Int4],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgTypeof => FuncSig {
        arg_li: &[SqlType::AnyElement],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::NextVal => FuncSig {
        arg_li: &[SqlType::Regclass],
        ret: SqlType::Int8,
        variadic: false,
      },
      Self::SetVal => FuncSig {
        arg_li: &[SqlType::Regclass, SqlType::Int8],
        ret: SqlType::Int8,
        variadic: true,
      },
      Self::ToRegclass => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Regclass,
        variadic: false,
      },
      Self::ToRegtype => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Regtype,
        variadic: false,
      },
      Self::ToRegproc => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Regproc,
        variadic: false,
      },
      Self::ToRegprocedure => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Regprocedure,
        variadic: false,
      },
      Self::ToRegrole => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Regrole,
        variadic: false,
      },
      Self::ToRegnamespace => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Regnamespace,
        variadic: false,
      },
      Self::PgGetExpr => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::Oid],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::PgGetIndexdef => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::PgGetConstraintdef => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::PgGetReplicaIdentityIndex => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Oid,
        variadic: false,
      },
      Self::PgGetTriggerdef => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::PgGetRuledef => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::PgGetPartkeydef => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgGetPartbounddef => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgGetFunctiondef => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgGetFunctionArguments => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgGetFunctionIdentityArguments => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgGetFunctionResult => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgGetStatisticsobjdef => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgGetViewdef => FuncSig {
        arg_li: &[SqlType::AnyElement],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::PgGetUserbyid => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Name,
        variadic: false,
      },
      Self::QuoteIdent => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::QuoteLiteral => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::ObjDescription => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Text,
        variadic: true,
      },
      Self::ShobjDescription => FuncSig {
        arg_li: &[SqlType::Oid, SqlType::Text],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::ColDescription => FuncSig {
        arg_li: &[SqlType::Oid, SqlType::Int4],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::PgRelationFilenode => FuncSig {
        arg_li: &[SqlType::Regclass],
        ret: SqlType::Oid,
        variadic: false,
      },
      Self::PgRelationSize => FuncSig {
        arg_li: &[SqlType::Regclass],
        ret: SqlType::Int8,
        variadic: true,
      },
      Self::PgTableSize | Self::PgTotalRelationSize | Self::PgIndexesSize => FuncSig {
        arg_li: &[SqlType::Regclass],
        ret: SqlType::Int8,
        variadic: false,
      },
      Self::PgDatabaseSize => FuncSig {
        arg_li: &[SqlType::AnyElement],
        ret: SqlType::Int8,
        variadic: false,
      },
      Self::PgTablespaceSize => FuncSig {
        arg_li: &[SqlType::AnyElement],
        ret: SqlType::Int8,
        variadic: false,
      },
      Self::PgSizePretty => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Text,
        variadic: false,
      },
      Self::HasTablePrivilege | Self::HasAnyColumnPrivilege | Self::HasColumnPrivilege => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::Text],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::HasDatabasePrivilege => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::Text],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::HasSchemaPrivilege => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::Text],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::HasFunctionPrivilege => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::Text],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::HasSequencePrivilege => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::Text],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::PgHasRole => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::AnyElement],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::HasParameterPrivilege => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::Text],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::PgRelationIsUpdatable => FuncSig {
        arg_li: &[SqlType::AnyElement, SqlType::Bool],
        ret: SqlType::Int4,
        variadic: false,
      },
      Self::ParseIdent => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::TextArray,
        variadic: true,
      },
      Self::PgRelationIsPublishable
      | Self::PgTableIsVisible
      | Self::PgTypeIsVisible
      | Self::PgFunctionIsVisible => FuncSig {
        arg_li: &[SqlType::Oid],
        ret: SqlType::Bool,
        variadic: false,
      },
      Self::PgAdvisoryLock => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Void,
        variadic: true,
      },
      Self::PgTryAdvisoryLock => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::PgAdvisoryUnlock => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::PgAdvisoryUnlockAll => FuncSig {
        arg_li: &[],
        ret: SqlType::Bool,
        variadic: false,
      },
      Self::PgAdvisoryXactLock => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Void,
        variadic: true,
      },
      Self::PgTryAdvisoryXactLock => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::PgAdvisoryLockShared | Self::PgAdvisoryXactLockShared => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Void,
        variadic: true,
      },
      Self::PgTryAdvisoryLockShared | Self::PgTryAdvisoryXactLockShared => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::PgAdvisoryUnlockShared => FuncSig {
        arg_li: &[SqlType::Int8],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::PgListeningChannels => FuncSig {
        arg_li: &[],
        ret: SqlType::TextArray,
        variadic: false,
      },
      Self::PgCancelBackend => FuncSig {
        arg_li: &[SqlType::Int4],
        ret: SqlType::Bool,
        variadic: false,
      },
      Self::PgTerminateBackend => FuncSig {
        arg_li: &[SqlType::Int4],
        ret: SqlType::Bool,
        variadic: true,
      },
      Self::HashText => FuncSig {
        arg_li: &[SqlType::Text],
        ret: SqlType::Int4,
        variadic: false,
      },
      Self::HashTextExtended => FuncSig {
        arg_li: &[SqlType::Text, SqlType::Int8],
        ret: SqlType::Int8,
        variadic: false,
      },
      Self::AclExplode => FuncSig {
        arg_li: &[SqlType::AclItemArray],
        ret: SqlType::Record,
        variadic: false,
      },
      Self::AnydbCronCmd | Self::AnydbCronDb => FuncSig {
        arg_li: &[SqlType::Bytea],
        ret: SqlType::Text,
        variadic: false,
      },
    }
  }

  /// Validates a variadic argument count.
  pub(crate) const fn variadic_arg_count_valid(self, arg_cnt: usize) -> bool {
    match self {
      Self::CurrentSetting
      | Self::PgGetConstraintdef
      | Self::PgGetTriggerdef
      | Self::PgGetRuledef
      | Self::PgGetViewdef
      | Self::ObjDescription
      | Self::PgRelationSize => arg_cnt >= 1 && arg_cnt <= 2,
      Self::PgGetExpr => arg_cnt >= 2 && arg_cnt <= 3,
      Self::PgGetIndexdef => arg_cnt >= 1 && arg_cnt <= 3,
      Self::HasTablePrivilege
      | Self::HasAnyColumnPrivilege
      | Self::HasDatabasePrivilege
      | Self::HasSchemaPrivilege
      | Self::HasFunctionPrivilege
      | Self::HasSequencePrivilege
      | Self::HasParameterPrivilege
      | Self::PgHasRole => arg_cnt >= 2 && arg_cnt <= 3,
      Self::HasColumnPrivilege => arg_cnt >= 3 && arg_cnt <= 4,
      Self::ParseIdent => arg_cnt >= 1 && arg_cnt <= 2,
      Self::PgRelationIsUpdatable => arg_cnt == 2,
      Self::PgAdvisoryLock
      | Self::PgTryAdvisoryLock
      | Self::PgAdvisoryUnlock
      | Self::PgAdvisoryXactLock
      | Self::PgTryAdvisoryXactLock
      | Self::PgAdvisoryLockShared
      | Self::PgTryAdvisoryLockShared
      | Self::PgAdvisoryUnlockShared
      | Self::PgAdvisoryXactLockShared
      | Self::PgTryAdvisoryXactLockShared => arg_cnt >= 1 && arg_cnt <= 2,
      Self::Format => arg_cnt >= 1,
      Self::PgTerminateBackend => arg_cnt >= 1 && arg_cnt <= 2,
      Self::SetVal => arg_cnt >= 2 && arg_cnt <= 3,
      Self::PgListeningChannels => arg_cnt == 0,
      _ => true,
    }
  }

  /// Declared target type of argument `index`.
  pub(crate) const fn arg_target(self, index: usize, arg_cnt: usize) -> Option<SqlType> {
    match (self, index) {
      (Self::Format, 0) => Some(SqlType::Text),
      (Self::Format, _) => Some(SqlType::AnyElement),
      (Self::PgTerminateBackend, 0) => Some(SqlType::Int4),
      (Self::PgTerminateBackend, 1) => Some(SqlType::Int8),
      (Self::SetVal, 0) => Some(SqlType::Regclass),
      (Self::SetVal, 1) => Some(SqlType::Int8),
      (Self::SetVal, 2) => Some(SqlType::Bool),
      (Self::CurrentSetting, 0) => Some(SqlType::Text),
      (Self::CurrentSetting, 1) => Some(SqlType::Bool),
      (Self::PgGetExpr, 0) => Some(SqlType::AnyElement),
      (Self::PgGetExpr, 1) => Some(SqlType::Oid),
      (Self::PgGetExpr, 2) => Some(SqlType::Bool),
      (Self::PgGetIndexdef, 0) => Some(SqlType::Oid),
      (Self::PgGetIndexdef, 1) => Some(SqlType::Int4),
      (Self::PgGetIndexdef, 2) => Some(SqlType::Bool),
      (
        Self::PgGetConstraintdef | Self::PgGetTriggerdef | Self::PgGetRuledef | Self::PgGetViewdef,
        1,
      ) => Some(SqlType::Bool),
      (Self::ObjDescription, 0) => Some(SqlType::Oid),
      (Self::ObjDescription, 1) => Some(SqlType::Text),
      (Self::PgRelationSize, 0) => Some(SqlType::Regclass),
      (Self::PgRelationSize, 1) => Some(SqlType::Text),
      (
        Self::HasTablePrivilege
        | Self::HasAnyColumnPrivilege
        | Self::HasColumnPrivilege
        | Self::HasDatabasePrivilege
        | Self::HasSchemaPrivilege
        | Self::HasFunctionPrivilege
        | Self::HasSequencePrivilege
        | Self::HasParameterPrivilege
        | Self::PgHasRole,
        idx,
      ) => {
        if idx + 1 == arg_cnt {
          Some(SqlType::Text)
        } else {
          Some(SqlType::AnyElement)
        }
      }
      (
        Self::PgAdvisoryLock
        | Self::PgTryAdvisoryLock
        | Self::PgAdvisoryUnlock
        | Self::PgAdvisoryXactLock
        | Self::PgTryAdvisoryXactLock
        | Self::PgAdvisoryLockShared
        | Self::PgTryAdvisoryLockShared
        | Self::PgAdvisoryUnlockShared
        | Self::PgAdvisoryXactLockShared
        | Self::PgTryAdvisoryXactLockShared,
        _,
      ) => Some(if arg_cnt == 2 {
        SqlType::Int4
      } else {
        SqlType::Int8
      }),
      (Self::PgRelationIsUpdatable, 0) => Some(SqlType::Regclass),
      (Self::PgRelationIsUpdatable, 1) => Some(SqlType::Bool),
      (Self::ParseIdent, 0) => Some(SqlType::Text),
      (Self::ParseIdent, 1) => Some(SqlType::Bool),
      (Self::AclExplode, 0) => None,
      _ => {
        let sig = self.signature();
        if index >= sig.arg_li.len() {
          return None;
        }
        Some(sig.arg_li[index])
      }
    }
  }
}
