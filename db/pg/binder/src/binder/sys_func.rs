//! PostgreSQL catalog, session and advisory-lock functions.
//!
//! These functions are dialect-specific: the shared expression kernel cannot
//! evaluate them, so the binder emits them as extension calls whose name is
//! resolved by the session host.

use anydb_base::SqlType;
use anydb_expr::FuncSig;
use phf::phf_map;

/// One PostgreSQL system function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum PgSysFunc {
  /// `version`
  Version,
  /// `current_database`
  CurrentDatabase,
  /// `current_catalog`
  CurrentCatalog,
  /// `current_schema`
  CurrentSchema,
  /// `current_schemas`
  CurrentSchemas,
  /// `current_user`
  CurrentUser,
  /// `session_user`
  SessionUser,
  /// `current_role`
  CurrentRole,
  /// `current_tenant`
  CurrentTenant,
  /// `current_setting`
  CurrentSetting,
  /// `set_config`
  SetConfig,
  /// `pg_backend_pid`
  PgBackendPid,
  /// `pg_is_in_recovery`
  PgIsInRecovery,
  /// `pg_is_other_temp_schema`
  PgIsOtherTempSchema,
  /// `pg_encoding_to_char`
  PgEncodingToChar,
  /// `pg_tablespace_location`
  PgTablespaceLocation,
  /// `format`
  Format,
  /// `format_type`
  FormatType,
  /// `pg_typeof`
  PgTypeof,
  /// `nextval`
  NextVal,
  /// `setval`
  SetVal,
  /// `to_regclass`
  ToRegclass,
  /// `pg_get_expr`
  PgGetExpr,
  /// `pg_get_indexdef`
  PgGetIndexdef,
  /// `pg_get_constraintdef`
  PgGetConstraintdef,
  /// `pg_get_triggerdef`
  PgGetTriggerdef,
  /// `pg_get_ruledef`
  PgGetRuledef,
  /// `pg_get_partkeydef`
  PgGetPartkeydef,
  /// `pg_get_partbounddef`
  PgGetPartbounddef,
  /// `pg_get_functiondef`
  PgGetFunctiondef,
  /// `pg_get_function_arguments`
  PgGetFunctionArguments,
  /// `pg_get_function_identity_arguments`
  PgGetFunctionIdentityArguments,
  /// `pg_get_function_result`
  PgGetFunctionResult,
  /// `pg_get_viewdef`
  PgGetViewdef,
  /// `pg_get_userbyid`
  PgGetUserbyid,
  /// `quote_ident`
  QuoteIdent,
  /// `quote_literal`
  QuoteLiteral,
  /// `obj_description`
  ObjDescription,
  /// `shobj_description`
  ShobjDescription,
  /// `col_description`
  ColDescription,
  /// `pg_relation_size`
  PgRelationSize,
  /// `pg_table_size`
  PgTableSize,
  /// `pg_total_relation_size`
  PgTotalRelationSize,
  /// `pg_database_size`
  PgDatabaseSize,
  /// `pg_tablespace_size`
  PgTablespaceSize,
  /// `pg_size_pretty`
  PgSizePretty,
  /// `has_table_privilege`
  HasTablePrivilege,
  /// `has_database_privilege`
  HasDatabasePrivilege,
  /// `has_schema_privilege`
  HasSchemaPrivilege,
  /// `has_function_privilege`
  HasFunctionPrivilege,
  /// `has_sequence_privilege`
  HasSequencePrivilege,
  /// `pg_has_role`
  PgHasRole,
  /// `pg_relation_is_publishable`
  PgRelationIsPublishable,
  /// `pg_advisory_lock`
  PgAdvisoryLock,
  /// `pg_try_advisory_lock`
  PgTryAdvisoryLock,
  /// `pg_advisory_unlock`
  PgAdvisoryUnlock,
  /// `pg_advisory_unlock_all`
  PgAdvisoryUnlockAll,
  /// `pg_advisory_xact_lock`
  PgAdvisoryXactLock,
  /// `pg_try_advisory_xact_lock`
  PgTryAdvisoryXactLock,
  /// `pg_advisory_lock_shared`
  PgAdvisoryLockShared,
  /// `pg_try_advisory_lock_shared`
  PgTryAdvisoryLockShared,
  /// `pg_advisory_unlock_shared`
  PgAdvisoryUnlockShared,
  /// `pg_advisory_xact_lock_shared`
  PgAdvisoryXactLockShared,
  /// `pg_try_advisory_xact_lock_shared`
  PgTryAdvisoryXactLockShared,
  /// `pg_listening_channels`
  PgListeningChannels,
  /// `pg_cancel_backend`
  PgCancelBackend,
  /// `pg_terminate_backend`
  PgTerminateBackend,
  /// `hashtext`
  HashText,
  /// `hashtextextended`
  HashTextExtended,
}

impl PgSysFunc {
  /// SQL name resolved by the session host.
  pub(crate) const fn sql_name(self) -> &'static str {
    match self {
      Self::Version => "version",
      Self::CurrentDatabase => "current_database",
      Self::CurrentCatalog => "current_catalog",
      Self::CurrentSchema => "current_schema",
      Self::CurrentSchemas => "current_schemas",
      Self::CurrentUser => "current_user",
      Self::SessionUser => "session_user",
      Self::CurrentRole => "current_role",
      Self::CurrentTenant => "current_tenant",
      Self::CurrentSetting => "current_setting",
      Self::SetConfig => "set_config",
      Self::PgBackendPid => "pg_backend_pid",
      Self::PgIsInRecovery => "pg_is_in_recovery",
      Self::PgIsOtherTempSchema => "pg_is_other_temp_schema",
      Self::PgEncodingToChar => "pg_encoding_to_char",
      Self::PgTablespaceLocation => "pg_tablespace_location",
      Self::Format => "format",
      Self::FormatType => "format_type",
      Self::PgTypeof => "pg_typeof",
      Self::NextVal => "nextval",
      Self::SetVal => "setval",
      Self::ToRegclass => "to_regclass",
      Self::PgGetExpr => "pg_get_expr",
      Self::PgGetIndexdef => "pg_get_indexdef",
      Self::PgGetConstraintdef => "pg_get_constraintdef",
      Self::PgGetTriggerdef => "pg_get_triggerdef",
      Self::PgGetRuledef => "pg_get_ruledef",
      Self::PgGetPartkeydef => "pg_get_partkeydef",
      Self::PgGetPartbounddef => "pg_get_partbounddef",
      Self::PgGetFunctiondef => "pg_get_functiondef",
      Self::PgGetFunctionArguments => "pg_get_function_arguments",
      Self::PgGetFunctionIdentityArguments => "pg_get_function_identity_arguments",
      Self::PgGetFunctionResult => "pg_get_function_result",
      Self::PgGetViewdef => "pg_get_viewdef",
      Self::PgGetUserbyid => "pg_get_userbyid",
      Self::QuoteIdent => "quote_ident",
      Self::QuoteLiteral => "quote_literal",
      Self::ObjDescription => "obj_description",
      Self::ShobjDescription => "shobj_description",
      Self::ColDescription => "col_description",
      Self::PgRelationSize => "pg_relation_size",
      Self::PgTableSize => "pg_table_size",
      Self::PgTotalRelationSize => "pg_total_relation_size",
      Self::PgDatabaseSize => "pg_database_size",
      Self::PgTablespaceSize => "pg_tablespace_size",
      Self::PgSizePretty => "pg_size_pretty",
      Self::HasTablePrivilege => "has_table_privilege",
      Self::HasDatabasePrivilege => "has_database_privilege",
      Self::HasSchemaPrivilege => "has_schema_privilege",
      Self::HasFunctionPrivilege => "has_function_privilege",
      Self::HasSequencePrivilege => "has_sequence_privilege",
      Self::PgHasRole => "pg_has_role",
      Self::PgRelationIsPublishable => "pg_relation_is_publishable",
      Self::PgAdvisoryLock => "pg_advisory_lock",
      Self::PgTryAdvisoryLock => "pg_try_advisory_lock",
      Self::PgAdvisoryUnlock => "pg_advisory_unlock",
      Self::PgAdvisoryUnlockAll => "pg_advisory_unlock_all",
      Self::PgAdvisoryXactLock => "pg_advisory_xact_lock",
      Self::PgTryAdvisoryXactLock => "pg_try_advisory_xact_lock",
      Self::PgAdvisoryLockShared => "pg_advisory_lock_shared",
      Self::PgTryAdvisoryLockShared => "pg_try_advisory_lock_shared",
      Self::PgAdvisoryUnlockShared => "pg_advisory_unlock_shared",
      Self::PgAdvisoryXactLockShared => "pg_advisory_xact_lock_shared",
      Self::PgTryAdvisoryXactLockShared => "pg_try_advisory_xact_lock_shared",
      Self::PgListeningChannels => "pg_listening_channels",
      Self::PgCancelBackend => "pg_cancel_backend",
      Self::PgTerminateBackend => "pg_terminate_backend",
      Self::HashText => "hashtext",
      Self::HashTextExtended => "hashtextextended",
    }
  }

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
        ret: SqlType::Text,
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
      Self::CurrentTenant => FuncSig {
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
      Self::PgIsInRecovery => FuncSig {
        arg_li: &[],
        ret: SqlType::Bool,
        variadic: false,
      },
      Self::PgIsOtherTempSchema => FuncSig {
        arg_li: &[],
        ret: SqlType::Bool,
        variadic: true,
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
      Self::PgRelationSize => FuncSig {
        arg_li: &[SqlType::Regclass],
        ret: SqlType::Int8,
        variadic: true,
      },
      Self::PgTableSize => FuncSig {
        arg_li: &[SqlType::Regclass],
        ret: SqlType::Int8,
        variadic: false,
      },
      Self::PgTotalRelationSize => FuncSig {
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
      Self::HasTablePrivilege => FuncSig {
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
      Self::PgRelationIsPublishable => FuncSig {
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
    }
  }

  /// Resolves one SQL name.
  pub(crate) fn from_name(name: &str) -> Option<Self> {
    SYS_FUNC_BY_NAME.get(name).copied()
  }

  /// Whether the function is folded to a session constant at binding time.
  pub(crate) const fn is_niladic(self) -> bool {
    matches!(
      self,
      Self::Version
        | Self::CurrentDatabase
        | Self::CurrentCatalog
        | Self::CurrentSchema
        | Self::CurrentUser
        | Self::SessionUser
        | Self::CurrentRole
        | Self::CurrentTenant
        | Self::PgBackendPid
        | Self::PgIsInRecovery
        | Self::PgIsOtherTempSchema
    )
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
      Self::PgGetExpr | Self::PgGetIndexdef => arg_cnt >= 1 && arg_cnt <= 3,
      Self::HasTablePrivilege
      | Self::HasDatabasePrivilege
      | Self::HasSchemaPrivilege
      | Self::HasFunctionPrivilege
      | Self::HasSequencePrivilege
      | Self::PgHasRole => arg_cnt >= 2 && arg_cnt <= 3,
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
        | Self::HasDatabasePrivilege
        | Self::HasSchemaPrivilege
        | Self::HasFunctionPrivilege
        | Self::HasSequencePrivilege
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

/// Whether `name` is one of the dialect system functions.
pub fn is_sys_func_name(name: &str) -> bool {
  PgSysFunc::from_name(&name.to_ascii_lowercase()).is_some()
}

/// SQL-name lookup table.
static SYS_FUNC_BY_NAME: phf::Map<&'static str, PgSysFunc> = phf_map! {
  "version" => PgSysFunc::Version,
  "current_database" => PgSysFunc::CurrentDatabase,
  "current_catalog" => PgSysFunc::CurrentCatalog,
  "current_schema" => PgSysFunc::CurrentSchema,
  "current_schemas" => PgSysFunc::CurrentSchemas,
  "current_user" | "user" => PgSysFunc::CurrentUser,
  "session_user" => PgSysFunc::SessionUser,
  "current_role" => PgSysFunc::CurrentRole,
  "current_tenant" => PgSysFunc::CurrentTenant,
  "current_setting" => PgSysFunc::CurrentSetting,
  "set_config" => PgSysFunc::SetConfig,
  "pg_backend_pid" => PgSysFunc::PgBackendPid,
  "pg_is_in_recovery" => PgSysFunc::PgIsInRecovery,
  "pg_is_other_temp_schema" => PgSysFunc::PgIsOtherTempSchema,
  "pg_encoding_to_char" => PgSysFunc::PgEncodingToChar,
  "pg_tablespace_location" => PgSysFunc::PgTablespaceLocation,
  "format" => PgSysFunc::Format,
  "format_type" => PgSysFunc::FormatType,
  "pg_typeof" => PgSysFunc::PgTypeof,
  "nextval" => PgSysFunc::NextVal,
  "setval" => PgSysFunc::SetVal,
  "to_regclass" => PgSysFunc::ToRegclass,
  "pg_get_expr" => PgSysFunc::PgGetExpr,
  "pg_get_indexdef" => PgSysFunc::PgGetIndexdef,
  "pg_get_constraintdef" => PgSysFunc::PgGetConstraintdef,
  "pg_get_triggerdef" => PgSysFunc::PgGetTriggerdef,
  "pg_get_ruledef" => PgSysFunc::PgGetRuledef,
  "pg_get_partkeydef" => PgSysFunc::PgGetPartkeydef,
  "pg_get_partbounddef" => PgSysFunc::PgGetPartbounddef,
  "pg_get_functiondef" => PgSysFunc::PgGetFunctiondef,
  "pg_get_function_arguments" => PgSysFunc::PgGetFunctionArguments,
  "pg_get_function_identity_arguments" => PgSysFunc::PgGetFunctionIdentityArguments,
  "pg_get_function_result" => PgSysFunc::PgGetFunctionResult,
  "pg_get_viewdef" => PgSysFunc::PgGetViewdef,
  "pg_get_userbyid" => PgSysFunc::PgGetUserbyid,
  "quote_ident" => PgSysFunc::QuoteIdent,
  "quote_literal" => PgSysFunc::QuoteLiteral,
  "obj_description" => PgSysFunc::ObjDescription,
  "shobj_description" => PgSysFunc::ShobjDescription,
  "col_description" => PgSysFunc::ColDescription,
  "pg_relation_size" => PgSysFunc::PgRelationSize,
  "pg_table_size" => PgSysFunc::PgTableSize,
  "pg_total_relation_size" => PgSysFunc::PgTotalRelationSize,
  "pg_database_size" => PgSysFunc::PgDatabaseSize,
  "pg_tablespace_size" => PgSysFunc::PgTablespaceSize,
  "pg_size_pretty" => PgSysFunc::PgSizePretty,
  "has_table_privilege" => PgSysFunc::HasTablePrivilege,
  "has_database_privilege" => PgSysFunc::HasDatabasePrivilege,
  "has_schema_privilege" => PgSysFunc::HasSchemaPrivilege,
  "has_function_privilege" => PgSysFunc::HasFunctionPrivilege,
  "has_sequence_privilege" => PgSysFunc::HasSequencePrivilege,
  "pg_has_role" => PgSysFunc::PgHasRole,
  "pg_relation_is_publishable" => PgSysFunc::PgRelationIsPublishable,
  "pg_advisory_lock" => PgSysFunc::PgAdvisoryLock,
  "pg_try_advisory_lock" => PgSysFunc::PgTryAdvisoryLock,
  "pg_advisory_unlock" => PgSysFunc::PgAdvisoryUnlock,
  "pg_advisory_unlock_all" => PgSysFunc::PgAdvisoryUnlockAll,
  "pg_advisory_xact_lock" => PgSysFunc::PgAdvisoryXactLock,
  "pg_try_advisory_xact_lock" => PgSysFunc::PgTryAdvisoryXactLock,
  "pg_advisory_lock_shared" => PgSysFunc::PgAdvisoryLockShared,
  "pg_try_advisory_lock_shared" => PgSysFunc::PgTryAdvisoryLockShared,
  "pg_advisory_unlock_shared" => PgSysFunc::PgAdvisoryUnlockShared,
  "pg_advisory_xact_lock_shared" => PgSysFunc::PgAdvisoryXactLockShared,
  "pg_try_advisory_xact_lock_shared" => PgSysFunc::PgTryAdvisoryXactLockShared,
  "pg_listening_channels" => PgSysFunc::PgListeningChannels,
  "pg_cancel_backend" => PgSysFunc::PgCancelBackend,
  "pg_terminate_backend" => PgSysFunc::PgTerminateBackend,
  "hashtext" => PgSysFunc::HashText,
  "hashtextextended" => PgSysFunc::HashTextExtended,
};
