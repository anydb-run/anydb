//! PostgreSQL catalog, session and advisory-lock functions.
//!
//! These functions are dialect-specific: the shared expression kernel cannot
//! evaluate them, so the binder emits them as extension calls whose name is
//! resolved by the session host.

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
  /// `current_org`
  CurrentOrg,
  /// `current_setting`
  CurrentSetting,
  /// `set_config`
  SetConfig,
  /// `pg_backend_pid`
  PgBackendPid,
  /// `pg_is_in_recovery`
  PgIsInRecovery,
  /// `pg_is_wal_replay_paused`
  PgIsWalReplayPaused,
  /// `pg_is_other_temp_schema`
  PgIsOtherTempSchema,
  /// `pg_my_temp_schema`
  PgMyTempSchema,
  /// `pg_encoding_to_char`
  PgEncodingToChar,
  /// `pg_tablespace_location`
  PgTablespaceLocation,
  /// `pg_blocking_pids`
  PgBlockingPids,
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
  /// `to_regtype`
  ToRegtype,
  /// `to_regproc`
  ToRegproc,
  /// `to_regprocedure`
  ToRegprocedure,
  /// `to_regrole`
  ToRegrole,
  /// `to_regnamespace`
  ToRegnamespace,
  /// `pg_get_expr`
  PgGetExpr,
  /// `pg_get_indexdef`
  PgGetIndexdef,
  /// `pg_get_constraintdef`
  PgGetConstraintdef,
  /// `pg_get_replica_identity_index`
  PgGetReplicaIdentityIndex,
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
  /// `pg_get_statisticsobjdef`
  PgGetStatisticsobjdef,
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
  /// `pg_relation_filenode`
  PgRelationFilenode,
  /// `pg_relation_size`
  PgRelationSize,
  /// `pg_table_size`
  PgTableSize,
  /// `pg_total_relation_size`
  PgTotalRelationSize,
  /// `pg_indexes_size`
  PgIndexesSize,
  /// `pg_database_size`
  PgDatabaseSize,
  /// `pg_tablespace_size`
  PgTablespaceSize,
  /// `pg_size_pretty`
  PgSizePretty,
  /// `has_table_privilege`
  HasTablePrivilege,
  /// `has_any_column_privilege`
  HasAnyColumnPrivilege,
  /// `has_column_privilege`
  HasColumnPrivilege,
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
  /// `has_parameter_privilege`
  HasParameterPrivilege,
  /// `pg_relation_is_updatable`
  PgRelationIsUpdatable,
  /// `parse_ident`
  ParseIdent,
  /// `pg_relation_is_publishable`
  PgRelationIsPublishable,
  /// `pg_table_is_visible`
  PgTableIsVisible,
  /// `pg_type_is_visible`
  PgTypeIsVisible,
  /// `pg_function_is_visible`
  PgFunctionIsVisible,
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
  /// `aclexplode`
  AclExplode,
  /// `anydb_cron_cmd`
  AnydbCronCmd,
  /// `anydb_cron_db`
  AnydbCronDb,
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
      Self::CurrentOrg => "current_org",
      Self::CurrentSetting => "current_setting",
      Self::SetConfig => "set_config",
      Self::PgBackendPid => "pg_backend_pid",
      Self::PgIsInRecovery => "pg_is_in_recovery",
      Self::PgIsWalReplayPaused => "pg_is_wal_replay_paused",
      Self::PgIsOtherTempSchema => "pg_is_other_temp_schema",
      Self::PgMyTempSchema => "pg_my_temp_schema",
      Self::PgEncodingToChar => "pg_encoding_to_char",
      Self::PgTablespaceLocation => "pg_tablespace_location",
      Self::PgBlockingPids => "pg_blocking_pids",
      Self::Format => "format",
      Self::FormatType => "format_type",
      Self::PgTypeof => "pg_typeof",
      Self::NextVal => "nextval",
      Self::SetVal => "setval",
      Self::ToRegclass => "to_regclass",
      Self::ToRegtype => "to_regtype",
      Self::ToRegproc => "to_regproc",
      Self::ToRegprocedure => "to_regprocedure",
      Self::ToRegrole => "to_regrole",
      Self::ToRegnamespace => "to_regnamespace",
      Self::PgGetExpr => "pg_get_expr",
      Self::PgGetIndexdef => "pg_get_indexdef",
      Self::PgGetConstraintdef => "pg_get_constraintdef",
      Self::PgGetReplicaIdentityIndex => "pg_get_replica_identity_index",
      Self::PgGetTriggerdef => "pg_get_triggerdef",
      Self::PgGetRuledef => "pg_get_ruledef",
      Self::PgGetPartkeydef => "pg_get_partkeydef",
      Self::PgGetPartbounddef => "pg_get_partbounddef",
      Self::PgGetFunctiondef => "pg_get_functiondef",
      Self::PgGetFunctionArguments => "pg_get_function_arguments",
      Self::PgGetFunctionIdentityArguments => "pg_get_function_identity_arguments",
      Self::PgGetFunctionResult => "pg_get_function_result",
      Self::PgGetStatisticsobjdef => "pg_get_statisticsobjdef",
      Self::PgGetViewdef => "pg_get_viewdef",
      Self::PgGetUserbyid => "pg_get_userbyid",
      Self::QuoteIdent => "quote_ident",
      Self::QuoteLiteral => "quote_literal",
      Self::ObjDescription => "obj_description",
      Self::ShobjDescription => "shobj_description",
      Self::ColDescription => "col_description",
      Self::PgRelationFilenode => "pg_relation_filenode",
      Self::PgRelationSize => "pg_relation_size",
      Self::PgTableSize => "pg_table_size",
      Self::PgTotalRelationSize => "pg_total_relation_size",
      Self::PgIndexesSize => "pg_indexes_size",
      Self::PgDatabaseSize => "pg_database_size",
      Self::PgTablespaceSize => "pg_tablespace_size",
      Self::PgSizePretty => "pg_size_pretty",
      Self::HasTablePrivilege => "has_table_privilege",
      Self::HasAnyColumnPrivilege => "has_any_column_privilege",
      Self::HasColumnPrivilege => "has_column_privilege",
      Self::HasDatabasePrivilege => "has_database_privilege",
      Self::HasSchemaPrivilege => "has_schema_privilege",
      Self::HasFunctionPrivilege => "has_function_privilege",
      Self::HasSequencePrivilege => "has_sequence_privilege",
      Self::PgHasRole => "pg_has_role",
      Self::HasParameterPrivilege => "has_parameter_privilege",
      Self::PgRelationIsUpdatable => "pg_relation_is_updatable",
      Self::ParseIdent => "parse_ident",
      Self::PgRelationIsPublishable => "pg_relation_is_publishable",
      Self::PgTableIsVisible => "pg_table_is_visible",
      Self::PgTypeIsVisible => "pg_type_is_visible",
      Self::PgFunctionIsVisible => "pg_function_is_visible",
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
      Self::AclExplode => "aclexplode",
      Self::AnydbCronCmd => "anydb_cron_cmd",
      Self::AnydbCronDb => "anydb_cron_db",
    }
  }

  /// Resolves one SQL name.
  pub(crate) fn from_name(name: &str) -> Option<Self> {
    super::sys_func_name::SYS_FUNC_BY_NAME.get(name).copied()
  }

  /// Whether the function may be written without parentheses as a SQL niladic value.
  pub(crate) const fn is_niladic(self) -> bool {
    matches!(
      self,
      Self::CurrentCatalog
        | Self::CurrentSchema
        | Self::CurrentUser
        | Self::SessionUser
        | Self::CurrentRole
    )
  }
}

/// Whether `name` is one of the dialect system functions.
pub fn is_sys_func_name(name: &str) -> bool {
  PgSysFunc::from_name(&name.to_ascii_lowercase()).is_some()
}
