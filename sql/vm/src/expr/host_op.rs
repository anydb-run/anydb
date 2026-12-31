use hipstr::LocalHipStr;

/// Trigger predicate evaluated by the host against the firing event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerEventKind {
  /// `INSERTING`.
  Inserting,
  /// `UPDATING` or `UPDATING(column)`.
  Updating,
  /// `DELETING`.
  Deleting,
}

/// Typed operation delegated to [`crate::RoutineHostSpi`].
///
/// Every variant names the semantics the host must implement, so the VM never
/// encodes an operation kind inside statement text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostOp {
  /// Scalar SQL expression or dynamic expression text.
  Sql(LocalHipStr<'static>),
  /// Routine call; `has_out` selects the multi-value result form.
  Call {
    /// Qualified routine name.
    name: LocalHipStr<'static>,
    /// Whether the call writes back `OUT` parameters.
    has_out: bool,
  },
  /// `LIKE` / `ILIKE` predicate.
  Like {
    /// Whether matching ignores case.
    case_insensitive: bool,
    /// Whether the predicate is negated.
    negated: bool,
  },
  /// String concatenation.
  Concat,
  /// `RAISE` message format expansion.
  Format,
  /// Composite field read.
  RecordGet(LocalHipStr<'static>),
  /// Composite field write.
  RecordSet(LocalHipStr<'static>),
  /// Collection element read.
  CollectionGet,
  /// Collection element write.
  CollectionSet,
  /// Collection element count.
  CollectionCount,
  /// Collection element append.
  CollectionAppend,
  /// Bulk query into a collection.
  BulkCollect {
    /// Query text.
    sql: LocalHipStr<'static>,
    /// Whether a `LIMIT` value is the first bound argument.
    has_limit: bool,
  },
  /// Bulk fetch from a cursor into a collection.
  BulkFetch {
    /// Cursor query text.
    sql: LocalHipStr<'static>,
    /// Whether a `LIMIT` value is the first bound argument.
    has_limit: bool,
  },
  /// Trigger event predicate.
  TriggerEvent(TriggerEventKind),
}
