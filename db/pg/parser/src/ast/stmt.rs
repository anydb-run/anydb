//! Statement nodes and the transaction, utility and session statements.

use hipstr::LocalHipStr;

use super::{
  ExprAstId, Ident, NodeList, StmtId,
  alter::{AlterStmt, DropBehavior, DropStmt},
  ddl::CreateStmt,
  dml::{CopyStmt, CopyValue, DeleteStmt, InsertStmt, MergeStmt, UpdateStmt},
  expr::Literal,
  select::SelectStmt,
};
use crate::span::Span;

/// Statement node.
#[derive(Debug, Clone)]
pub enum Stmt<'a> {
  /// A `SELECT`, `VALUES` or parenthesized query.
  Select(SelectStmt),
  /// `INSERT`.
  Insert(InsertStmt<'a>),
  /// `UPDATE`.
  Update(UpdateStmt<'a>),
  /// `DELETE`.
  Delete(DeleteStmt<'a>),
  /// `MERGE`.
  Merge(MergeStmt<'a>),
  /// `COPY`.
  Copy(CopyStmt),
  /// `CREATE ...`.
  Create(CreateStmt),
  /// `ALTER ...`.
  Alter(AlterStmt),
  /// `DROP ...`.
  Drop(DropStmt),
  /// `GRANT` or `REVOKE`.
  Grant(GrantStmt),
  /// `TRUNCATE`.
  Truncate(TruncateStmt),
  /// `COMMENT ON`.
  Comment(CommentStmt),
  /// `LISTEN`.
  Listen(ListenStmt),
  /// `NOTIFY`.
  Notify(NotifyStmt),
  /// Transaction control.
  Transaction(TransactionStmt),
  /// `PREPARE`.
  Prepare(PrepareStmt),
  /// `EXECUTE`.
  Execute(ExecuteStmt),
  /// `DEALLOCATE`.
  Deallocate(DeallocateStmt),
  /// `SET`.
  Set(SetStmt),
  /// `SHOW`.
  Show(ShowStmt),
  /// `RESET`.
  Reset(ResetStmt),
  /// `EXPLAIN`.
  Explain(ExplainStmt),
  /// `DO`.
  Do(DoStmt),
  /// `USE TENANT`.
  UseTenant(UseTenantStmt),
  /// `VACUUM`.
  Vacuum(VacuumStmt),
  /// `ANALYZE` or `ANALYSE`.
  Analyze(AnalyzeStmt),
  /// `CALL`.
  Call(CallStmt),
  /// `REFRESH MATERIALIZED VIEW`.
  RefreshMaterializedView(RefreshMatViewStmt),
  /// `UNLISTEN`.
  Unlisten(UnlistenStmt),
  /// `DISCARD`.
  Discard(DiscardStmt),
  /// Statement family not modelled beyond its token span.
  Generic(GenericStmt<'a>),
}

impl<'a> Stmt<'a> {
  /// Source span of the statement.
  pub const fn span(&self) -> Span {
    match self {
      Self::Select(stmt) => stmt.span,
      Self::Insert(stmt) => stmt.span,
      Self::Update(stmt) => stmt.span,
      Self::Delete(stmt) => stmt.span,
      Self::Merge(stmt) => stmt.span,
      Self::Copy(stmt) => stmt.span,
      Self::Create(stmt) => stmt.span,
      Self::Alter(stmt) => stmt.span,
      Self::Drop(stmt) => stmt.span,
      Self::Grant(stmt) => stmt.span,
      Self::Truncate(stmt) => stmt.span,
      Self::Comment(stmt) => stmt.span,
      Self::Listen(stmt) => stmt.span,
      Self::Notify(stmt) => stmt.span,
      Self::Transaction(stmt) => stmt.span,
      Self::Prepare(stmt) => stmt.span,
      Self::Execute(stmt) => stmt.span,
      Self::Deallocate(stmt) => stmt.span,
      Self::Set(stmt) => stmt.span,
      Self::Show(stmt) => stmt.span,
      Self::Reset(stmt) => stmt.span,
      Self::Explain(stmt) => stmt.span,
      Self::Do(stmt) => stmt.span,
      Self::UseTenant(stmt) => stmt.span,
      Self::Vacuum(stmt) => stmt.span,
      Self::Analyze(stmt) => stmt.span,
      Self::Call(stmt) => stmt.span,
      Self::RefreshMaterializedView(stmt) => stmt.span,
      Self::Unlisten(stmt) => stmt.span,
      Self::Discard(stmt) => stmt.span,
      Self::Generic(stmt) => stmt.span,
    }
  }

  /// Borrows the statement when it is a query.
  pub const fn as_select(&self) -> Option<&SelectStmt> {
    match self {
      Self::Select(stmt) => Some(stmt),
      _ => None,
    }
  }
}
/// `GRANT` or `REVOKE` statement.
#[derive(Debug, Clone)]
pub struct GrantStmt {
  /// Whether this is a `REVOKE`.
  pub revoke: bool,
  /// Granted privileges or roles.
  pub privilege_li: NodeList,
  /// Optional object kind after `ON`.
  pub object: Option<GrantObject>,
  /// Object names.
  pub object_li: NodeList,
  /// Grantees.
  pub role_li: NodeList,
  /// `WITH GRANT OPTION` or `GRANT OPTION FOR`.
  pub grant_option: bool,
  /// `CASCADE` (`Some(true)`) or `RESTRICT` (`Some(false)`).
  pub behavior: Option<DropBehavior>,
  /// Source span.
  pub span: Span,
}

/// Object kind of a privilege statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantObject {
  /// `TABLE`.
  Table,
  /// `SCHEMA`.
  Schema,
  /// `DATABASE`.
  Database,
  /// `SEQUENCE`.
  Sequence,
  /// `FUNCTION`/`PROCEDURE`/`ROUTINE`.
  Function,
  /// `TYPE`.
  Type,
  /// `DOMAIN`.
  Domain,
  /// `LANGUAGE`.
  Language,
  /// Unmodelled kind.
  Generic,
}

/// `TRUNCATE` statement.
#[derive(Debug, Clone)]
pub struct TruncateStmt {
  /// Truncated relations.
  pub table_li: NodeList,
  /// Whether `RESTART IDENTITY` was present.
  pub restart_identity: bool,
  /// Whether `CASCADE` was present.
  pub cascade: bool,
  /// Source span.
  pub span: Span,
}

/// `COMMENT ON` statement.
#[derive(Debug, Clone)]
pub struct CommentStmt {
  /// Object kind words.
  pub kind: NodeList,
  /// Object name.
  pub object: NodeList,
  /// Comment text; `None` for `IS NULL`.
  pub comment: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `LISTEN` statement.
#[derive(Debug, Clone)]
pub struct ListenStmt {
  /// Channel name.
  pub channel: NodeList,
  /// Source span.
  pub span: Span,
}

/// `NOTIFY` statement.
#[derive(Debug, Clone)]
pub struct NotifyStmt {
  /// Channel name.
  pub channel: NodeList,
  /// Optional payload expression.
  pub payload: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// Transaction control statement.
#[derive(Debug, Clone)]
pub struct TransactionStmt {
  /// Statement kind.
  pub kind: TransactionKind,
  /// Isolation and read-only mode words.
  pub mode_li: NodeList,
  /// Savepoint name.
  pub savepoint: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// Transaction control kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionKind {
  /// `BEGIN`.
  Begin,
  /// `START TRANSACTION`.
  Start,
  /// `COMMIT`/`END`.
  Commit,
  /// `ROLLBACK`/`ABORT`.
  Rollback,
  /// `SAVEPOINT`.
  Savepoint,
  /// `RELEASE`.
  Release,
  /// `ROLLBACK TO`.
  RollbackTo,
  /// `PREPARE TRANSACTION`.
  Prepare,
  /// `COMMIT PREPARED`.
  CommitPrepared,
  /// `ROLLBACK PREPARED`.
  RollbackPrepared,
}

/// `PREPARE` statement.
#[derive(Debug, Clone)]
pub struct PrepareStmt {
  /// Statement name.
  pub name: NodeList,
  /// Optional parameter types.
  pub type_li: NodeList,
  /// Prepared statement.
  pub query: StmtId,
  /// Source span.
  pub span: Span,
}

/// `EXECUTE` statement.
#[derive(Debug, Clone)]
pub struct ExecuteStmt {
  /// Statement name.
  pub name: NodeList,
  /// Arguments.
  pub arg_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `DEALLOCATE` statement.
#[derive(Debug, Clone)]
pub struct DeallocateStmt {
  /// Statement name; `None` for `ALL`.
  pub name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `SET` statement.
#[derive(Debug, Clone)]
pub struct SetStmt {
  /// Whether `LOCAL` was present.
  pub local: bool,
  /// Parameter name.
  pub name: NodeList,
  /// Values.
  pub value_li: NodeList,
  /// Whether `DEFAULT` was used.
  pub is_default: bool,
  /// Source span.
  pub span: Span,
}

/// `SHOW` statement.
#[derive(Debug, Clone)]
pub struct ShowStmt {
  /// Parameter words; `ALL` is stored as a single word.
  pub name: NodeList,
  /// Source span.
  pub span: Span,
}

/// `RESET` statement.
#[derive(Debug, Clone)]
pub struct ResetStmt {
  /// Parameter words; `ALL` is stored as a single word.
  pub name: NodeList,
  /// Source span.
  pub span: Span,
}

/// `EXPLAIN` statement.
#[derive(Debug, Clone)]
pub struct ExplainStmt {
  /// Option nodes.
  pub option_li: NodeList,
  /// Explained statement.
  pub query: StmtId,
  /// Source span.
  pub span: Span,
}

/// One `EXPLAIN` option.
#[derive(Debug, Clone)]
pub struct ExplainOption<'a> {
  /// Option name.
  pub name: Ident<'a>,
  /// Option value.
  pub value: Option<CopyValue<'a>>,
  /// Source span.
  pub span: Span,
}

/// `DO` statement.
#[derive(Debug, Clone)]
pub struct DoStmt {
  /// Code expression.
  pub code: ExprAstId,
  /// `LANGUAGE` name.
  pub language: NodeList,
  /// Source span.
  pub span: Span,
}

/// `USE TENANT` statement.
#[derive(Debug, Clone)]
pub struct UseTenantStmt {
  /// Tenant name.
  pub name: NodeList,
  /// Source span.
  pub span: Span,
}

/// `VACUUM` statement.
#[derive(Debug, Clone)]
pub struct VacuumStmt {
  /// Option nodes.
  pub option_li: NodeList,
  /// Vacuumed relations.
  pub table_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `ANALYZE` or `ANALYSE` statement.
#[derive(Debug, Clone)]
pub struct AnalyzeStmt {
  /// Option nodes.
  pub option_li: NodeList,
  /// Analyzed relations.
  pub table_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CALL` statement.
#[derive(Debug, Clone)]
pub struct CallStmt {
  /// Called procedure name.
  pub function: NodeList,
  /// Argument expressions.
  pub arg_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `REFRESH MATERIALIZED VIEW` statement.
#[derive(Debug, Clone)]
pub struct RefreshMatViewStmt {
  /// Whether `CONCURRENTLY` was present.
  pub concurrently: bool,
  /// Materialized view name.
  pub name: NodeList,
  /// `WITH [NO] DATA`; `None` keeps the current contents.
  pub with_data: Option<bool>,
  /// Source span.
  pub span: Span,
}

/// `UNLISTEN` statement.
#[derive(Debug, Clone)]
pub struct UnlistenStmt {
  /// Channel name.
  pub name: NodeList,
  /// Whether `*` was used.
  pub star: bool,
  /// Source span.
  pub span: Span,
}

/// `DISCARD` statement.
#[derive(Debug, Clone)]
pub struct DiscardStmt {
  /// Discarded resource.
  pub kind: DiscardKind,
  /// Source span.
  pub span: Span,
}

/// Resource discarded by [`DiscardStmt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscardKind {
  /// `ALL`.
  All,
  /// `PLANS`.
  Plan,
  /// `SEQUENCES`.
  Sequence,
  /// `TEMP` or `TEMPORARY`.
  Temporary,
}

/// Statement family captured without a detailed grammar.
#[derive(Debug, Clone)]
pub struct GenericStmt<'a> {
  /// Leading keyword, if any.
  pub keyword: Option<LocalHipStr<'a>>,
  /// Source span.
  pub span: Span,
}

/// Unmodelled `CREATE`/`ALTER` object kind.
#[derive(Debug, Clone)]
pub struct GenericDef {
  /// Object kind words.
  pub kind: NodeList,
  /// Source span.
  pub span: Span,
}

/// One generic statement option such as `OWNER = x`.
#[derive(Debug, Clone)]
pub struct StmtOption<'a> {
  /// Option name.
  pub name: Ident<'a>,
  /// Option value.
  pub value: Option<StmtOptionValue<'a>>,
  /// Source span.
  pub span: Span,
}

/// Value of a generic statement option.
#[derive(Debug, Clone)]
pub enum StmtOptionValue<'a> {
  /// Bare name.
  Name(Ident<'a>),
  /// Parenthesized name list.
  NameList(NodeList),
  /// Literal value.
  Literal(Literal<'a>),
}
