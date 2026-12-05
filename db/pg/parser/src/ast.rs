//! Flat AST arena, typed node handles and PostgreSQL 19 SELECT nodes.
//!
//! Recursive `Box`/`Vec` trees are replaced by one `Vec<Node>` plus index
//! handles (`ExprAstId`, `StmtId`, `NodeId`) and contiguous child slices
//! (`NodeList`). Child references are stored in a second flat `Vec<NodeId>`,
//! so the whole statement is a handful of allocations and identifiers and
//! numbers borrow the source text directly.

use anydb_base::{LockStrength, LockWait, SqlType};
pub use anydb_sql_ir::{
  FrameExclusion, FrameUnit, JoinKind, MergeMatch, NullOrder, PolicyCommand, SortDir,
};
use hipstr::LocalHipStr;

use crate::{
  span::Span,
  token::{NumKind, StrKind},
};

/// Handle to an expression node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct ExprAstId(pub u32);

impl ExprAstId {
  /// Converts to the arena-wide handle without re-checking the kind.
  #[inline]
  pub const fn node(self) -> NodeId {
    NodeId(self.0)
  }
}

/// Handle to a statement node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct StmtId(pub u32);

/// Handle to any arena node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct NodeId(pub u32);

/// Contiguous range in the arena's child-link pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(C)]
pub struct NodeList {
  /// First link index.
  pub start: u32,
  /// Number of links.
  pub len: u32,
}

impl NodeList {
  /// No children.
  pub const EMPTY: Self = Self { start: 0, len: 0 };

  /// Whether the list has no elements.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.len == 0
  }

  /// Number of elements.
  #[inline]
  pub const fn len(self) -> usize {
    self.len as usize
  }
}

/// One node in the flat pool.
#[derive(Debug, Clone)]
pub enum Node<'a> {
  /// Expression.
  Expr(Expr<'a>),
  /// Statement.
  Stmt(Stmt<'a>),
  /// Set-operation tree node.
  SetExpr(SetExpr),
  /// `FROM` item.
  From(FromItem<'a>),
  /// Joined table.
  Join(Join),
  /// Select output column.
  Target(SelectTarget<'a>),
  /// `ORDER BY` item.
  OrderBy(OrderByItem<'a>),
  /// Window definition.
  Window(WindowDef<'a>),
  /// Common table expression.
  Cte(Cte<'a>),
  /// Grouping element.
  Grouping(GroupingSet),
  /// `CASE ... WHEN` arm.
  When(WhenClause),
  /// Identifier.
  Ident(Ident<'a>),
  /// Type name.
  Type(TypeName),
  /// Row-locking clause.
  Locking(LockingClause),
  /// Qualified relation name used where a list of names is expected.
  Name {
    /// Identifier chain.
    part_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// `*` in a column reference or function argument.
  Star(Span),
  /// One table column definition.
  Column(ColumnDef<'a>),
  /// One column or table constraint.
  Constraint {
    /// Constraint body.
    node: Constraint,
    /// Source span.
    span: Span,
  },
  /// One table constraint.
  TableConstraint(TableConstraint<'a>),
  /// One table listed by a publication statement.
  PublicationTable(PublicationTable),
  /// One `SET target = value` assignment.
  Assign(Assign),
  /// One `COPY` option.
  CopyOption(CopyOption<'a>),
  /// One `MERGE` `WHEN` clause.
  MergeWhen(MergeWhen),
  /// One `ALTER TABLE` action.
  AlterAction(AlterAction),
  /// One index element.
  IndexElem(IndexElem),
  /// One function argument.
  FuncArg(FunctionArg<'a>),
  /// One generic statement option.
  Option(StmtOption<'a>),
  /// One `EXPLAIN` option.
  ExplainOption(ExplainOption<'a>),
}

impl Node<'_> {
  /// Source span of the node.
  pub fn span(&self) -> Span {
    match self {
      Self::Expr(expr) => expr.span(),
      Self::Stmt(stmt) => stmt.span(),
      Self::SetExpr(expr) => expr.span(),
      Self::From(item) => item.span,
      Self::Join(join) => join.span,
      Self::Target(target) => target.span,
      Self::OrderBy(item) => item.span,
      Self::Window(window) => window.span,
      Self::Cte(cte) => cte.span,
      Self::Grouping(grouping) => grouping.span(),
      Self::When(when) => when.span,
      Self::Ident(ident) => ident.span,
      Self::Type(ty) => ty.span,
      Self::Locking(locking) => locking.span,
      Self::Name { span, .. } => *span,
      Self::Star(span) => *span,
      Self::Column(column) => column.span,
      Self::Constraint { span, .. } => *span,
      Self::TableConstraint(constraint) => constraint.span,
      Self::PublicationTable(table) => table.span,
      Self::Assign(assign) => assign.span,
      Self::CopyOption(option) => option.span,
      Self::MergeWhen(when) => when.span,
      Self::AlterAction(action) => action.span,
      Self::IndexElem(elem) => elem.span,
      Self::FuncArg(arg) => arg.span,
      Self::Option(option) => option.span,
      Self::ExplainOption(option) => option.span,
    }
  }
}

/// Flat arena owning every node of one or more parsed statements.
#[derive(Debug, Clone, Default)]
pub struct AstArena<'a> {
  node_li: Vec<Node<'a>>,
  link_li: Vec<NodeId>,
}

impl<'a> AstArena<'a> {
  /// Creates an empty arena.
  #[inline]
  pub const fn new() -> Self {
    Self {
      node_li: Vec::new(),
      link_li: Vec::new(),
    }
  }

  /// Allocation mark used before a speculative parse.
  #[inline]
  pub(crate) fn mark(&self) -> (usize, usize) {
    (self.node_li.len(), self.link_li.len())
  }

  /// Discards every node and link allocated after `mark`.
  #[inline]
  pub(crate) fn truncate_to(&mut self, mark: (usize, usize)) {
    self.node_li.truncate(mark.0);
    self.link_li.truncate(mark.1);
  }

  /// Creates an empty arena with room for `node_cap` nodes and `link_cap` children.
  #[inline]
  pub fn with_capacity(node_cap: usize, link_cap: usize) -> Self {
    Self {
      node_li: Vec::with_capacity(node_cap),
      link_li: Vec::with_capacity(link_cap),
    }
  }

  /// Number of stored nodes.
  #[inline]
  pub fn node_count(&self) -> usize {
    self.node_li.len()
  }

  /// Number of stored child links.
  #[inline]
  pub fn link_count(&self) -> usize {
    self.link_li.len()
  }

  /// Appends a node and returns its handle.
  #[inline]
  pub fn push(&mut self, node: Node<'a>) -> NodeId {
    let id = NodeId(self.node_li.len() as u32);
    self.node_li.push(node);
    id
  }

  /// Appends an expression node.
  #[inline]
  pub fn push_expr(&mut self, expr: Expr<'a>) -> ExprAstId {
    ExprAstId(self.push(Node::Expr(expr)).0)
  }

  /// Appends a statement node.
  #[inline]
  pub fn push_stmt(&mut self, stmt: Stmt<'a>) -> StmtId {
    StmtId(self.push(Node::Stmt(stmt)).0)
  }

  /// Appends an identifier node.
  #[inline]
  pub fn push_ident(&mut self, ident: Ident<'a>) -> NodeId {
    self.push(Node::Ident(ident))
  }

  /// Copies `id_li` into the link pool and returns their range.
  pub fn push_list(&mut self, id_li: impl IntoIterator<Item = NodeId>) -> NodeList {
    let start = self.link_li.len() as u32;
    self.link_li.extend(id_li);
    NodeList {
      start,
      len: self.link_li.len() as u32 - start,
    }
  }

  /// Borrows a node.
  ///
  /// # Panics
  ///
  /// Panics only when handed an id that did not come from this arena.
  #[inline]
  pub fn node(&self, id: NodeId) -> &Node<'a> {
    match self.node_li.get(id.0 as usize) {
      Some(node) => node,
      None => unreachable!("node id out of arena bounds"),
    }
  }

  /// Borrows an expression node.
  ///
  /// # Panics
  ///
  /// Panics only when `id` does not point at an expression.
  #[inline]
  pub fn expr(&self, id: ExprAstId) -> &Expr<'a> {
    match self.node_li.get(id.0 as usize) {
      Some(Node::Expr(expr)) => expr,
      _ => unreachable!("expression id points at a non-expression node"),
    }
  }

  /// Replaces the span of one expression node.
  pub fn set_expr_span(&mut self, id: ExprAstId, span: Span) {
    if let Some(Node::Expr(expr)) = self.node_li.get_mut(id.0 as usize) {
      expr.set_span(span);
    }
  }

  /// Borrows a statement node.
  ///
  /// # Panics
  ///
  /// Panics only when `id` does not point at a statement.
  #[inline]
  pub fn stmt(&self, id: StmtId) -> &Stmt<'_> {
    match self.node_li.get(id.0 as usize) {
      Some(Node::Stmt(stmt)) => stmt,
      _ => unreachable!("statement id points at a non-statement node"),
    }
  }

  /// Borrows the children of a list.
  #[inline]
  pub fn list_slice(&self, node_li: NodeList) -> &[NodeId] {
    let start = node_li.start as usize;
    &self.link_li[start..start + node_li.len as usize]
  }

  /// Iterates over the children of a list.
  #[inline]
  pub fn list_iter(&self, node_li: NodeList) -> impl Iterator<Item = NodeId> + '_ {
    self.list_slice(node_li).iter().copied()
  }
}

/// Parsed statements plus the arena that owns them.
#[derive(Debug, Clone)]
pub struct Parsed<'a> {
  /// Flat node pool.
  pub arena: AstArena<'a>,
  /// Top-level statements in source order.
  pub stmt_li: Vec<StmtId>,
}

impl<'a> Parsed<'a> {
  /// Borrows a top-level statement.
  #[inline]
  pub fn stmt(&self, id: StmtId) -> &Stmt<'_> {
    self.arena.stmt(id)
  }

  /// Borrows any expression.
  #[inline]
  pub fn expr(&self, id: ExprAstId) -> &Expr<'a> {
    self.arena.expr(id)
  }
}

/// One identifier, quoted or folded.
#[derive(Debug, Clone)]
pub struct Ident<'a> {
  /// Name text; unquoted names are lower-cased and truncated to 63 bytes.
  pub name: LocalHipStr<'a>,
  /// Whether the identifier was double-quoted.
  pub quoted: bool,
  /// Source span.
  pub span: Span,
}

impl Ident<'_> {
  /// Borrows the name text.
  #[inline]
  pub fn as_str(&self) -> &str {
    self.name.as_str()
  }
}

/// Literal value.
#[derive(Debug, Clone)]
pub enum Literal<'a> {
  /// Numeric literal; `text` keeps the original spelling and separators.
  Number {
    /// Source spelling.
    text: &'a str,
    /// Numeric family.
    kind: NumKind,
  },
  /// String literal.
  String {
    /// Decoded contents.
    value: LocalHipStr<'a>,
    /// String family.
    kind: StrKind,
  },
  /// `TRUE` or `FALSE`.
  Bool(bool),
  /// `NULL`.
  Null,
}

/// Unary operator.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum UnaryOp<'a> {
  /// `+`.
  Plus,
  /// `-`.
  Minus,
  /// `NOT`.
  Not,
  /// `~`.
  BitNot,
  /// Any other prefix operator such as `@` or `|/`.
  Other(LocalHipStr<'a>),
}

/// One expression node.
#[derive(Debug, Clone)]
pub enum Expr<'a> {
  /// Qualified column reference; fields are [`Node::Ident`] or [`Node::Star`].
  ColumnRef {
    /// Identifier chain.
    field_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Literal constant.
  Literal {
    /// Constant value.
    lit: Literal<'a>,
    /// Source span.
    span: Span,
  },
  /// `$n` positional parameter.
  Param {
    /// One-based parameter number.
    id: u32,
    /// Source span.
    span: Span,
  },
  /// `:name` named parameter.
  NamedParam {
    /// Name without the leading colon.
    name: LocalHipStr<'a>,
    /// Source span.
    span: Span,
  },
  /// Prefix operator.
  Unary {
    /// Operator.
    op: UnaryOp<'a>,
    /// Operand.
    expr: ExprAstId,
    /// Source span.
    span: Span,
  },
  /// Infix operator, including JSON and regular-expression operators.
  Binary {
    /// Original operator text.
    op: LocalHipStr<'a>,
    /// Left operand.
    left: ExprAstId,
    /// Right operand.
    right: ExprAstId,
    /// Source span.
    span: Span,
  },
  /// `expr IS [NOT] NULL`.
  IsNull {
    /// Tested expression.
    expr: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr IS [NOT] TRUE|FALSE|UNKNOWN`.
  IsBool {
    /// Tested expression.
    expr: ExprAstId,
    /// `None` for `UNKNOWN`.
    value: Option<bool>,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr IS [NOT] DISTINCT FROM other`.
  IsDistinct {
    /// Left expression.
    expr: ExprAstId,
    /// Right expression.
    other: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] BETWEEN [SYMMETRIC] low AND high`.
  Between {
    /// Tested expression.
    expr: ExprAstId,
    /// Lower bound.
    low: ExprAstId,
    /// Upper bound.
    high: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Whether `SYMMETRIC` was present.
    symmetric: bool,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] IN (list)`.
  InList {
    /// Tested expression.
    expr: ExprAstId,
    /// Value list.
    value_li: NodeList,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr IS [NOT] <predicate>` such as `IS JSON` or `IS DOCUMENT`.
  IsPredicate {
    /// Tested expression.
    expr: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Predicate name.
    kind: LocalHipStr<'a>,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] IN (subquery)`.
  InSubquery {
    /// Tested expression.
    expr: ExprAstId,
    /// Subquery statement.
    query: StmtId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr operator ANY|SOME|ALL (array)` quantified comparison.
  Quantified {
    /// Left comparison operand.
    expr: ExprAstId,
    /// Comparison operator text.
    op: LocalHipStr<'a>,
    /// Whether `ALL` was used; `ANY` and `SOME` leave this false.
    all: bool,
    /// Array or subquery operand.
    array: ExprAstId,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] LIKE|ILIKE pattern [ESCAPE escape]`.
  Like {
    /// Tested expression.
    expr: ExprAstId,
    /// Pattern.
    pattern: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Whether `ILIKE` was used.
    case_insensitive: bool,
    /// Optional `ESCAPE` expression.
    escape: Option<ExprAstId>,
    /// Source span.
    span: Span,
  },
  /// `expr [NOT] SIMILAR TO pattern [ESCAPE escape]`.
  Similar {
    /// Tested expression.
    expr: ExprAstId,
    /// Pattern.
    pattern: ExprAstId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Optional `ESCAPE` expression.
    escape: Option<ExprAstId>,
    /// Source span.
    span: Span,
  },
  /// `CAST(expr AS type)` or `type 'literal'`.
  Cast {
    /// Cast operand.
    expr: ExprAstId,
    /// Target type node.
    type_name: NodeId,
    /// Source span.
    span: Span,
  },
  /// Array subscript or slice.
  Subscript {
    /// Subscripted expression.
    expr: ExprAstId,
    /// Lower index or slice start.
    lower: Option<ExprAstId>,
    /// Slice end.
    upper: Option<ExprAstId>,
    /// Whether the colon form was used.
    is_slice: bool,
    /// Source span.
    span: Span,
  },
  /// Field selection after a general expression.
  Field {
    /// Container expression.
    expr: ExprAstId,
    /// Field name; empty when `star` is set.
    field: LocalHipStr<'a>,
    /// Whether the field is `*`.
    star: bool,
    /// Source span.
    span: Span,
  },
  /// Function call.
  Func {
    /// Qualified function name.
    name: NodeList,
    /// Arguments.
    arg_li: NodeList,
    /// Whether `DISTINCT` was present.
    distinct: bool,
    /// Whether `VARIADIC` was present.
    variadic: bool,
    /// Aggregate `ORDER BY` list.
    order_li: NodeList,
    /// `FILTER (WHERE ...)`.
    filter: Option<ExprAstId>,
    /// `OVER` window node.
    over: Option<NodeId>,
    /// Source span.
    span: Span,
  },
  /// `CASE` expression.
  Case {
    /// Optional `CASE operand`.
    operand: Option<ExprAstId>,
    /// `WHEN ... THEN ...` arms.
    when_li: NodeList,
    /// Optional `ELSE` result.
    else_expr: Option<ExprAstId>,
    /// Source span.
    span: Span,
  },
  /// `ARRAY[...]` or `ARRAY(subquery)`.
  Array {
    /// Elements.
    element_li: NodeList,
    /// Subquery form.
    query: Option<StmtId>,
    /// Source span.
    span: Span,
  },
  /// Row constructor.
  Row {
    /// Elements.
    element_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Scalar subquery.
  Subquery {
    /// Subquery statement.
    query: StmtId,
    /// Source span.
    span: Span,
  },
  /// `[NOT] EXISTS (subquery)`.
  Exists {
    /// Subquery statement.
    query: StmtId,
    /// Whether `NOT` was present.
    negated: bool,
    /// Source span.
    span: Span,
  },
  /// `expr COLLATE collation`.
  Collate {
    /// Input expression.
    expr: ExprAstId,
    /// Qualified collation name.
    collation: NodeList,
    /// Source span.
    span: Span,
  },
  /// `expr AT TIME ZONE zone` or `expr AT LOCAL`.
  AtTimeZone {
    /// Input expression.
    expr: ExprAstId,
    /// Zone expression; `None` for `AT LOCAL`.
    zone: Option<ExprAstId>,
    /// Source span.
    span: Span,
  },
  /// `DEFAULT` in a `VALUES` row or assignment.
  Default {
    /// Source span.
    span: Span,
  },
}

impl Expr<'_> {
  /// Source span of the expression.
  pub const fn span(&self) -> Span {
    match self {
      Self::ColumnRef { span, .. }
      | Self::Literal { span, .. }
      | Self::Param { span, .. }
      | Self::NamedParam { span, .. }
      | Self::Unary { span, .. }
      | Self::Binary { span, .. }
      | Self::IsNull { span, .. }
      | Self::IsBool { span, .. }
      | Self::IsDistinct { span, .. }
      | Self::Between { span, .. }
      | Self::InList { span, .. }
      | Self::IsPredicate { span, .. }
      | Self::InSubquery { span, .. }
      | Self::Quantified { span, .. }
      | Self::Like { span, .. }
      | Self::Similar { span, .. }
      | Self::Cast { span, .. }
      | Self::Subscript { span, .. }
      | Self::Field { span, .. }
      | Self::Func { span, .. }
      | Self::Case { span, .. }
      | Self::Array { span, .. }
      | Self::Row { span, .. }
      | Self::Subquery { span, .. }
      | Self::Exists { span, .. }
      | Self::Collate { span, .. }
      | Self::AtTimeZone { span, .. }
      | Self::Default { span } => *span,
    }
  }

  /// Replaces the source span, used when a parenthesized expression is
  /// returned as-is and its outer parentheses must stay visible to callers
  /// that reconstruct SQL from spans.
  pub fn set_span(&mut self, new_span: Span) {
    match self {
      Self::ColumnRef { span, .. }
      | Self::Literal { span, .. }
      | Self::Param { span, .. }
      | Self::NamedParam { span, .. }
      | Self::Unary { span, .. }
      | Self::Binary { span, .. }
      | Self::IsNull { span, .. }
      | Self::IsBool { span, .. }
      | Self::IsDistinct { span, .. }
      | Self::Between { span, .. }
      | Self::InList { span, .. }
      | Self::IsPredicate { span, .. }
      | Self::InSubquery { span, .. }
      | Self::Quantified { span, .. }
      | Self::Like { span, .. }
      | Self::Similar { span, .. }
      | Self::Cast { span, .. }
      | Self::Subscript { span, .. }
      | Self::Field { span, .. }
      | Self::Func { span, .. }
      | Self::Case { span, .. }
      | Self::Array { span, .. }
      | Self::Row { span, .. }
      | Self::Subquery { span, .. }
      | Self::Exists { span, .. }
      | Self::Collate { span, .. }
      | Self::AtTimeZone { span, .. }
      | Self::Default { span } => *span = new_span,
    }
  }
}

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

/// `INSERT` statement.
#[derive(Debug, Clone)]
pub struct InsertStmt<'a> {
  /// Optional `WITH` clause.
  pub with: Option<WithClause>,
  /// Target relation.
  pub relation: NodeList,
  /// Target alias.
  pub alias: Option<Alias<'a>>,
  /// Optional target column list.
  pub column_li: NodeList,
  /// Row source.
  pub source: InsertSource,
  /// `ON CONFLICT` clause.
  pub on_conflict: Option<OnConflict>,
  /// `RETURNING` items.
  pub returning_li: NodeList,
  /// `RETURNING WITH (OLD, NEW)` aliases.
  pub returning: Option<Returning<'a>>,
  /// Source span.
  pub span: Span,
}

/// Source of inserted rows.
#[derive(Debug, Clone)]
pub enum InsertSource {
  /// `VALUES (...), (...)`; nodes are [`Expr::Row`].
  Values(NodeList),
  /// `INSERT ... SELECT`.
  Query(StmtId),
  /// `DEFAULT VALUES`.
  DefaultValues,
}

/// `ON CONFLICT` specification.
#[derive(Debug, Clone)]
pub struct OnConflict {
  /// Conflict target.
  pub target: ConflictTarget,
  /// Index predicate after the target.
  pub where_clause: Option<ExprAstId>,
  /// Conflict action.
  pub action: ConflictAction,
  /// Source span.
  pub span: Span,
}

/// Conflict target of `ON CONFLICT`.
#[derive(Debug, Clone)]
pub enum ConflictTarget {
  /// No target: `ON CONFLICT DO ...`.
  None,
  /// `(index_expression, ...)`.
  Column(NodeList),
  /// `ON CONSTRAINT name`.
  Constraint(NodeList),
}

/// Action taken on a conflict.
#[derive(Debug, Clone)]
pub enum ConflictAction {
  /// `DO NOTHING`.
  Nothing,
  /// `DO UPDATE SET ... [WHERE ...]`.
  Update {
    /// Assignment nodes.
    set_li: NodeList,
    /// Optional `WHERE`.
    where_clause: Option<ExprAstId>,
  },
  /// `DO SELECT [FOR ...] [WHERE ...]`.
  Select {
    /// Optional row-locking strength taken on the conflicting row.
    lock_mode: Option<LockStrength>,
    /// Optional `WHERE`.
    where_clause: Option<ExprAstId>,
  },
}

/// `RETURNING WITH (OLD AS ..., NEW AS ...)` aliases.
#[derive(Debug, Clone)]
pub struct Returning<'a> {
  /// Alias for the old row.
  pub old_alias: Option<Ident<'a>>,
  /// Alias for the new row.
  pub new_alias: Option<Ident<'a>>,
  /// Source span.
  pub span: Span,
}

/// One `SET target = value` assignment.
#[derive(Debug, Clone, Copy)]
pub struct Assign {
  /// Assignment target expression.
  pub target: ExprAstId,
  /// Assigned value.
  pub value: ExprAstId,
  /// Source span.
  pub span: Span,
}

/// `UPDATE` statement.
#[derive(Debug, Clone)]
pub struct UpdateStmt<'a> {
  /// Optional `WITH` clause.
  pub with: Option<WithClause>,
  /// Target relation.
  pub relation: NodeList,
  /// Target alias.
  pub alias: Option<Alias<'a>>,
  /// `SET` assignments.
  pub set_li: NodeList,
  /// `FROM` items.
  pub from_li: NodeList,
  /// `WHERE` predicate.
  pub where_clause: Option<ExprAstId>,
  /// `RETURNING` items.
  pub returning_li: NodeList,
  /// `RETURNING WITH` aliases.
  pub returning: Option<Returning<'a>>,
  /// Source span.
  pub span: Span,
}

/// `DELETE` statement.
#[derive(Debug, Clone)]
pub struct DeleteStmt<'a> {
  /// Optional `WITH` clause.
  pub with: Option<WithClause>,
  /// Target relation.
  pub relation: NodeList,
  /// Target alias.
  pub alias: Option<Alias<'a>>,
  /// `USING` items.
  pub using_li: NodeList,
  /// `WHERE` predicate.
  pub where_clause: Option<ExprAstId>,
  /// `RETURNING` items.
  pub returning_li: NodeList,
  /// `RETURNING WITH` aliases.
  pub returning: Option<Returning<'a>>,
  /// Source span.
  pub span: Span,
}

/// `MERGE` statement.
#[derive(Debug, Clone)]
pub struct MergeStmt<'a> {
  /// Optional `WITH` clause.
  pub with: Option<WithClause>,
  /// Target relation.
  pub target: NodeList,
  /// Target alias.
  pub target_alias: Option<Alias<'a>>,
  /// Source relation or subquery.
  pub source: MergeSource,
  /// Source alias.
  pub source_alias: Option<Alias<'a>>,
  /// `ON` join condition.
  pub on: ExprAstId,
  /// `WHEN` clauses.
  pub when_li: NodeList,
  /// `RETURNING` items.
  pub returning_li: NodeList,
  /// `RETURNING WITH` aliases.
  pub returning: Option<Returning<'a>>,
  /// Source span.
  pub span: Span,
}

/// Source of a `MERGE` statement.
#[derive(Debug, Clone)]
pub enum MergeSource {
  /// Relation name.
  Relation(NodeList),
  /// Parsed `FROM` item, including joins.
  Item(NodeId),
  /// Subquery.
  Query(StmtId),
}

/// One `WHEN` clause of a `MERGE`.
#[derive(Debug, Clone)]
pub struct MergeWhen {
  /// Match side.
  pub matched: MergeMatch,
  /// Optional `AND` condition.
  pub condition: Option<ExprAstId>,
  /// Action to perform.
  pub action: MergeAction,
  /// Source span.
  pub span: Span,
}

/// Action of a `MERGE` clause.
#[derive(Debug, Clone)]
pub enum MergeAction {
  /// `UPDATE SET ...`.
  Update(NodeList),
  /// `DELETE`.
  Delete,
  /// `INSERT [(columns)] { VALUES (...) | DEFAULT VALUES }`.
  Insert {
    /// Optional column list.
    column_li: NodeList,
    /// Values; empty for `DEFAULT VALUES`.
    value_li: NodeList,
    /// Whether `DEFAULT VALUES` was used.
    default_values: bool,
  },
  /// `DO NOTHING`.
  DoNothing,
}

/// `COPY` statement.
#[derive(Debug, Clone)]
pub struct CopyStmt {
  /// Copied relation.
  pub relation: Option<NodeList>,
  /// Copied query.
  pub query: Option<StmtId>,
  /// Optional column list.
  pub column_li: NodeList,
  /// Copy direction.
  pub direction: CopyDirection,
  /// Data target.
  pub target: CopyTarget,
  /// Options.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// Direction of a `COPY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyDirection {
  /// `FROM`.
  From,
  /// `TO`.
  To,
}

/// Destination of a `COPY`.
#[derive(Debug, Clone, Copy)]
pub enum CopyTarget {
  /// `STDIN`.
  Stdin,
  /// `STDOUT`.
  Stdout,
  /// A file path expression.
  File(ExprAstId),
  /// `PROGRAM 'command'`.
  Program(ExprAstId),
}

/// One `COPY` option.
#[derive(Debug, Clone)]
pub struct CopyOption<'a> {
  /// Option name.
  pub name: Ident<'a>,
  /// Optional option value.
  pub value: Option<CopyValue<'a>>,
  /// Source span.
  pub span: Span,
}

/// Value of a `COPY` option.
#[derive(Debug, Clone)]
pub enum CopyValue<'a> {
  /// Bare identifier or keyword.
  Name(Ident<'a>),
  /// String literal.
  String(LocalHipStr<'a>),
  /// Numeric literal text.
  Number(&'a str),
  /// Parenthesized column list.
  Column(NodeList),
  /// Boolean literal.
  Bool(bool),
}

/// `CREATE` statement.
#[derive(Debug, Clone)]
pub struct CreateStmt {
  /// Created object.
  pub object: CreateObject,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Source span.
  pub span: Span,
}

/// Created object.
#[derive(Debug, Clone)]
pub enum CreateObject {
  /// Tenant.
  Tenant(TenantDef),
  /// Database.
  Database(DatabaseDef),
  /// Schema.
  Schema(SchemaDef),
  /// Table.
  Table(TableDef),
  /// Index.
  Index(IndexDef),
  /// View or materialized view.
  View(ViewDef),
  /// Sequence.
  Sequence(SequenceDef),
  /// Type, domain or enum.
  Type(TypeDef),
  /// Role or user.
  Role(RoleDef),
  /// Row-level security policy.
  Policy(PolicyDef),
  /// Trigger.
  Trigger(TriggerDef),
  /// Function or procedure.
  Function(FunctionDef),
  /// Publication.
  Publication(PublicationDef),
  /// Subscription.
  Subscription(SubscriptionDef),
  /// Extension.
  Extension(CreateExtensionDef),
  /// Object kind outside the modelled grammar.
  Generic(GenericDef),
}

/// `CREATE EXTENSION` body.
#[derive(Debug, Clone)]
pub struct CreateExtensionDef {
  /// Extension name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Optional target schema (`SCHEMA`).
  pub schema: Option<NodeList>,
  /// Optional version (`VERSION`).
  pub version: Option<ExprAstId>,
  /// Whether `CASCADE` was present.
  pub cascade: bool,
  /// Source span.
  pub span: Span,
}

/// `CREATE TENANT` body.
#[derive(Debug, Clone)]
pub struct TenantDef {
  /// Tenant name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE DATABASE` body.
#[derive(Debug, Clone)]
pub struct DatabaseDef {
  /// Database name.
  pub name: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE SCHEMA` body.
#[derive(Debug, Clone)]
pub struct SchemaDef {
  /// Schema name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// `AUTHORIZATION` role.
  pub authorization: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE TABLE` body.
#[derive(Debug, Clone)]
pub struct TableDef {
  /// Table name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Whether `TEMP`/`TEMPORARY` was present.
  pub temporary: bool,
  /// Whether `UNLOGGED` was present.
  pub unlogged: bool,
  /// Column and table-constraint nodes.
  pub element_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// `CREATE TABLE ... AS` query.
  pub query: Option<StmtId>,
  /// Source span.
  pub span: Span,
}

/// `CREATE INDEX` body.
#[derive(Debug, Clone)]
pub struct IndexDef {
  /// Optional index name.
  pub name: Option<NodeList>,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Indexed relation.
  pub table: NodeList,
  /// Whether `ONLY` was present.
  pub only: bool,
  /// Whether `UNIQUE` was present.
  pub unique: bool,
  /// Whether `CONCURRENTLY` was present.
  pub concurrently: bool,
  /// Whether `NULLS NOT DISTINCT` was present.
  pub nulls_not_distinct: bool,
  /// Access method.
  pub method: NodeList,
  /// Index elements.
  pub element_li: NodeList,
  /// `INCLUDE` columns.
  pub include_li: NodeList,
  /// Partial-index predicate.
  pub where_clause: Option<ExprAstId>,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE VIEW` body.
#[derive(Debug, Clone)]
pub struct ViewDef {
  /// View name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Column aliases.
  pub column_li: NodeList,
  /// Whether the view is materialized.
  pub materialized: bool,
  /// Defining query.
  pub query: Option<StmtId>,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE SEQUENCE` body.
#[derive(Debug, Clone)]
pub struct SequenceDef {
  /// Sequence name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE TYPE` body.
#[derive(Debug, Clone)]
pub struct TypeDef {
  /// Type name.
  pub name: NodeList,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Type flavour.
  pub kind: TypeDefKind,
  /// Base type of a domain.
  pub base_type: Option<NodeId>,
  /// Enum labels or attributes.
  pub element_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE TYPE` flavour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeDefKind {
  /// `ENUM`.
  Enum,
  /// `DOMAIN`.
  Domain,
  /// Composite attributes.
  Composite,
  /// `RANGE`.
  Range,
  /// Shell type.
  Shell,
  /// Unmodelled flavour.
  Generic,
}

/// `CREATE ROLE`/`CREATE USER` body.
#[derive(Debug, Clone)]
pub struct RoleDef {
  /// Role name.
  pub name: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE POLICY` body.
#[derive(Debug, Clone)]
pub struct PolicyDef {
  /// Policy name.
  pub name: NodeList,
  /// Target table.
  pub table: NodeList,
  /// Whether `AS PERMISSIVE` (`Some(true)`) or `RESTRICTIVE` was present.
  pub permissive: Option<bool>,
  /// Command this policy applies to.
  pub command: Option<PolicyCommand>,
  /// Roles.
  pub role_li: NodeList,
  /// `USING` predicate.
  pub using: Option<ExprAstId>,
  /// `WITH CHECK` predicate.
  pub check: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `CREATE TRIGGER` body.
#[derive(Debug, Clone)]
pub struct TriggerDef {
  /// Trigger name.
  pub name: NodeList,
  /// Target table.
  pub table: NodeList,
  /// Timing.
  pub timing: Option<TriggerTiming>,
  /// Event names.
  pub event_li: NodeList,
  /// Whether `FOR EACH ROW` was present.
  pub for_each_row: bool,
  /// Trigger function call name.
  pub function: NodeList,
  /// `WHEN` predicate.
  pub when: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// Trigger timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTiming {
  /// `BEFORE`.
  Before,
  /// `AFTER`.
  After,
  /// `INSTEAD OF`.
  InsteadOf,
}

/// `CREATE FUNCTION` body.
#[derive(Debug, Clone)]
pub struct FunctionDef {
  /// Function name.
  pub name: NodeList,
  /// Arguments.
  pub arg_li: NodeList,
  /// Return type.
  pub return_type: Option<NodeId>,
  /// Whether `RETURNS SETOF` or `RETURNS TABLE` was present.
  pub returns_set: bool,
  /// `LANGUAGE` name.
  pub language: NodeList,
  /// Function body or object pathname expression.
  pub body: Option<ExprAstId>,
  /// Second `AS 'obj_file', 'link_symbol'` expression for C-language functions.
  pub link_symbol: Option<ExprAstId>,
  /// `STRICT` / `RETURNS NULL ON NULL INPUT` flag.
  pub strict: bool,
  /// Volatility (`0` = Immutable, `1` = Stable, `2` = Volatile).
  pub volatility: u8,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One function argument.
#[derive(Debug, Clone)]
pub struct FunctionArg<'a> {
  /// `IN`, `OUT`, `INOUT` or `VARIADIC`.
  pub mode: Option<Ident<'a>>,
  /// Argument name.
  pub name: Option<Ident<'a>>,
  /// Argument type.
  pub type_name: NodeId,
  /// Default expression.
  pub default: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// One table column definition.
#[derive(Debug, Clone)]
pub struct ColumnDef<'a> {
  /// Column name.
  pub name: Ident<'a>,
  /// Column type.
  pub type_name: NodeId,
  /// Column constraints.
  pub constraint_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One column or table constraint.
#[derive(Debug, Clone)]
pub enum Constraint {
  /// `NOT NULL`.
  NotNull,
  /// `NULL`.
  Null,
  /// `DEFAULT expr`.
  Default(ExprAstId),
  /// `PRIMARY KEY`.
  PrimaryKey,
  /// `UNIQUE`.
  Unique,
  /// `CHECK (expr)`.
  Check(ExprAstId),
  /// `REFERENCES table [(columns)]`.
  References {
    /// Referenced table.
    table: NodeList,
    /// Referenced columns.
    column_li: NodeList,
  },
  /// `GENERATED ALWAYS AS (expr) [STORED | VIRTUAL]`.
  Generated {
    /// Generation expression.
    expr: ExprAstId,
    /// `Some(true)` for `STORED`, `Some(false)` for `VIRTUAL`.
    stored: Option<bool>,
  },
  /// `GENERATED ... AS IDENTITY`.
  Identity {
    /// Whether `ALWAYS` was used instead of `BY DEFAULT`.
    always: bool,
  },
  /// `COLLATE collation`.
  Collate(NodeList),
  /// `CONSTRAINT name` wrapper is flattened; other clauses.
  Generic,
}

/// One table constraint.
#[derive(Debug, Clone)]
pub struct TableConstraint<'a> {
  /// Optional constraint name.
  pub name: Option<Ident<'a>>,
  /// Constraint body.
  pub constraint: Constraint,
  /// Index elements for key constraints.
  pub column_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `CREATE PUBLICATION` body.
#[derive(Debug, Clone)]
pub struct PublicationDef {
  /// Publication name.
  pub name: NodeList,
  /// Whether `ALL TABLES` was present.
  pub all_relation: bool,
  /// Whether `ALL SEQUENCES` was present.
  pub all_sequence: bool,
  /// `TABLE` entries.
  pub table_li: NodeList,
  /// `TABLES IN SCHEMA` schemas.
  pub schema_li: NodeList,
  /// Tables excluded by `EXCEPT (TABLE ...)`.
  pub except_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One table listed by a publication statement.
#[derive(Debug, Clone)]
pub struct PublicationTable {
  /// Table name.
  pub table: NodeList,
  /// Published columns.
  pub column_li: NodeList,
  /// `WHERE (expr)` row filter.
  pub where_clause: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `CREATE SUBSCRIPTION` body.
#[derive(Debug, Clone)]
pub struct SubscriptionDef {
  /// Subscription name.
  pub name: NodeList,
  /// Connection string literal.
  pub conninfo: Option<ExprAstId>,
  /// Published publication names.
  pub publication_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One index element.
#[derive(Debug, Clone)]
pub struct IndexElem {
  /// Indexed expression.
  pub expr: ExprAstId,
  /// Optional collation.
  pub collation: NodeList,
  /// Optional operator class.
  pub opclass: NodeList,
  /// Sort direction.
  pub dir: SortDir,
  /// Null placement.
  pub nulls: NullOrder,
  /// Source span.
  pub span: Span,
}

/// `ALTER` statement.
#[derive(Debug, Clone)]
pub struct AlterStmt {
  /// Altered object.
  pub object: AlterObject,
  /// Whether `IF EXISTS` was present.
  pub if_exists: bool,
  /// Source span.
  pub span: Span,
}

/// Altered object.
#[derive(Debug, Clone)]
pub enum AlterObject {
  /// Tenant.
  Tenant(AlterTenant),
  /// Database.
  Database(DatabaseDef),
  /// Schema.
  Schema(SchemaDef),
  /// Table.
  Table(AlterTable),
  /// Index.
  Index(AlterTable),
  /// View.
  View(AlterTable),
  /// Sequence.
  Sequence(AlterTable),
  /// Type.
  Type(AlterTable),
  /// Role.
  Role(RoleDef),
  /// Policy.
  Policy(PolicyDef),
  /// Function.
  Function(FunctionDef),
  /// Publication.
  Publication(AlterPublication),
  /// Subscription.
  Subscription(AlterSubscription),
  /// Extension.
  Extension(AlterExtensionDef),
  /// Object kind outside the modelled grammar.
  Generic(GenericDef),
}

/// `ALTER EXTENSION` action.
#[derive(Debug, Clone)]
pub enum AlterExtensionAction {
  /// `UPDATE [TO version]`.
  Update(Option<ExprAstId>),
  /// `SET SCHEMA new_schema`.
  SetSchema(NodeList),
  /// Unmodelled `ALTER EXTENSION` action.
  Generic,
}

/// `ALTER EXTENSION` body.
#[derive(Debug, Clone)]
pub struct AlterExtensionDef {
  /// Extension name.
  pub name: NodeList,
  /// Alteration action.
  pub action: AlterExtensionAction,
  /// Source span.
  pub span: Span,
}

/// `ALTER TENANT` body.
#[derive(Debug, Clone)]
pub struct AlterTenant {
  /// Tenant name.
  pub name: NodeList,
  /// Action family.
  pub action: TenantAction,
  /// Option nodes of `SET (...)`.
  pub option_li: NodeList,
  /// New name of `RENAME TO`.
  pub new_name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `ALTER TENANT` action family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantAction {
  /// `SET (...)`.
  Set,
  /// `RENAME TO`.
  Rename,
  /// Unmodelled action.
  Generic,
}

/// `ALTER PUBLICATION` body.
#[derive(Debug, Clone)]
pub struct AlterPublication {
  /// Publication name.
  pub name: NodeList,
  /// Action family.
  pub action: PublicationAction,
  /// Whether `ALL TABLES` was present.
  pub all_relation: bool,
  /// Whether `ALL SEQUENCES` was present.
  pub all_sequence: bool,
  /// Table entries added, replaced or dropped.
  pub table_li: NodeList,
  /// Schema entries added, replaced or dropped.
  pub schema_li: NodeList,
  /// Tables excluded by `EXCEPT (TABLE ...)`.
  pub except_li: NodeList,
  /// Option nodes of `SET (...)`.
  pub option_li: NodeList,
  /// New owner of `OWNER TO`.
  pub owner: Option<NodeList>,
  /// New name of `RENAME TO`.
  pub new_name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `ALTER PUBLICATION` action family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationAction {
  /// `ADD TABLE`.
  AddTable,
  /// `SET TABLE`.
  SetTable,
  /// `DROP TABLE`.
  DropTable,
  /// `SET (...)`.
  SetOption,
  /// `OWNER TO`.
  Owner,
  /// `RENAME TO`.
  Rename,
  /// Unmodelled action.
  Generic,
}

/// `ALTER SUBSCRIPTION` body.
#[derive(Debug, Clone)]
pub struct AlterSubscription {
  /// Subscription name.
  pub name: NodeList,
  /// Action family.
  pub action: SubscriptionAction,
  /// New connection string of `CONNECTION`.
  pub conninfo: Option<ExprAstId>,
  /// Publication names of `SET PUBLICATION`.
  pub publication_li: NodeList,
  /// Option nodes.
  pub option_li: NodeList,
  /// New owner of `OWNER TO`.
  pub owner: Option<NodeList>,
  /// New name of `RENAME TO`.
  pub new_name: Option<NodeList>,
  /// Source span.
  pub span: Span,
}

/// `ALTER SUBSCRIPTION` action family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionAction {
  /// `CONNECTION`.
  Connection,
  /// `SET PUBLICATION`.
  SetPublication,
  /// `REFRESH PUBLICATION`.
  RefreshPublication,
  /// `ENABLE`.
  Enable,
  /// `DISABLE`.
  Disable,
  /// `SET (...)`.
  SetOption,
  /// `OWNER TO`.
  Owner,
  /// `RENAME TO`.
  Rename,
  /// Unmodelled action.
  Generic,
}

/// `ALTER TABLE` body.
#[derive(Debug, Clone)]
pub struct AlterTable {
  /// Relation name.
  pub name: NodeList,
  /// Actions.
  pub action_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One `ALTER TABLE` action.
#[derive(Debug, Clone)]
pub struct AlterAction {
  /// Action family.
  pub kind: AlterActionKind,
  /// Affected column or constraint name.
  pub name: NodeList,
  /// Parsed column or constraint definition, when available.
  pub definition: Option<NodeId>,
  /// Source span.
  pub span: Span,
}

/// `ALTER TABLE` action family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlterActionKind {
  /// `ADD COLUMN`.
  AddColumn,
  /// `DROP COLUMN`.
  DropColumn,
  /// `ALTER COLUMN`.
  AlterColumn,
  /// `ADD` table constraint.
  AddConstraint,
  /// `DROP CONSTRAINT`.
  DropConstraint,
  /// `ENABLE`/`FORCE`/`DISABLE ROW LEVEL SECURITY`.
  RowLevelSecurity,
  /// Trigger or rule state change.
  TriggerState,
  /// `OWNER TO`.
  Owner,
  /// `RENAME`.
  Rename,
  /// `SET`.
  Set,
  /// `RESET`.
  Reset,
  /// Unmodelled action.
  Generic,
}

/// `DROP` statement.
#[derive(Debug, Clone)]
pub struct DropStmt {
  /// Object kind.
  pub kind: DropKind,
  /// Whether `IF EXISTS` was present.
  pub if_exists: bool,
  /// Dropped object names.
  pub name_li: NodeList,
  /// `CASCADE`/`RESTRICT`.
  pub behavior: Option<DropBehavior>,
  /// Source span.
  pub span: Span,
}

/// Dropped object kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropKind {
  /// `TENANT`.
  Tenant,
  /// `DATABASE`.
  Database,
  /// `SCHEMA`.
  Schema,
  /// `TABLE`.
  Table,
  /// `INDEX`.
  Index,
  /// `VIEW`.
  View,
  /// `MATERIALIZED VIEW`.
  MaterializedView,
  /// `SEQUENCE`.
  Sequence,
  /// `TYPE`.
  Type,
  /// `DOMAIN`.
  Domain,
  /// `ROLE`/`USER`.
  Role,
  /// `POLICY`.
  Policy,
  /// `TRIGGER`.
  Trigger,
  /// `FUNCTION`.
  Function,
  /// `PUBLICATION`.
  Publication,
  /// `SUBSCRIPTION`.
  Subscription,
  /// `EXTENSION`.
  Extension,
  /// Unmodelled kind.
  Generic,
}

/// Drop behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropBehavior {
  /// `CASCADE`.
  Cascade,
  /// `RESTRICT`.
  Restrict,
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

/// Whole query expression with `WITH`, ordering and row limits.
#[derive(Debug, Clone)]
pub struct SelectStmt {
  /// Optional common table expressions.
  pub with: Option<WithClause>,
  /// Set-expression body.
  pub body: NodeId,
  /// Final `ORDER BY` list.
  pub order_li: NodeList,
  /// `LIMIT`.
  pub limit: Option<Limit>,
  /// `OFFSET`.
  pub offset: Option<ExprAstId>,
  /// `FETCH FIRST/NEXT`.
  pub fetch: Option<FetchClause>,
  /// Row-locking clauses.
  pub locking_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// `LIMIT` payload.
#[derive(Debug, Clone, Copy)]
pub enum Limit {
  /// `LIMIT ALL`.
  All,
  /// Row count expression.
  Expr(ExprAstId),
}

/// `FETCH FIRST/NEXT` clause.
#[derive(Debug, Clone, Copy)]
pub struct FetchClause {
  /// Row count; `None` means the default of one.
  pub count: Option<ExprAstId>,
  /// Whether `WITH TIES` was used.
  pub with_ties: bool,
  /// Source span.
  pub span: Span,
}

/// `WITH` clause.
#[derive(Debug, Clone)]
pub struct WithClause {
  /// Whether `RECURSIVE` was present.
  pub recursive: bool,
  /// CTE nodes.
  pub cte_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One common table expression.
#[derive(Debug, Clone)]
pub struct Cte<'a> {
  /// CTE name.
  pub name: Ident<'a>,
  /// Optional column aliases.
  pub column_li: NodeList,
  /// `Some(true)` for `MATERIALIZED`, `Some(false)` for `NOT MATERIALIZED`.
  pub materialized: Option<bool>,
  /// Defining statement.
  pub query: StmtId,
  /// Source span.
  pub span: Span,
}

/// Set-expression tree node.
#[derive(Debug, Clone)]
pub enum SetExpr {
  /// A plain `SELECT` core.
  Select(SelectCore),
  /// `UNION`, `INTERSECT` or `EXCEPT`.
  SetOp {
    /// Set operator.
    op: SetOp,
    /// Whether `ALL` was present.
    all: bool,
    /// Left operand.
    left: NodeId,
    /// Right operand.
    right: NodeId,
    /// Source span.
    span: Span,
  },
  /// `VALUES (row), (row), ...`.
  Values {
    /// Row nodes.
    row_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Parenthesized query.
  Paren {
    /// Inner statement.
    query: StmtId,
    /// Source span.
    span: Span,
  },
}

impl SetExpr {
  /// Source span of the set expression.
  pub const fn span(&self) -> Span {
    match self {
      Self::Select(core) => core.span,
      Self::SetOp { span, .. } | Self::Values { span, .. } | Self::Paren { span, .. } => *span,
    }
  }
}

/// Set operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOp {
  /// `UNION`.
  Union,
  /// `INTERSECT`.
  Intersect,
  /// `EXCEPT`.
  Except,
}

/// One `SELECT` core.
#[derive(Debug, Clone)]
pub struct SelectCore {
  /// `ALL`, `DISTINCT` or `DISTINCT ON`.
  pub distinct: Distinct,
  /// Output columns.
  pub target_li: NodeList,
  /// `INTO` target relation.
  pub into: Option<NodeList>,
  /// `FROM` items.
  pub from_li: NodeList,
  /// `WHERE` predicate.
  pub where_clause: Option<ExprAstId>,
  /// `GROUP BY` elements.
  pub group_li: NodeList,
  /// Whether `GROUP BY DISTINCT` was present.
  pub group_distinct: bool,
  /// `HAVING` predicate.
  pub having: Option<ExprAstId>,
  /// `WINDOW` definitions.
  pub window_li: NodeList,
  /// `QUALIFY` predicate.
  pub qualify: Option<ExprAstId>,
  /// Source span.
  pub span: Span,
}

/// `SELECT` distinct modifier.
#[derive(Debug, Clone, Copy)]
pub enum Distinct {
  /// `ALL` or no modifier.
  All,
  /// `DISTINCT`.
  Distinct,
  /// `DISTINCT ON (...)`.
  On(NodeList),
}

/// One output column.
#[derive(Debug, Clone)]
pub struct SelectTarget<'a> {
  /// Output expression.
  pub expr: ExprAstId,
  /// Optional alias.
  pub alias: Option<Ident<'a>>,
  /// Source span.
  pub span: Span,
}

/// One `FROM` item.
#[derive(Debug, Clone)]
pub struct FromItem<'a> {
  /// Source rows.
  pub kind: FromKind,
  /// Optional alias.
  pub alias: Option<Alias<'a>>,
  /// Whether `LATERAL` was present.
  pub lateral: bool,
  /// Whether `WITH ORDINALITY` was present.
  pub with_ordinality: bool,
  /// Source span.
  pub span: Span,
}

/// What a `FROM` item selects from.
#[derive(Debug, Clone)]
pub enum FromKind {
  /// Qualified relation name.
  Relation(NodeList),
  /// Set-returning function call.
  Function(ExprAstId),
  /// Subquery.
  Subquery(StmtId),
  /// Joined table node.
  Join(NodeId),
  /// `VALUES` body.
  Values(NodeId),
  /// `ROWS FROM (...)` list.
  RowsFrom(NodeList),
  /// Parenthesized `FROM` item.
  Paren(NodeId),
}

/// Table alias.
#[derive(Debug, Clone)]
pub struct Alias<'a> {
  /// Alias name.
  pub name: Ident<'a>,
  /// Optional column aliases.
  pub column_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// Joined table.
#[derive(Debug, Clone)]
pub struct Join {
  /// Join kind.
  pub kind: JoinKind,
  /// Whether `NATURAL` was present.
  pub natural: bool,
  /// Left input.
  pub left: NodeId,
  /// Right input.
  pub right: NodeId,
  /// `ON` predicate.
  pub on: Option<ExprAstId>,
  /// `USING` column names.
  pub using_li: NodeList,
  /// Source span.
  pub span: Span,
}

/// One `ORDER BY` element.
#[derive(Debug, Clone)]
pub struct OrderByItem<'a> {
  /// Sort key.
  pub expr: ExprAstId,
  /// Direction.
  pub dir: SortDir,
  /// Null placement.
  pub nulls: NullOrder,
  /// `USING operator`.
  pub using_op: Option<LocalHipStr<'a>>,
  /// Source span.
  pub span: Span,
}

/// `WINDOW` definition or `OVER` specification.
#[derive(Debug, Clone)]
pub struct WindowDef<'a> {
  /// Window definition name from a `WINDOW` clause.
  pub name: Option<Ident<'a>>,
  /// Optional base window referenced by this specification.
  pub base: Option<Ident<'a>>,
  /// `PARTITION BY` expressions.
  pub partition_li: NodeList,
  /// `ORDER BY` items.
  pub order_li: NodeList,
  /// Frame clause.
  pub frame: Option<FrameClause>,
  /// Source span.
  pub span: Span,
}

/// Window frame clause.
#[derive(Debug, Clone, Copy)]
pub struct FrameClause {
  /// Frame unit.
  pub unit: FrameUnit,
  /// Frame start.
  pub start: FrameBound,
  /// Optional frame end.
  pub end: Option<FrameBound>,
  /// Frame exclusion.
  pub exclusion: FrameExclusion,
}

/// Window frame bound.
#[derive(Debug, Clone, Copy)]
pub enum FrameBound {
  /// `UNBOUNDED PRECEDING`.
  UnboundedPreceding,
  /// `expr PRECEDING`; `None` means the default offset.
  Preceding(Option<ExprAstId>),
  /// `CURRENT ROW`.
  CurrentRow,
  /// `expr FOLLOWING`; `None` means the default offset.
  Following(Option<ExprAstId>),
  /// `UNBOUNDED FOLLOWING`.
  UnboundedFollowing,
}

/// `GROUP BY` element.
#[derive(Debug, Clone)]
pub enum GroupingSet {
  /// Plain expression.
  Expr {
    /// Grouping expression.
    expr: ExprAstId,
    /// Source span.
    span: Span,
  },
  /// `ROLLUP (...)`.
  Rollup {
    /// Grouping element list.
    item_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// `CUBE (...)`.
  Cube {
    /// Grouping element list.
    item_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// `GROUPING SETS (...)`.
  SetList {
    /// Grouping element list.
    item_li: NodeList,
    /// Source span.
    span: Span,
  },
  /// Empty grouping set `()`.
  Empty(Span),
}

impl GroupingSet {
  /// Source span of the grouping element.
  pub const fn span(&self) -> Span {
    match self {
      Self::Expr { span, .. }
      | Self::Rollup { span, .. }
      | Self::Cube { span, .. }
      | Self::SetList { span, .. }
      | Self::Empty(span) => *span,
    }
  }
}

/// `CASE ... WHEN` arm.
#[derive(Debug, Clone, Copy)]
pub struct WhenClause {
  /// Condition.
  pub when: ExprAstId,
  /// Result.
  pub then: ExprAstId,
  /// Source span.
  pub span: Span,
}

/// Parsed type name.
#[derive(Debug, Clone)]
pub struct TypeName {
  /// Qualified name.
  pub name: NodeList,
  /// Type modifiers such as `varchar(10)`.
  pub typmod_li: NodeList,
  /// Number of trailing `[]` pairs.
  pub array_dim: u16,
  /// Resolved built-in or anydb extension type.
  pub builtin: Option<SqlType>,
  /// Source span.
  pub span: Span,
}

/// One row-locking clause.
#[derive(Debug, Clone)]
pub struct LockingClause {
  /// Lock strength.
  pub strength: LockStrength,
  /// Wait policy.
  pub wait: LockWait,
  /// `OF` relation names.
  pub of_li: NodeList,
  /// Source span.
  pub span: Span,
}
