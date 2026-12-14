//! Adjacency index over role-membership edges.
//!
//! A tenant snapshot stores membership edges as a flat pair list. Walking that
//! list for every visited role turns a permission BFS into `O(V * E)`; this
//! index compresses the edges once into a `member_id -> roles` adjacency so the
//! same walk stays `O(V + E)`.

use anydb_base::RoleId;

/// One sealed adjacency table from a member role to every role granted to it.
///
/// Build the index with [`RoleMemberIndex::push`] and [`RoleMemberIndex::seal`]
/// while the snapshot is assembled, then query it without further allocation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoleMemberIndex {
  edge_li: Vec<(RoleId, RoleId)>,
  member_li: Vec<RoleId>,
  offset_li: Vec<usize>,
  role_li: Vec<RoleId>,
}

impl RoleMemberIndex {
  /// Creates an empty index.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one `role_id` -> `member_id` grant.
  ///
  /// Duplicate edges are collapsed by [`Self::seal`].
  pub fn push(&mut self, role_id: RoleId, member_id: RoleId) {
    self.edge_li.push((member_id, role_id));
  }

  /// Compresses the recorded edges into the adjacency table.
  ///
  /// Safe to call more than once; a later call replaces the previous table.
  pub fn seal(&mut self) {
    self.edge_li.sort_unstable();
    self.edge_li.dedup();
    self.member_li.clear();
    self.offset_li.clear();
    self.role_li.clear();
    let mut last = None;
    for (member_id, role_id) in &self.edge_li {
      if last != Some(*member_id) {
        self.member_li.push(*member_id);
        self.offset_li.push(self.role_li.len());
        last = Some(*member_id);
      }
      self.role_li.push(*role_id);
    }
    self.offset_li.push(self.role_li.len());
  }

  /// Builds a sealed index from `(role_id, member_id)` grants.
  #[must_use]
  pub fn from_pair_li(pair_li: impl IntoIterator<Item = (RoleId, RoleId)>) -> Self {
    let mut index = Self::new();
    for (role_id, member_id) in pair_li {
      index.push(role_id, member_id);
    }
    index.seal();
    index
  }

  /// Roles granted to one member role, in identifier order.
  #[must_use]
  pub fn member_role_li(&self, member_id: RoleId) -> &[RoleId] {
    let Ok(slot) = self.member_li.binary_search(&member_id) else {
      return &[];
    };
    &self.role_li[self.offset_li[slot]..self.offset_li[slot + 1]]
  }

  /// Number of distinct members carrying at least one grant.
  #[inline]
  #[must_use]
  pub fn member_cnt(&self) -> usize {
    self.member_li.len()
  }

  /// Number of distinct `(role, member)` edges.
  #[inline]
  #[must_use]
  pub fn edge_cnt(&self) -> usize {
    self.role_li.len()
  }
}
