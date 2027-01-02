impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvStore> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  /// Compiles the hierarchy side table carried by `id`.
  fn build_hierarchy_exec(&mut self, hierarchy: &HierarchyPlan) -> Result<PhysExec<B>> {
    let child = self.build(hierarchy.input)?;
    let base_ty = child.schema().to_vec();
    let mut out_ty = base_ty.clone();
    // Parent columns let `PRIOR` read real parent values in the SELECT list
    // and residual WHERE, not the pseudo columns that follow them.
    out_ty.extend_from_slice(&base_ty);
    out_ty.push(SqlType::Int8);
    out_ty.push(SqlType::Bool);
    out_ty.push(SqlType::Bool);
    for _ in &hierarchy.path_li {
      out_ty.push(SqlType::Text);
    }
    let start_with = hierarchy.start_with.map(|expr| self.pred(expr));
    let connect_by = self.pred(hierarchy.connect_by);
    let mut sibling_key_li = Vec::with_capacity(hierarchy.sibling_key_li.len());
    for key in &hierarchy.sibling_key_li {
      sibling_key_li.push(SiblingKey {
        expr: self.expr(key.expr),
        dir: key.dir,
        null_order: key.null_order,
      });
    }
    Ok(PhysExec::<B>::Hierarchy(Box::new(HierarchyExec::new(
      Box::new(child),
      HierarchyCfg {
        out_ty,
        base_width: hierarchy.base_width as usize,
        start_with,
        connect_by,
        nocycle: hierarchy.nocycle,
        path_li: hierarchy.path_li.clone(),
        sibling_key_li,
        max_depth: hierarchy.max_depth,
        uses_prior: hierarchy.uses_prior,
      },
    ))))
  }

  /// Compiles the sequence side table carried by `id`.
  fn build_sequence_exec(&mut self, sequence: &SequencePlan) -> Result<PhysExec<B>> {
    let child = self.build(sequence.input)?;
    let out_ty = SequenceExec::<B>::output_ty(child.schema(), sequence.call_li.len());
    let mut exec = SequenceExec::new(Box::new(child), out_ty, sequence.call_li.clone())?;
    // Every occurrence carries the catalog policy the binder resolved; an
    // occurrence the snapshot omitted keeps the runtime default policy.
    let meta_li =
      sequence
        .call_li
        .iter()
        .enumerate()
        .map(|(index, _)| {
          sequence.meta_li.get(index).cloned().flatten().map_or_else(
            SequenceMeta::default,
            |meta| SequenceMeta {
              start: meta.start,
              increment: meta.increment,
              min_value: meta.min_value,
              max_value: meta.max_value,
              cycle: meta.cycle,
            },
          )
        })
        .collect();
    let seq_id_li = sequence
      .call_li
      .iter()
      .enumerate()
      .map(|(index, _)| {
        sequence
          .meta_li
          .get(index)
          .and_then(Option::as_ref)
          .map(|meta| (meta.schema_id.get(), u64::from(meta.pg_oid.get())))
      })
      .collect();
    exec = exec.with_meta_li(meta_li).with_seq_id_li(seq_id_li);
    let exec = match &self.sequence_state {
      Some(state) => exec.with_state(Rc::clone(state)),
      None => exec,
    };
    Ok(PhysExec::<B>::Sequence(Box::new(exec)))
  }
}
