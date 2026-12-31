impl<P: SysViewHostSpi> SysEvalHost<P> {
  /// Replays one volatile builtin outcome recorded at the active cursor.
  fn replay_volatile_builtin(&self, id: FuncId) -> Result<Option<OwnedDatum>> {
    self.provider.replay_volatile_scalar(id)
  }

  /// Records one volatile builtin outcome for the active replay frame.
  fn record_volatile_builtin(&self, id: FuncId, value: OwnedDatum) {
    self.provider.record_volatile_scalar(id, value);
  }
}
