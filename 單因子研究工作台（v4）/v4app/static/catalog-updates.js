// Revision-driven synchronization: no catalog traffic while data is unchanged.
// Failed reads keep the last good state and retry; late responses cannot roll it back.
export const catalogKinds = ['pools','datasets','splits','factors','studies','runs','conversations'];
export function createCatalogUpdates({api, onData, onError}) {
  const wanted = new Map(), applied = new Map();
  let syncing = null;
  function observe(revisions) {
    let changed = false;
    for (const kind of catalogKinds) {
      const revision = revisions[kind] ?? 0;
      if (wanted.get(kind) !== revision) { wanted.set(kind, revision); changed = true; }
    }
    if (changed) api.invalidate();
  }
  function flush() {
    if (syncing) return syncing;
    syncing = (async () => {
      const failed = new Set();
      while (true) {
        const pending = [...wanted].filter(([kind, revision]) => applied.get(kind) !== revision && !failed.has(kind));
        if (!pending.length) break;
        const results = await Promise.allSettled(pending.map(([kind]) => api('/catalog/' + kind)));
        const batch = {};
        results.forEach((result, index) => {
          const [kind, revision] = pending[index];
          if (wanted.get(kind) !== revision) return;
          if (result.status === 'fulfilled') batch[kind] = result.value;
          else failed.add(kind);
        });
        if (Object.keys(batch).length) {
          onData(batch);
          for (const [kind, revision] of pending) if (kind in batch) applied.set(kind, revision);
        }
      }
      onError([...failed]);
    })().finally(() => { syncing = null; });
    return syncing;
  }
  return {observe, flush};
}
