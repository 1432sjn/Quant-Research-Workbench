// Refresh the result catalog only when a completed analysis makes it stale.
// All catalog reads share an epoch so late responses cannot undo newer data.
export function createRunUpdates({api, onData, onError}) {
  let epoch = 0, dirty = false, syncing = null;
  async function read() {
    const version = ++epoch;
    const rows = await api('/catalog/runs');
    if (version === epoch) onData(rows);
    return rows;
  }
  function request() {
    epoch++;
    dirty = true;
    api.invalidate();
  }
  function flush() {
    if (syncing) return syncing;
    if (!dirty) return Promise.resolve();
    syncing = (async () => {
      while (dirty) {
        dirty = false;
        try { await read(); }
        catch (error) {
          // Keep the displayed results and retry on the next job poll.
          dirty = true;
          onError(error);
          break;
        }
      }
    })().finally(() => { syncing = null; });
    return syncing;
  }
  return {read, request, flush};
}
