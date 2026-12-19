// Small, short-lived UI cache. Live jobs/chat/health always reach the server.
export function createApi(fetcher = fetch, now = Date.now, readTimeoutMs = 30000) {
  const cache = new Map(), pending = new Map();
  let generation = 0, bytes = 0;
  const invalidate = () => { generation++; cache.clear(); pending.clear(); bytes = 0; };
  function lifetime(path) {
    if (/^\/catalog\/(jobs|conversations)(\/|$)/.test(path)) return 0;
    if (/^\/catalog\/[^/?]+$/.test(path)) return 8000;
    if (/^\/pools\/[^/]+\/(fields|preview)(\?|$)/.test(path) || /^\/catalog\/(pools|datasets|splits|factors|studies|runs)\//.test(path)) return 60000;
    return 0;
  }
  async function api(path, body) {
    const ttl = body === undefined ? lifetime(path) : 0;
    const hit = cache.get(path);
    if (ttl && hit && hit.until > now()) {
      cache.delete(path); cache.set(path, hit); return hit.value;
    }
    if (ttl && pending.has(path)) return pending.get(path);
    const version = generation;
    const request = (async () => {
      const controller = body === undefined ? new AbortController() : null;
      const timer = controller ? setTimeout(() => controller.abort(), readTimeoutMs) : null;
      try {
      const response = await fetcher('/api' + path, {
        method: body === undefined ? 'GET' : 'POST',
        headers: {'Content-Type': 'application/json'},
        ...(controller ? {signal: controller.signal} : {}),
        ...(body === undefined ? {} : {body: JSON.stringify(body)})
      });
      let value;
      try { value = await response.json(); }
      catch { throw Error('服務沒有回傳有效資料，請確認 v4 是否仍在執行。'); }
      if (!response.ok) throw Error(typeof value.detail === 'string' ? value.detail : JSON.stringify(value.detail));
      if (body !== undefined && !['/datasets/plan','/compatibility','/compare'].includes(path)) invalidate();
      if (ttl && version === generation) {
        const size = new TextEncoder().encode(JSON.stringify(value)).length;
        if (cache.has(path)) { bytes -= cache.get(path).size; cache.delete(path); }
        if (size <= 8 * 1024 * 1024) {
          cache.set(path, {value, size, until: now() + ttl}); bytes += size;
          while (cache.size > 64 || bytes > 8 * 1024 * 1024) {
            const key = cache.keys().next().value; bytes -= cache.get(key).size; cache.delete(key);
          }
        }
      }
      return value;
      } catch (error) {
        if (controller?.signal.aborted) throw Error('資料讀取逾時，正在重試；已顯示的資訊會保留。');
        throw error;
      } finally { if (timer !== null) clearTimeout(timer); }
    })();
    if (ttl) pending.set(path, request);
    try { return await request; }
    finally { if (pending.get(path) === request) pending.delete(path); }
  }
  api.invalidate = invalidate;
  return api;
}
