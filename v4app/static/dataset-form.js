import {mountFieldPicker} from './field-picker.js';
export function openDatasetForm(pools, poolId, {api, modal, close, esc, options, splitView, onJob, toast}) {
  if (!pools.length) return toast('請先建立股票池。');
  const pool = pools.find(p => p.id === poolId) || pools.find(p => p.kind === 'filtered') || pools[0];
  modal('建立研究資料集', `<form id="dataset-form"><div class="step-label">選擇資料 → 規劃切分 → 下載與品質檢查</div>
    <label class="field">資料集名稱<input id="ds-name" required value="${esc(pool.name)} · 研究資料"></label>
    <label class="field">股票池版本<select id="ds-pool">${options(pools,pool.id)}</select></label>
    <div class="form-grid"><label class="field">研究開始<input id="ds-start" type="date" required></label><label class="field">研究結束<input id="ds-end" type="date" required></label></div>
    <div id="ds-fields"></div><label class="check field-fetch"><input type="checkbox" id="ds-fetch-extra"><span>下載缺少的法人、營收與財報來源<small>未勾選時使用本機快取；勾選後在背景補充，每次最多 100 份來源報表，缺口會記錄在資料規格。</small></span></label>
    <div class="divider"></div><div class="form-grid"><label class="field">訓練：驗證：測試比例<input id="ds-ratios" value="6:2:2" required></label><label class="field">預計因子所需歷史筆數<input id="ds-history" type="number" min="1" max="1000" value="20" required></label></div>
    <p class="hint">預熱使用訓練區間內資料；若需更早開始產生訊號，請向前延長研究開始日。驗證與測試不會供因子分析使用。</p>
    <button type="button" id="ds-plan" disabled>預覽切分與可評估長度</button><div id="ds-plan-result" aria-live="polite"></div>
    <p id="ds-error" class="form-error" role="alert" hidden></p>
    <div class="actions end"><button type="submit" class="primary" id="ds-submit" disabled>建立快照與切分</button></div></form>`);
  const form = document.querySelector('#dataset-form'), $ = s => form.querySelector(s);
  const current = () => form.isConnected && form.closest('dialog').open;
  let loadVersion = 0, revision = 0, ready = false, planning = false, submitting = false, planned = null, picker=null;
  const payload = () => ({name: $('#ds-name').value.trim(), pool_id: $('#ds-pool').value, start: $('#ds-start').value, end: $('#ds-end').value,
    fields: picker?.getSelected()||[],fetch_extra:$('#ds-fetch-extra').checked,ratios: $('#ds-ratios').value.split(':').map(Number), history_bars: Number($('#ds-history').value)});
  function buttons() { $('#ds-plan').disabled = !ready || planning || submitting; $('#ds-submit').disabled = !ready || !planned || submitting; }
  function error(message = '') { $('#ds-error').textContent = message; $('#ds-error').hidden = !message; }
  function invalidate() { revision++; planned = null; $('#ds-plan-result').innerHTML = ''; error(); buttons(); }
  async function load() {
    const version = ++loadVersion, selected = pools.find(p => p.id === $('#ds-pool').value);
    invalidate(); ready = false; picker=null; buttons();
    if (!selected) { error('此股票池已移出清單，請重新選擇。'); return; }
    for (const [id,value] of [['#ds-start',selected.start],['#ds-end',selected.end]]) {
      $(id).value = value; $(id).min = selected.start; $(id).max = selected.end;
    }
    $('#ds-fields').innerHTML = '<p class="loading-note" role="status">正在讀取欄位與可用筆數…</p>';
    try {
      const fields = await api('/pools/' + selected.id + '/fields');
      if (!current() || version !== loadVersion) return;
      picker=mountFieldPicker($('#ds-fields'),fields,esc,invalidate);
      ready = true;
    } catch (e) {
      if (!current() || version !== loadVersion) return;
      $('#ds-fields').innerHTML = '<button type="button" id="ds-retry">重試載入欄位</button>'; error(e.message); $('#ds-retry').onclick = load;
    }
    if (current() && version === loadVersion) buttons();
  }
  // Bind before the first request: loading never leaves an inert form.
  form.oninput = e => { if (e.target.id !== 'ds-pool'&&!e.target.closest('#ds-fields')) invalidate(); };
  $('#ds-pool').onchange = load;
  $('#ds-plan').onclick = async () => {
    if (!ready || planning || submitting || !form.reportValidity()) return;
    planning = true; planned = null; error(); buttons(); $('#ds-plan').textContent = '正在計算切分…';
    const version = revision, input = payload();
    try {
      const result = await api('/datasets/plan', input);
      if (!current() || version !== revision) return;
      $('#ds-plan-result').innerHTML = splitView(result.parts) + `<p class="hint" style="margin-top:18px">預熱 ${result.history_bars} 筆後，5／10／20／40 日報酬可評估訊號日上限：${Object.values(result.usable_signal_days).join('／')} 日。實際另受缺值影響。</p>`;
      planned = JSON.stringify(input);
    } catch (e) { if (current() && version === revision) error(e.message); }
    finally { planning = false; if (current()) { $('#ds-plan').textContent = '預覽切分與可評估長度'; buttons(); } }
  };
  form.onsubmit = async e => {
    e.preventDefault(); if (submitting || !ready || !planned) return;
    const input = payload(); if (planned !== JSON.stringify(input)) { invalidate(); error('設定已變更，請重新預覽切分。'); return; }
    submitting = true; error(); buttons(); $('#ds-submit').textContent = '正在送出背景任務…';
    try { const job = await api('/datasets', input); if (current()) close(); await onJob(job.id); }
    catch (e) { if (current()) error(e.message); else toast(e.message, true); }
    finally { submitting = false; if (current()) { $('#ds-submit').textContent = '建立快照與切分'; buttons(); } }
  };
  load();
  return {updatePools(next) {
    if (!current()) return;
    const select = $('#ds-pool'), id = select.value, label = select.selectedOptions[0]?.textContent || '原股票池';
    pools = next;
    const available = pools.some(p => p.id === id);
    select.innerHTML = (!available ? `<option value="${esc(id)}">${esc(label.replace(/（已移出清單）$/, ''))}（已移出清單）</option>` : '') + options(pools,id);
    select.value = id;
    if (!available) { loadVersion++; ready = false; invalidate(); error('此股票池已移出清單，請重新選擇；已填寫內容仍保留。'); }
    else if (!ready && picker) { ready = true; error(); buttons(); }
  }};
}
