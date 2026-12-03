// Read-only field browser; fetch only after the user opens it.
export function openPoolFields(pool, {api, modal, esc}) {
  modal('股票池可選欄位 · '+pool.name, '<div id="pool-field-browser"><p role="status">正在載入欄位與資料覆蓋…</p></div>');
  const root=document.querySelector('#pool-field-browser');
  const current=()=>root.isConnected&&root.closest('dialog').open;
  async function load(){
    root.innerHTML='<p role="status">正在載入欄位與資料覆蓋…</p>';
    try{
      const fields=await api('/pools/'+pool.id+'/fields');
      if(!current())return;
      const groups=[...new Set(fields.map(f=>f.group))];
      root.innerHTML=`<p class="hint">${esc(pool.start)} — ${esc(pool.end)} · 共 ${fields.length} 個可選欄位。來源報表數不等於有效資料筆數；實際覆蓋仍須於建立研究資料時核對。</p><div class="form-grid"><label class="field">搜尋欄位<input type="search" id="pool-field-search" placeholder="名稱或代碼，例如：外資、營收、raw.close"></label><label class="field">欄位分類<select id="pool-field-group"><option value="">全部分類</option>${groups.map(g=>`<option>${esc(g)}</option>`).join('')}</select></label></div><p id="pool-field-count" class="hint" role="status"></p><div class="scroll" style="max-height:52vh"><table><thead><tr><th>欄位名稱／代碼</th><th>分類</th><th>單位／頻率</th><th>資料可用情況</th></tr></thead><tbody id="pool-field-rows"></tbody></table></div>`;
      const find=s=>root.querySelector(s);
      function availability(f){
        if(f.available!=null)return f.total?`${Number(f.available).toLocaleString()} / ${Number(f.total).toLocaleString()} 筆有效（${(100*f.available/f.total).toFixed(1)}%）`:'無合格成分';
        if(f.source_coverage)return f.source_coverage.cached_reports?`本機 ${Number(f.source_coverage.cached_reports).toLocaleString()} 份來源報表，待核對覆蓋`:'尚無本機來源，可於建立資料時下載';
        return f.id==='adjusted.total_return'?'建立資料時核對公司行動':'沿用固定行情版本，建立時統計';
      }
      function draw(){
        const query=find('#pool-field-search').value.trim().toLowerCase(),group=find('#pool-field-group').value;
        const visible=fields.filter(f=>(!group||f.group===group)&&(!query||[f.id,f.label,f.group].join(' ').toLowerCase().includes(query)));
        find('#pool-field-count').textContent=`顯示 ${visible.length} / ${fields.length} 個可選欄位`;
        find('#pool-field-rows').innerHTML=visible.map(f=>`<tr><td><strong>${esc(f.label)}</strong>${f.required_for_evaluation?' <span class="badge">評估必備</span>':''}<br><small>${esc(f.id)}</small></td><td>${esc(f.group)}</td><td>${esc(f.unit)}<br><small>${esc(({day:'日資料',month:'月資料',quarter:'季資料'})[f.native_frequency]||f.native_frequency||f.frequency)}</small></td><td class="pool-field-description">${esc(availability(f))}<br><small>${esc(f.note||f.coverage_note||f.description)}</small></td></tr>`).join('')||'<tr><td colspan="4">找不到符合的欄位，請調整搜尋或分類。</td></tr>';
      }
      find('#pool-field-search').oninput=draw;find('#pool-field-group').onchange=draw;draw();
    }catch(error){if(current()){root.innerHTML=`<p role="alert">${esc(error.message)}</p><button id="retry-pool-fields">重新載入欄位</button>`;root.querySelector('button').onclick=load;}}
  }
  load();
}
