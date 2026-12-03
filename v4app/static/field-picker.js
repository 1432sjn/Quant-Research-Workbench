export function mountFieldPicker(root, fields, esc, onChange) {
  const selected=new Set(fields.filter(f=>f.default_selected||f.required_for_evaluation).map(f=>f.id));
  const groups=[...new Set(fields.map(f=>f.group))];let group='全部',query='';
  root.className='field-picker';
  root.innerHTML=`<div class="field-picker-top"><h3>下載欄位 <span class="badge">${fields.length} 項</span></h3><span id="field-count" aria-live="polite"></span></div><input type="search" id="field-search" aria-label="搜尋下載欄位" placeholder="搜尋欄位，例如：外資、營收、每股盈餘…"><div class="field-groups" role="group" aria-label="欄位分類">${['全部',...groups].map(g=>`<button type="button" data-field-group="${esc(g)}">${esc(g)} <span>${g==='全部'?fields.length:fields.filter(f=>f.group===g).length}</span></button>`).join('')}</div><div class="field-picker-actions"><button type="button" id="field-select">選取目前顯示欄位</button><button type="button" id="field-clear">清除目前選取</button><button type="button" id="field-default">恢復基本欄位</button></div><p class="hint" id="field-note"></p><div class="field-picker-list" id="field-options"></div><p class="hint field-picker-foot">評估必備欄位固定保留。來源報表數不代表每檔都有資料，實際有效筆數於建立後顯示。</p>`;
  const $=s=>root.querySelector(s),visible=()=>fields.filter(f=>(group==='全部'||f.group===group)&&(!query||[f.id,f.label,f.group].join(' ').toLowerCase().includes(query)));
  function count(){$('#field-count').textContent=`已選 ${selected.size} / ${fields.length} 項`;}
  function draw(){
    root.querySelectorAll('[data-field-group]').forEach(b=>{b.classList.toggle('active',b.dataset.fieldGroup===group);b.setAttribute('aria-pressed',String(b.dataset.fieldGroup===group));});
    $('#field-note').textContent=['月營收','財務報表'].includes(group)?'原生月／季資料會另存觀測表。只有版本已可得的資料才對齊到交易日；尚未確認時點不會回填歷史。':'';
    $('#field-note').hidden=!$('#field-note').textContent;
    $('#field-options').innerHTML=visible().map(f=>`<label class="field-option ${selected.has(f.id)?'selected':''}"><input type="checkbox" data-field="${esc(f.id)}" ${selected.has(f.id)?'checked':''} ${f.required_for_evaluation?'disabled':''}><span><strong>${esc(f.label)}</strong><small>${esc(f.id)} · ${esc(f.unit)} · ${f.native_frequency==='month'?'月資料':f.native_frequency==='quarter'?'季資料':'日資料'}</small><small class="field-availability">${f.required_for_evaluation?'評估必備 · ':''}${f.available!=null?(f.total?(100*f.available/f.total).toFixed(1)+'% 有效':'無合格成分'):f.source_coverage?(f.source_coverage.cached_reports?'本機 '+f.source_coverage.cached_reports.toLocaleString()+' 份來源報表':'尚無來源，可下載'):f.id==='adjusted.total_return'?'建立時核對公司行動':'沿用固定行情版本'}</small></span></label>`).join('')||'<p class="filter-no-results">找不到符合的欄位，請試其他關鍵字。</p>';
    count();
  }
  root.onclick=e=>{const button=e.target.closest('[data-field-group]');if(button){group=button.dataset.fieldGroup;draw();}};
  root.onchange=e=>{if(!e.target.matches('[data-field]'))return;const id=e.target.dataset.field;e.target.checked?selected.add(id):selected.delete(id);e.target.closest('label').classList.toggle('selected',e.target.checked);count();onChange();};
  $('#field-search').oninput=e=>{query=e.target.value.trim().toLowerCase();draw();};
  $('#field-select').onclick=()=>{visible().forEach(f=>selected.add(f.id));draw();onChange();};
  $('#field-clear').onclick=()=>{visible().filter(f=>!f.required_for_evaluation).forEach(f=>selected.delete(f.id));draw();onChange();};
  $('#field-default').onclick=()=>{selected.clear();fields.filter(f=>f.default_selected||f.required_for_evaluation).forEach(f=>selected.add(f.id));draw();onChange();};
  draw();return {getSelected:()=>fields.filter(f=>selected.has(f.id)).map(f=>f.id)};
}
