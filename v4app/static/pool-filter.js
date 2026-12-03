// A compact, keyboard-accessible filter editor. Selection state lives outside
// the DOM so searching or collapsing a picker never discards selected tags.
export function openPoolFilter(pool, {api, modal, close, esc, onJob, toast}) {
  const dimensions = [['market', '市場'], ['product', '股票種類'], ['industry', '產業']];
  const nodes = pool.taxonomy.nodes.filter(n => n.dimension && n.id !== n.dimension);
  const labels = new Map(nodes.map(n => [n.id, n]));
  const defaults = {market: 'market:TWSE', product: 'product:stock', industry: 'technology'};
  let rules = (pool.conditions?.length ? pool.conditions : Object.values(defaults).map(id => ({tags:[id]})))
    .map(c => ({dimension: labels.get(c.tags[0])?.dimension || 'market', tags: [...c.tags]}));
  let openRule = -1, manualRows = [], manualReady = false, manualLoading = false, selected = new Set(), submitting = false, manualPage = 0;
  modal('建立篩選股票池', `
    <form id="filter-editor" novalidate>
      <div class="filter-scroll">
        <p class="filter-intro">從既有股票池縮小範圍，建立適合這次研究的新版本。</p>
        <div class="filter-source"><span class="filter-source-icon" aria-hidden="true">▦</span><div><span class="filter-label">來源股票池</span><strong>${esc(pool.name)}</strong></div><span class="filter-source-period">${esc(pool.start)} — ${esc(pool.end)}</span></div>
        <label class="field filter-name-field" for="filter-name">新股票池名稱<input id="filter-name" name="name" value="${esc(pool.name)} · 篩選" maxlength="160" required autocomplete="off"></label>
        <div class="filter-section-heading"><div><h3>篩選條件 <span id="filter-rule-count"></span></h3><p>不同條件需同時符合，同一條件可選多個標籤。</p></div><span class="filter-logic">全部符合 <b>AND</b></span></div>
        <div id="condition-list"></div>
        <div class="filter-add-row"><button type="button" id="add-condition">＋ 新增條件</button><span id="filter-add-hint"></span></div>
        <div class="filter-manual"><label class="filter-manual-heading" for="manual-enabled"><div><strong>手動限定證券</strong><span>再從來源股票池中，選擇要保留的標的。</span></div><input id="manual-enabled" type="checkbox" role="switch"><span class="filter-switch" aria-hidden="true"></span></label><div id="manual-list" hidden></div></div>
      </div>
      <footer class="filter-footer"><div class="filter-footer-copy"><span id="filter-summary"></span><p id="filter-error" role="alert" hidden></p><p id="filter-submit-status" role="status" hidden></p></div><div class="filter-footer-actions"><button type="button" id="filter-cancel">取消</button><button type="submit" id="filter-submit" class="primary">建立篩選股票池 <span aria-hidden="true">→</span></button></div></footer>
    </form>`, 'pool-filter-dialog');
  const form = document.querySelector('#filter-editor');
  const find = s => form.querySelector(s), all = s => [...form.querySelectorAll(s)];
  const current = () => form.isConnected && document.querySelector('#dialog').open;
  const dimensionLabel = d => dimensions.find(([id]) => id === d)?.[1] || d;
  function error(message) {find('#filter-error').textContent=message;find('#filter-error').hidden=!message;}
  function updateSummary() {
    const count=rules.reduce((n,r)=>n+r.tags.length,0);
    find('#filter-rule-count').textContent=rules.length;
    find('#filter-summary').textContent=(rules.length?`${rules.length} 組條件 · ${count} 個標籤`:'不限制標籤')+(find('#manual-enabled').checked&&manualReady?` · 手選 ${selected.size} 檔`:'');
    find('#add-condition').disabled=submitting||rules.length>=dimensions.length;
    find('#filter-add-hint').textContent=rules.length>=dimensions.length?'已加入全部類別，可在各條件中多選標籤。':'';
    find('#filter-submit').disabled=submitting;
  }
  function drawTags(index) {
    const rule=rules[index], container=find(`[data-selected-tags="${index}"]`);
    container.innerHTML=rule.tags.map(id=>`<span class="filter-chip"><span>${esc(labels.get(id)?.label||id)}</span><button type="button" data-unselect="${esc(id)}" data-rule="${index}" aria-label="移除${esc(labels.get(id)?.label||id)}標籤">×</button></span>`).join('')+`<button type="button" class="filter-picker-toggle" data-picker="${index}" aria-expanded="${openRule===index}" aria-controls="filter-picker-${index}">${rule.tags.length?'編輯標籤':'＋ 選擇標籤'}<span aria-hidden="true">⌄</span></button>`;
    container.classList.toggle('needs-selection',!rule.tags.length);
  }
  function drawOptions(index, query='') {
    const rule=rules[index], q=query.trim().toLocaleLowerCase();
    const available=nodes.filter(n=>n.dimension===rule.dimension&&n.label.toLocaleLowerCase().includes(q));
    find(`[data-tag-options="${index}"]`).innerHTML=available.map(n=>`<label class="filter-tag-option ${rule.tags.includes(n.id)?'selected':''}"><input type="checkbox" data-tag-choice="${esc(n.id)}" data-rule="${index}" ${rule.tags.includes(n.id)?'checked':''}><span>${esc(n.label)}</span>${['technology','product:stock'].includes(n.parent_id)?`<small>${esc(labels.get(n.parent_id)?.label||'')}</small>`:''}</label>`).join('')||'<p class="filter-no-results">找不到符合的標籤，試試其他關鍵字。</p>';
  }
  function drawRules() {
    find('#condition-list').innerHTML=rules.map((r,i)=>`${i?'<div class="filter-join"><span>且</span></div>':''}<section class="filter-rule" aria-label="${esc(dimensionLabel(r.dimension))}條件">
      <div class="filter-rule-main"><span class="filter-rule-number">${String(i+1).padStart(2,'0')}</span><select data-dimension="${i}" aria-label="第 ${i+1} 個條件類別">${dimensions.map(([id,label])=>`<option value="${id}" ${id===r.dimension?'selected':''} ${id!==r.dimension&&rules.some(other=>other.dimension===id)?'disabled':''}>${label}</option>`).join('')}</select><span class="filter-match">符合任一</span><div class="filter-selected-tags" data-selected-tags="${i}"></div><button type="button" class="filter-remove-rule" data-remove-rule="${i}" aria-label="移除${esc(dimensionLabel(r.dimension))}條件" title="移除此條件">×</button></div>
      <div class="filter-picker" id="filter-picker-${i}" ${openRule===i?'':'hidden'}><div class="filter-picker-head"><input type="search" data-tag-search="${i}" aria-label="搜尋${esc(dimensionLabel(r.dimension))}標籤" placeholder="搜尋${esc(dimensionLabel(r.dimension))}標籤…" autocomplete="off"><button type="button" data-picker-done="${i}">完成</button></div><div class="filter-tag-options" data-tag-options="${i}"></div><p class="filter-picker-note">可勾選多個標籤，符合其中一個即可。</p></div>
    </section>`).join('')||'<div class="filter-no-rules">尚未設定條件。新增條件開始篩選，或使用手動限定證券。</div>';
    rules.forEach((r,i)=>{drawTags(i);drawOptions(i);});updateSummary();
  }
  function togglePicker(index) {
    openRule=openRule===index?-1:index;
    rules.forEach((r,i)=>{find(`#filter-picker-${i}`).hidden=openRule!==i;drawTags(i);});
    if(openRule>=0)find(`[data-tag-search="${index}"]`).focus();
  }
  find('#condition-list').onclick=e=>{
    const picker=e.target.closest('[data-picker]'),done=e.target.closest('[data-picker-done]'),remove=e.target.closest('[data-remove-rule]'),unselect=e.target.closest('[data-unselect]');
    if(picker)togglePicker(Number(picker.dataset.picker));
    if(done){const i=Number(done.dataset.pickerDone);togglePicker(i);find(`[data-picker="${i}"]`).focus();}
    if(remove){rules.splice(Number(remove.dataset.removeRule),1);openRule=-1;drawRules();error('');}
    if(unselect){const i=Number(unselect.dataset.rule);rules[i].tags=rules[i].tags.filter(id=>id!==unselect.dataset.unselect);drawTags(i);drawOptions(i,find(`[data-tag-search="${i}"]`).value);updateSummary();}
  };
  find('#condition-list').onchange=e=>{
    if(e.target.matches('[data-dimension]')){const i=Number(e.target.dataset.dimension),d=e.target.value;rules[i]={dimension:d,tags:labels.has(defaults[d])?[defaults[d]]:[]};openRule=-1;drawRules();}
    if(e.target.matches('[data-tag-choice]')){const i=Number(e.target.dataset.rule),id=e.target.dataset.tagChoice;rules[i].tags=e.target.checked?[...new Set([...rules[i].tags,id])]:rules[i].tags.filter(t=>t!==id);e.target.closest('label').classList.toggle('selected',e.target.checked);drawTags(i);updateSummary();error('');}
  };
  find('#condition-list').oninput=e=>{if(e.target.matches('[data-tag-search]'))drawOptions(Number(e.target.dataset.tagSearch),e.target.value);};
  find('#condition-list').onkeydown=e=>{if(e.key==='Escape'&&openRule>=0){e.preventDefault();e.stopPropagation();const index=openRule;togglePicker(index);find(`[data-picker="${index}"]`).focus();}};
  find('#add-condition').onclick=()=>{const next=dimensions.find(([d])=>!rules.some(r=>r.dimension===d));if(!next)return;rules.push({dimension:next[0],tags:[defaults[next[0]]]});openRule=-1;drawRules();error('');};
  find('#filter-name').oninput=()=>{error('');updateSummary();};
  find('#filter-cancel').onclick=close;

  function matchingSecurities() {
    const q=(find('#manual-search')?.value||'').trim().toLocaleLowerCase();
    return manualRows.filter(r=>(r.symbol+' '+r.name).toLocaleLowerCase().includes(q));
  }
  function updateManualCount() {find('#manual-count').textContent=`已選 ${selected.size.toLocaleString()} / ${manualRows.length.toLocaleString()} 檔`;updateSummary();}
  function drawSecurities() {
    const rows=matchingSecurities();
    find('#manual-options').innerHTML=rows.slice(manualPage*100,(manualPage+1)*100).map(r=>`<label class="filter-security"><input type="checkbox" data-security="${esc(r.security_id)}" ${selected.has(r.security_id)?'checked':''}><strong>${esc(r.symbol)}</strong><span>${esc(r.name)}</span><small>${esc(r.market)}</small></label>`).join('')||'<p class="filter-no-results">找不到符合的證券。</p>';
    find('#manual-pages').innerHTML=`<span class="hint">符合 ${rows.length.toLocaleString()} 檔 · 第 ${manualPage+1} / ${Math.max(1,Math.ceil(rows.length/100))} 頁</span><button type="button" id="manual-prev" ${manualPage===0?'disabled':''}>上一頁</button><button type="button" id="manual-next" ${(manualPage+1)*100>=rows.length?'disabled':''}>下一頁</button>`;
    find('#manual-prev').onclick=()=>{manualPage--;drawSecurities();};find('#manual-next').onclick=()=>{manualPage++;drawSecurities();};
    updateManualCount();
  }
  async function loadManual() {
    if(manualReady||manualLoading)return;
    manualLoading=true;find('#manual-list').innerHTML='<p class="filter-loading" role="status">正在載入來源股票池的證券…</p>';updateSummary();
    try {
      let rows=[],offset=0;
      while(true){const response=await api(`/pools/${pool.id}/preview?offset=${offset}`);if(!current())return;rows.push(...response.rows);if(rows.length>=response.total||!response.rows.length)break;offset+=response.rows.length;}
      manualRows=[...new Map(rows.map(r=>[r.security_id,r])).values()];selected=new Set(manualRows.map(r=>r.security_id));manualReady=true;
      manualRows.sort((a,b)=>a.symbol.localeCompare(b.symbol));
      find('#manual-list').innerHTML='<div class="filter-manual-tools"><input id="manual-search" type="search" aria-label="搜尋證券" placeholder="搜尋代號或名稱…"><span id="manual-count"></span></div><div class="filter-manual-select"><button type="button" id="manual-select-all">全選搜尋結果</button><button type="button" id="manual-clear">取消選取搜尋結果</button></div><div id="manual-options"></div><div id="manual-pages" class="actions"></div>';
      find('#manual-search').oninput=()=>{manualPage=0;drawSecurities();};
      find('#manual-select-all').onclick=()=>{matchingSecurities().forEach(r=>selected.add(r.security_id));drawSecurities();error('');};
      find('#manual-clear').onclick=()=>{matchingSecurities().forEach(r=>selected.delete(r.security_id));drawSecurities();};
      find('#manual-options').onchange=e=>{if(!e.target.matches('[data-security]'))return;if(e.target.checked)selected.add(e.target.dataset.security);else selected.delete(e.target.dataset.security);updateManualCount();error('');};
      drawSecurities();
    } catch(e) {
      if(current()){find('#manual-list').innerHTML=`<p class="filter-inline-error">${esc(e.message)}</p><button type="button" id="manual-retry">重新載入</button>`;find('#manual-retry').onclick=loadManual;}
    } finally {manualLoading=false;if(current())updateSummary();}
  }
  find('#manual-enabled').onchange=()=>{find('#manual-list').hidden=!find('#manual-enabled').checked;if(find('#manual-enabled').checked)loadManual();error('');updateSummary();};
  form.onsubmit=async e=>{
    e.preventDefault();if(submitting)return;
    const name=find('#filter-name').value.trim(),manual=find('#manual-enabled').checked;
    if(!name){error('請輸入新股票池名稱。');find('#filter-name').focus();return;}
    const empty=rules.findIndex(r=>!r.tags.length);
    if(empty>=0){error(`請為「${dimensionLabel(rules[empty].dimension)}」選取至少一個標籤，或移除這個條件。`);if(openRule!==empty)togglePicker(empty);return;}
    if(manual&&!manualReady){error('證券清單尚未載入完成，請稍候或重新載入。');return;}
    if(manual&&!selected.size){error('請勾選至少一檔證券，或關閉手動限定。');return;}
    const payload={parent_id:pool.id,name,conditions:rules.map(r=>({tags:[...r.tags]})),manual_ids:manual?[...selected]:null};
    submitting=true;error('');find('#filter-submit').textContent='正在送出…';find('#filter-submit-status').hidden=false;find('#filter-submit-status').textContent='正在建立背景任務，請稍候。';updateSummary();
    try {
      const job=await api('/pools/filter/jobs',payload);
      if(current())close();
      await onJob(job.id);
    } catch(e) {
      if(current()){error(e.message);find('#filter-submit-status').hidden=true;}else toast(e.message,true);
    } finally {
      submitting=false;
      if(current()){find('#filter-submit').innerHTML='建立篩選股票池 <span aria-hidden="true">→</span>';updateSummary();}
    }
  };
  drawRules();
}
