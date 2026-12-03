const metrics={rank_ic_mean:'RankIC Mean',rank_ic_ir:'RankIC IR',rank_ic_t_stat:'HAC t-stat',pearson_ic:'Pearson IC',coverage:'Coverage'};
export function createResearchResults(root,{api,esc,fmt,pct,num,metricHeaders,metricRow,report,deleteRuns,showJob,onError}){
 let runs=[],studyId='',selected=new Set(),signature='',comparison=null,jobId=null,sequence=0,loading=false,timer=null,disposed=false,inspected=null;
 const $=s=>root.querySelector(s);
 const current=()=>!disposed&&root.isConnected;
 const ids=()=>runs.filter(r=>selected.has(r.id)).map(r=>r.id);
 root.classList.add('comparison-dashboard');
 root.innerHTML=`<div class="panel-head"><div><p class="eyebrow">FACTOR COMPARISON</p><h2>因子分析比較</h2></div><a id="export-comparison" class="report-export" hidden download>匯出比較 PDF</a></div>
 <p class="hint">僅使用訓練資料。選擇結果後自動計算共同樣本；點選因子名稱查看單因子報告。</p>
 <div class="comparison-controls"><label>報酬期間<select id="comparison-horizon">${[5,10,20,40].map(h=>`<option value="${h}">${h} 個交易日</option>`).join('')}</select></label><label>排名指標<select id="comparison-metric">${Object.entries(metrics).map(([k,v])=>`<option value="${k}">${v}</option>`).join('')}</select></label><span id="comparison-basis" class="hint"></span></div>
 <div id="comparison-status" role="status" class="hint"></div><button id="retry-comparison" hidden>重新計算比較</button><div id="run-update-status" class="hint" role="status" hidden></div>
 <div id="comparison-ranking"></div>
 <details class="comparison-selector"><summary>選擇比較結果 <span id="selection-count"></span></summary><p class="hint">每次最多比較 10 個結果；超過時預設選取最新 10 個。全選亦可用於批次刪除。</p><div class="result-controls"><label class="result-select-all"><input id="select-all-runs" type="checkbox">全選</label><button id="delete-selected-runs" class="danger">刪除勾選結果</button></div><div id="comparison-options"></div></details>
 <h3 class="comparison-section">評估明細</h3><div id="comparison-table" class="scroll"></div>
 <h3 class="comparison-section">因子間相關性</h3><p class="hint">共同有效股日的每日 Spearman 相關平均；各報酬期間分別計算。</p><div id="comparison-matrix" class="scroll"></div>
 <section class="single-inspector"><div class="panel-head"><h3>單因子分析報告</h3><span id="inspected-factor" class="hint" aria-live="polite">尚未選取因子</span></div><div id="single-report"><p class="hint">請點選「評估明細」中的因子名稱查看報告。</p></div></section>`;
 function status(text){$('#comparison-status').textContent=text;}
 function controls(){const n=ids().length,all=$('#select-all-runs');all.checked=runs.length>0&&n===runs.length;all.indeterminate=n>0&&n<runs.length;all.disabled=!runs.length;$('#selection-count').textContent=`（${n} / ${runs.length}）`;$('#delete-selected-runs').disabled=!n;}
 function draw(){
  if(!current())return;
  const h=Number($('#comparison-horizon').value),key=$('#comparison-metric').value;
  const selectedRuns=runs.filter(r=>selected.has(r.id));
  const values=comparison?comparison.common.map(r=>({...r,id:r.run_id})):selectedRuns;
  const rows=values.map(r=>({...r,m:r.metrics.find(m=>m.horizon===h)})).filter(r=>r.m);
  rows.sort((a,b)=>(b.m[key]??-Infinity)-(a.m[key]??-Infinity));
  $('#comparison-basis').textContent=comparison?'共同樣本指標 · 由高到低':selectedRuns.length===1?'單筆原始樣本指標':'原始樣本指標 · 共同樣本尚未就緒';
  const max=Math.max(.000001,...rows.map(r=>Math.abs(r.m[key]||0)));
  const value=v=>key==='coverage'?pct(v):fmt(v);
  $('#comparison-ranking').innerHTML=rows.length?rows.map((r,i)=>{const v=r.m[key],w=v==null?0:Math.abs(v)*50/max;return `<button class="comparison-rank" data-inspect="${r.id}"><span><small>${String(i+1).padStart(2,'0')}</small>${esc(r.name)}</span><span class="rank-track" aria-hidden="true"><i class="${v<0?'negative':''}" style="left:${v<0?50-w:50}%;width:${w}%"></i></span><strong>${value(v)}</strong></button>`;}).join(''):'<p class="empty">尚無選取的分析結果</p>';
  $('#comparison-table').innerHTML=`<table><thead><tr><th>因子／結果</th>${metricHeaders}</tr></thead><tbody>${rows.map(r=>`<tr><td><button class="factor-link" data-inspect="${r.id}">${esc(r.name)}</button><small>${r.id.slice(0,10)}</small></td>${metricRow(r.m)}</tr>`).join('')}</tbody></table>`;
  const matrix=comparison?.correlations.find(m=>m.horizon===h);
  $('#comparison-matrix').innerHTML=matrix?`<p class="hint">${num(matrix.pairs)} 個共同有效股日（${h} 日期間）。共同樣本 Coverage 為條件覆蓋率。</p><table class="matrix"><thead><tr><th>因子</th>${comparison.runs.map((r,i)=>`<th title="${esc(r.name)}">${i+1}</th>`).join('')}</tr></thead><tbody>${matrix.matrix.map((row,i)=>`<tr><th>${i+1}. ${esc(comparison.runs[i].name)}</th>${row.map(v=>`<td style="background:${v==null?'#f4f6f4':v>=0?`rgba(35,139,106,${Math.abs(v)*.25})`:`rgba(188,105,71,${Math.abs(v)*.25})`}">${fmt(v,3)}</td>`).join('')}</tr>`).join('')}</tbody></table>`:'<p class="hint">選取 2 至 10 個分析結果後，自動計算相關矩陣。</p>';
  root.querySelectorAll('[data-inspect]').forEach(b=>b.onclick=()=>inspect(b.dataset.inspect).catch(onError));
  markInspected();
 }
 function markInspected(){
  const run=runs.find(r=>r.id===inspected);
  $('#inspected-factor').textContent=run?run.name+' · '+run.id.slice(0,10):'尚未選取因子';
  root.querySelectorAll('[data-inspect]').forEach(button=>{const active=button.dataset.inspect===inspected;button.setAttribute('aria-pressed',String(active));if(button.classList.contains('factor-link'))button.closest('tr').classList.toggle('inspected-row',active);});
 }
 async function inspect(id){
  inspected=id||null;markInspected();
  if(!id){$('#single-report').dataset.runId='';$('#single-report').innerHTML='<p class="hint">請選擇分析結果。</p>';return;}
  try{await report(id,$('#single-report'));if(inspected===id&&current()){const horizon=$('#single-report #report-horizon');if(horizon){horizon.value=$('#comparison-horizon').value;horizon.onchange?.();}}}catch(e){if(inspected===id&&current())$('#single-report').innerHTML='<p class="notice">讀取失敗，請重新選擇分析結果。</p>';throw e;}
 }
 async function accept(job,version){
  if(!current()||version!==sequence)return;
  if(job.status==='completed'){
   if(!job.result){loading=true;try{job=await api('/catalog/jobs/'+job.id);}finally{loading=false;}}
   if(!current()||version!==sequence)return;
   comparison=job.result;jobId=null;
   const link=$('#export-comparison');link.href='/api/reports/comparisons/'+job.id+'.pdf';link.hidden=false;
   status(job.cache_hit?'已載入保存的比較結果。':'共同樣本比較已完成。');draw();
  }else if(['failed','cancelled','interrupted'].includes(job.status)){jobId=null;status(job.error||'比較未完成，可重新計算。');$('#retry-comparison').hidden=false;}
  else status(`比較${job.status==='queued'?'排隊中':job.status==='cancelling'?'正在取消':'計算中'}${job.progress?.stage?' · '+job.progress.stage:''}；可繼續操作其他頁面。`);
 }
 async function calculate(version){
  if(!current()||version!==sequence)return;
  const chosen=ids();
  if(chosen.length<2||chosen.length>10){status(chosen.length>10?'請減少至 10 個以內，才能自動比較。':chosen.length===1?'目前僅一筆結果，可查看原始指標與單因子報告。':'尚無分析結果或尚未選取。');return;}
  status('正在建立背景比較任務…');
  try{const job=await api('/comparisons',{study_id:studyId,run_ids:chosen});if(!current()||version!==sequence)return;jobId=job.id;await accept(job,version);}
  catch(e){if(current()&&version===sequence){status(e.message);$('#retry-comparison').hidden=false;}}
 }
 function selectionChanged(){
  sequence++;jobId=null;comparison=null;loading=false;clearTimeout(timer);$('#export-comparison').hidden=true;$('#retry-comparison').hidden=true;
  controls();draw();
  if(inspected&&!selected.has(inspected))inspect('');
  const version=sequence;timer=setTimeout(()=>calculate(version),250);
 }
 $('#comparison-horizon').onchange=draw;$('#comparison-metric').onchange=draw;
 $('#select-all-runs').onchange=e=>{selected=new Set(e.target.checked?runs.map(r=>r.id):[]);root.querySelectorAll('[name=run-check]').forEach(el=>{el.checked=selected.has(el.value);});selectionChanged();};
 $('#comparison-options').onchange=e=>{if(e.target.name!=='run-check')return;e.target.checked?selected.add(e.target.value):selected.delete(e.target.value);selectionChanged();};
 $('#delete-selected-runs').onclick=()=>deleteRuns(runs.filter(r=>selected.has(r.id)),studyId);
 $('#retry-comparison').onclick=()=>{selectionChanged();};
 return {
  root,
  update(next,study){
   const sig=study.id+':'+study.split_id+':'+next.map(r=>r.id).join(',');if(sig===signature)return;
   const fresh=studyId!==study.id||!signature,allSelected=runs.length>0&&selected.size===runs.length;
   signature=sig;studyId=study.id;runs=next;
   selected=fresh||allSelected?new Set(runs.slice(0,10).map(r=>r.id)):new Set([...selected].filter(id=>runs.some(r=>r.id===id)));
   $('#comparison-options').innerHTML=runs.map(r=>`<label class="comparison-option"><input name="run-check" type="checkbox" value="${r.id}" ${selected.has(r.id)?'checked':''}><span>${esc(r.name)}<small>${new Date(r.created_at).toLocaleString('zh-TW')} · ${r.id.slice(0,10)}</small></span></label>`).join('');selectionChanged();
  },
  poll(jobs){if(!current()||!jobId||loading)return;const job=jobs.find(j=>j.id===jobId);if(job)accept(job,sequence).catch(e=>{if(current()){status(e.message);$('#retry-comparison').hidden=false;}});},
  dispose(){disposed=true;sequence++;clearTimeout(timer);}
 };
}
