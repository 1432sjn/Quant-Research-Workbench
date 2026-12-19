import {createResearchResults} from './research-results.js';
import {availableStudySplits} from './study-datasets.js';
import {editDatasetFields} from './dataset-edit.js';
import {openPoolFilter} from './pool-filter.js';
import {openPoolFields} from './pool-fields.js';
import {openDatasetForm} from './dataset-form.js';
import {createApi} from './api.js';
import {createCatalogUpdates} from './catalog-updates.js';
const $=s=>document.querySelector(s), $$=s=>[...document.querySelectorAll(s)];
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=(v,n=4)=>v===null||v===undefined?'—':Number(v).toLocaleString('en-US',{maximumFractionDigits:n,minimumFractionDigits:n});
const num=v=>Number(v||0).toLocaleString('en-US');
const pct=v=>v==null?'—':fmt(v*100,1)+'%';
const short=v=>(v||'').slice(0,10), active=j=>j&&['queued','running','cancelling'].includes(j.status);
const statusText={queued:'等待執行',running:'執行中',cancelling:'正在取消',cancelled:'已取消',failed:'執行失敗',completed:'已完成',interrupted:'服務重啟中斷'};
const state={system:'data',tab:'pools',pools:[],datasets:[],splits:[],factors:[],studies:[],runs:[],conversations:[],jobs:[],pool:null,study:null,conversation:null,chat:null,jobCursor:0,stream:'',lastJob:null,compare:[]};
const api=createApi();
let runUpdateError='', datasetFormController=null, dialogResource=null, conversationVersion=0;
const catalogUpdates=createCatalogUpdates({
 api,
 onData:batch=>{Object.assign(state,batch);syncLiveUi(Object.keys(batch));},
 onError:kinds=>{runUpdateError=kinds.length?'部分資訊暫時無法更新，保留上次資料並自動重試…':'';drawSyncStatus();}
});
function drawSyncStatus(){
 const el=$('#sync-status');if(el){el.textContent=runUpdateError;el.hidden=!runUpdateError;}
 drawRunUpdateStatus();
}
function toast(text,error=false){if(error&&$('#dialog').open){$('#dialog-feedback').textContent=text;$('#dialog-feedback').hidden=false;$('#dialog-feedback').scrollIntoView({block:'nearest'});return;}$('#toast').textContent=text;$('#toast').className=error?'error':'';$('#toast').hidden=false;clearTimeout(toast.timer);toast.timer=setTimeout(()=>$('#toast').hidden=true,error?9000:4200)}
async function act(fn){try{return await fn()}catch(e){toast(e.message,true)}}
function modal(title,html,variant=''){ datasetFormController=null;dialogResource=null;$('#dialog').className=variant;$('#dialog-feedback').hidden=true;$('#dialog-feedback').textContent='';$('#dialog-title').textContent=title;$('#dialog-body').innerHTML=html;const link=$('#dialog-body a[href^="/api/export/"]');if(link){const parts=link.getAttribute('href').split('/');dialogResource={kind:parts[3],id:parts[4]};}if(!$('#dialog').open)$('#dialog').showModal();syncDialog()}
function close(){ $('#dialog').close();datasetFormController=null;dialogResource=null; }
$('#close-dialog').onclick=close;
$('#dialog').addEventListener('click',e=>{if(e.target===$('#dialog')){const r=e.target.getBoundingClientRect();if(e.clientX<r.left||e.clientX>r.right||e.clientY<r.top||e.clientY>r.bottom)close()}});
const empty=(title,text)=>`<div class="empty"><strong>${esc(title)}</strong>${esc(text)}</div>`;
const options=(items,selected)=>items.map(i=>`<option value="${esc(i.id)}" ${i.id===selected?'selected':''}>${esc(i.name)}</option>`).join('');
const specLink=(kind,id,label='下載規格')=>`<a href="/api/export/${kind}/${id}/spec.json" download>${label}</a>`;
function tabs(){return `<div class="tabs">${(state.system==='data'?[['pools','股票池清單'],['datasets','研究資料']]:[['studies','因子研究'],['builder','因子建構'],['library','因子管理']]).map(([id,name])=>`<button data-tab="${id}" class="${state.tab===id?'active':''}">${name}</button>`).join('')}</div>`}
function bindTabs(){ $$('[data-tab]').forEach(b=>b.onclick=()=>act(async()=>{state.tab=b.dataset.tab;await render()})) }
async function refresh(){return syncCatalogs(true);}
$$('[data-system]').forEach(b=>b.onclick=()=>act(async()=>{state.system=b.dataset.system;state.tab=state.system==='data'?'pools':'studies';await render()}));
function deleteRuns(runs,studyId){
 if(!runs.length)return;
 modal('刪除因子分析結果',`<p>將以下 ${runs.length} 個結果從研究清單移除：</p><ul>${runs.map(r=>`<li><strong>${esc(r.name)}</strong> <span class="hint">${short(r.id)}</span></li>`).join('')}</ul><p class="hint">歷史紀錄與快照保留，因子、研究資料及其他分析結果不受影響。</p><div class="actions end"><button id="cancel-delete-runs">取消</button><button id="confirm-delete-runs" class="danger">確認刪除 ${runs.length} 個結果</button></div>`);
 $('#cancel-delete-runs').onclick=close;
 $('#confirm-delete-runs').onclick=()=>act(async()=>{const button=$('#confirm-delete-runs');button.disabled=true;button.textContent='正在刪除…';try{await api('/runs/archive',{study_id:studyId,run_ids:runs.map(r=>r.id)});close();await render();toast(`已刪除 ${runs.length} 個分析結果，歷史版本仍保留。`);}catch(e){button.disabled=false;button.textContent=`確認刪除 ${runs.length} 個結果`;throw e;}});
}
let renderVersion=0;
async function render(){const version=++renderVersion;$('#workspace').setAttribute('aria-busy','true');try{await refresh()}finally{if(version===renderVersion)$('#workspace').removeAttribute('aria-busy')}if(version!==renderVersion)return;$$('[data-system]').forEach(b=>b.classList.toggle('active',b.dataset.system===state.system));$('#system-name').textContent=state.system==='data'?'數據管理系統':'因子分析系統';if(state.tab==='builder')return builder();
 $('#workspace').innerHTML=`<div class="page compact-page"><div class="workspace-toolbar">${tabs()}<button class="primary" id="top-action">${({pools:'＋ 建立基礎股票池',datasets:'＋ 建立研究資料',studies:'＋ 建立因子研究',library:'＋ 建構新因子'})[state.tab]}</button></div><div id="content"></div></div>`;bindTabs();
 if(state.tab==='pools')await pools();else if(state.tab==='datasets')await datasets();else if(state.tab==='studies')await studies();else library();
}
async function pools(){state.pool=state.pools.some(p=>p.id===state.pool)?state.pool:state.pools.find(p=>p.kind==='filtered')?.id||state.pools[0]?.id;
 const selected=state.pools.find(p=>p.id===state.pool);
 $('#content').innerHTML=`<div class="metrics"><div class="metric"><div class="label">股票池版本</div><strong id="pool-count">${state.pools.length}</strong><small>基礎與篩選股票池</small></div><div class="metric"><div class="label">目前股票池證券</div><strong id="pool-securities">${num(selected?.securities)}</strong><small>期間內曾出現的證券</small></div><div class="metric"><div class="label">研究資料集</div><strong id="dataset-count">${state.datasets.length}</strong><small>獨立快照與規格</small></div><div class="metric"><div class="label">資料模式</div><strong style="font-size:21px">事後探索</strong><small>歷史完整性仍待補齊</small></div></div><div class="cols"><section class="panel"><div class="panel-head"><h2>股票池</h2><span class="badge">不可變版本</span></div><div class="cards" id="pools-cards">${poolsCards()}</div></section><section class="panel" id="pool-detail"></section></div>`;
 $('#top-action').onclick=baseForm;$$('[data-pool]').forEach(b=>b.onclick=()=>act(async()=>{state.pool=b.dataset.pool;await pools()}));if(selected)await poolDetail();else $('#pool-detail').innerHTML=empty('每日成分與證券標籤','股票池建立後會顯示每日觀測與標籤。');}
let poolDetailVersion=0;
async function poolDetail(day, status="included"){const version=++poolDetailVersion,id=state.pool;$('#pool-detail').innerHTML='<p class="loading-note" role="status">正在載入成分預覽…</p>';const [p,preview]=await Promise.all([api('/catalog/pools/'+id+'?view=ui'),api(`/pools/${id}/preview?status=${status}${day?'&day='+day:''}`)]);if(version!==poolDetailVersion||!$('#pool-detail')||state.pool!==p.id)return;state.poolObject=p;
 $('#pool-detail').innerHTML=`<div class="panel-head"><div><h2>${esc(p.name)}</h2><small>${short(p.id)} · ${p.start} — ${p.end}</small></div><button id="filter-pool">篩選並建立新版本</button></div><div class="inline"><label class="small" for="member-day">觀測日期</label><select id="member-day"><option value="">各證券最後符合觀測</option>${preview.dates.map(d=>`<option ${d===day?'selected':''}>${d}</option>`).join('')}</select><select id="member-status" aria-label="成分狀態">${[["included","納入成分"],["excluded","排除成分"],["unknown","未確認"],["all","全部觀測"]].map(([v,n])=>`<option value="${v}" ${status===v?"selected":""}>${n}</option>`).join("")}</select><span class="hint">${num(preview.total)} 筆 · 顯示前 200 筆</span></div><div class="scroll" style="max-height:420px;margin-top:18px"><table><thead><tr><th>代號／名稱</th><th>市場</th><th>產業</th><th>成分狀態</th><th>觀測日期</th></tr></thead><tbody>${preview.rows.map(r=>`<tr><td><b>${esc(r.symbol)}</b> ${esc(r.name)}</td><td>${esc(r.market)}</td><td>${esc(r.industry)||'未確認'}</td><td><span class="badge ${r.status==='included'?'':'warn'}">${({included:'納入',excluded:'排除',unknown:'未確認'})[r.status]||esc(r.status)}</span></td><td>${r.date}</td></tr>`).join('')}</tbody></table></div><details><summary>證券標籤結構樹與版本</summary><p class="hint">不同維度為 AND；同列多標籤為 OR。歷史分類來源可追溯，未證實當日可得。</p>${p.taxonomy.nodes.map(n=>`<span class="tag">${esc(n.label)}</span>`).join('')}<p class="hint">分類版本 ${short(p.taxonomy.version)}</p></details><div class="actions">${specLink('pools',p.id)}<button id="pool-data" class="primary">使用此股票池建立資料</button></div>`;
 const poolActions=document.createElement('div');poolActions.className='actions pool-actions';
 const filterButton=$('#filter-pool');filterButton.replaceWith(poolActions);poolActions.append(filterButton);
 const deleteButton=document.createElement('button');deleteButton.id='delete-pool';deleteButton.className='danger';deleteButton.textContent='刪除股票池';deleteButton.onclick=()=>deletePool(p);poolActions.append(deleteButton);
 $('#member-day').onchange=e=>act(()=>poolDetail(e.target.value,status));$('#member-status').onchange=e=>act(()=>poolDetail(day,e.target.value));$('#filter-pool').onclick=()=>filterForm(p);$('#pool-data').onclick=()=>act(()=>datasetForm(p.id));}
function deletePool(p){
 modal('刪除股票池',`<p>將「<strong>${esc(p.name)}</strong>」從股票池清單移除。</p><p class="hint">已建立的研究資料、衍生股票池與歷史版本引用仍會保留；不會連帶刪除其他資料。</p><div class="actions end"><button id="keep-pool">取消</button><button id="confirm-delete-pool" class="danger">確認刪除股票池</button></div>`);
 $('#keep-pool').onclick=close;
 $('#confirm-delete-pool').onclick=()=>act(async()=>{const button=$('#confirm-delete-pool');button.disabled=true;try{await api('/catalog/pools/'+p.id+'/archive',{});close();if(state.pool===p.id)state.pool=null;await render();toast('已刪除股票池，既有研究資料與版本引用仍保留。');}catch(error){button.disabled=false;throw error;}});
}
function baseForm(){modal('建立基礎股票池',`<p class="muted">從官方歷史行情與證券分類重建每日成分，保留來源版本。</p><label class="field">名稱<input id="base-name" value="基礎股票池 · 官方觀測"></label><div class="form-grid"><label class="field">開始日期<input type="date" id="base-start" value="2025-01-01" min="1998-01-01" max="2026-12-03"></label><label class="field">結束日期<input type="date" id="base-end" value="2025-12-31" min="1998-01-01" max="2026-12-03"></label></div><label class="check"><input type="checkbox" id="base-fetch">下載尚未取得的官方來源</label><p class="hint">未勾選時使用本機已有的真實官方快取。較長區間可能需要大量時間；首版建議先使用 2025 年。</p><div class="actions end"><button class="primary" id="base-submit">開始建立</button></div>`);$('#base-submit').onclick=()=>act(async()=>{const j=await api('/pools/base',{name:$('#base-name').value,start:$('#base-start').value,end:$('#base-end').value,fetch:$('#base-fetch').checked});close();await showJob(j.id)});}
function filterForm(p){openPoolFilter(p,{api,modal,close,esc,onJob:showJob,toast});dialogResource={kind:'pools',id:p.id};syncDialog();}
function splitView(parts){const ordered=['train','validation','test'].filter(k=>parts[k]).map(k=>[k,parts[k]]);const total=ordered.map(([,p])=>p).reduce((a,p)=>a+p.days,0);return `<div class="split-bar">${ordered.map(([,p])=>`<span style="width:${p.days/total*100}%"></span>`).join('')}</div><div class="split-details">${ordered.map(([k,p])=>`<div><b>${({train:'訓練',validation:'驗證',test:'測試'})[k]} · ${p.days} 日</b><span>${p.start}</span><span>${p.end}</span><span>${k==='train'?'用於因子分析':'封存，不進行因子分析'}</span></div>`).join('')}</div>`}
async function datasets(){ $('#top-action').onclick=()=>act(()=>datasetForm());$('#content').innerHTML=`<div class="cols"><section class="panel"><h2>資料取得流程</h2><p class="hint">選擇股票池 → 設定欄位與期間 → 規劃切分與預熱 → 品質檢查 → 建立快照。</p><div class="divider"></div><h3>規格與快照各司其職</h3><p class="hint">規格用於相容性比較；快照保存實際數值與成分，可驗證雜湊並還原工作資料。</p><button class="primary" id="new-dataset">建立研究資料</button></section><section class="panel"><div class="panel-head"><h2>研究資料集</h2><span class="badge" id="dataset-list-count">${state.datasets.length} 個快照</span></div><div class="cards" id="datasets-cards">${datasetsCards()}</div></section></div>`;$('#new-dataset').onclick=()=>act(()=>datasetForm());$$('[data-dataset]').forEach(b=>b.onclick=()=>act(()=>datasetDetail(b.dataset.dataset)));}
function datasetForm(poolId){datasetFormController=openDatasetForm(state.pools,poolId,{api,modal,close,esc,options,splitView,onJob:showJob,toast});}
async function datasetDetail(id){const d=await api('/catalog/datasets/'+id), splits=state.splits.filter(s=>s.dataset_id===id);modal(d.name,`<span class="badge warn">事後探索 · 品質含缺口</span><p class="hint">快照 ${short(id)} · ${num(d.rows)} 股日 · ${Object.keys(d.fields).length} 個快照欄位 · ${d.start} — ${d.end}</p><div class="scroll"><table><thead><tr><th>欄位</th><th>有效筆數／合格成分</th><th>單位／原生頻率</th><th>調整方式</th></tr></thead><tbody>${Object.entries(d.fields).map(([f,v])=>`<tr><td>${esc(f)}</td><td>${num(d.valid_counts[f])} / ${num(d.eligible_rows)}</td><td>${esc(v.unit)} · ${esc(v.native_frequency||v.frequency)}</td><td>${esc(v.adjustment)}</td></tr>`).join('')}</tbody></table></div><div id="dataset-splits" data-dataset-id="${id}">${splits.map(s=>`<div class="divider"></div><h3>${esc(s.name)}</h3>${splitView(s.parts)}`).join('')}</div>${d.field_quality&&Object.keys(d.field_quality).length?`<details><summary>補充欄位來源與可用性</summary><p class="hint">月營收與財報保留原生觀測，依版本可得時間對齊；未知時點不回填歷史。原生觀測數與有效日資料筆數不同。</p><pre>${esc(JSON.stringify({fields:d.field_quality,gaps:d.field_gaps},null,2))}</pre></details>`:''}<div class="divider"></div><p class="hint">期間與分割固定；欄位修改完成後取代列表中的原資料集。</p><button id="edit-dataset-fields">編輯欄位</button><div class="actions">${specLink('datasets',id)}<a href="/api/export/datasets/${id}/snapshot.zip" download>下載資料快照</a>${d.files?.['field-observations.parquet']?`<a href="/api/export/datasets/${id}/field-observations.parquet" download>下載原生欄位觀測</a>`:''}<button id="restore-dataset">從快照還原工作資料</button><button class="danger" id="archive-dataset">移出資料列表</button></div><p class="hint">移出列表保留快照及已被研究引用的版本。</p>`);$('#restore-dataset').onclick=()=>act(async()=>{await api('/datasets/'+id+'/restore',{});toast('快照雜湊驗證通過，工作資料已還原');});$('#edit-dataset-fields').onclick=()=>act(()=>editDatasetFields(d,{api,modal,close,esc,onJob:showJob}));$('#archive-dataset').onclick=()=>archive('datasets',id);}
async function archive(kind,id){await act(async()=>{await api(`/catalog/${kind}/${id}/archive`,{});close();await render();toast('已移出列表，既有研究引用仍保留');});}
async function studies(){state.study=state.studies.some(s=>s.id===state.study)?state.study:state.studies[0]?.id;$('#top-action').onclick=studyForm;$('#content').innerHTML=`<div class="study-layout"><section class="panel"><div class="panel-head"><h2>研究管理</h2><span class="badge" id="study-count">${state.studies.length}</span></div><div class="cards" id="studies-cards">${studiesCards()}</div></section><section id="study-detail"></section></div>`;$$('[data-study]').forEach(b=>b.onclick=()=>act(async()=>{state.study=b.dataset.study;await studies()}));if(state.study)await studyDetail();else $('#study-detail').innerHTML=`<div class="panel">${empty('尚未選擇研究','建立研究後即可檢查相容性、執行因子及查看報告。')}</div>`;}
function studyForm(){const available=availableStudySplits(state.splits,state.datasets);if(!available.length)return toast('請先建立研究資料與時間切分。');modal('建立因子研究',`<p class="hint">研究期間、切分與評估規則固定；編輯研究資料欄位後會自動同步。</p><label class="field">研究名稱<input id="study-name" value="上市科技 · 單因子探索"></label><label class="field">研究資料切分<select id="study-split">${options(available)}</select></label><div id="study-split-info"></div><div class="notice">未來報酬 5／10／20／40 個交易日，以次日開盤進場，訊號日 + h 收盤出場。只用訓練資料，至少 20 檔有效配對才計算當日 IC。</div><div class="actions end"><button class="primary" id="study-submit">固定設定並建立</button></div>`);const update=()=>{const split=availableStudySplits(state.splits,state.datasets).find(s=>s.id===$('#study-split').value);$('#study-split-info').innerHTML=split?splitView(split.parts):'<p class="notice">此切分已移出清單，請重新選擇。</p>';$('#study-submit').disabled=!split;};update();$('#study-split').onchange=update;$('#study-submit').onclick=()=>act(async()=>{const s=await api('/studies',{name:$('#study-name').value,split_id:$('#study-split').value});close();state.study=s.id;await render()});}
async function studyDetail(){const s=state.studies.find(s=>s.id===state.study), d=state.datasets.find(d=>d.id===s.dataset_id)||await api('/catalog/datasets/'+s.dataset_id),sp=state.splits.find(p=>p.id===s.split_id)||await api('/catalog/splits/'+s.split_id);
 if(!$('#study-detail')||state.study!==s.id)return;
 $('#study-detail').dataset.splitId=s.split_id;

 $('#study-detail').innerHTML=`<div class="panel"><div class="panel-head"><h2>${esc(s.name)}</h2><div class="inline"><span class="badge">設定已固定</span><button id="delete-study" class="danger">刪除研究</button></div></div><p class="hint">${esc(d.name)} · 快照 ${short(d.id)} · 訓練 ${sp.parts.train.start} — ${sp.parts.train.end}（${sp.parts.train.days} 日）</p><div class="inline"><span class="tag">次日開盤價起算</span><span class="tag">5 / 10 / 20 / 40 日</span><span class="tag">HAC t-stat</span></div><div class="form-grid"><label class="field">選擇因子版本<select id="run-factor"><option value="">請選擇已建構因子</option>${options(state.factors)}</select></label><div class="actions"><button id="check-factor">相容性比較</button><button id="run-factor-button" class="primary" disabled>執行因子分析</button></div></div><div id="compatibility"></div></div><div class="panel" id="study-results" data-study-id="${s.id}"></div>`;
 drawStudyResults();
 $('#delete-study').onclick=()=>{modal('刪除研究',`<p>確定將「${esc(s.name)}」移出研究列表？</p><p class="hint">保留研究紀錄及分析結果，不會刪除資料集或因子；已執行的背景任務不會停止。</p><div class="actions end"><button id="cancel-delete-study">取消</button><button id="confirm-delete-study" class="danger">確認刪除</button></div>`);$('#cancel-delete-study').onclick=close;$('#confirm-delete-study').onclick=()=>archive('studies',s.id);};
 $('#run-factor').onchange=()=>{$('#run-factor-button').disabled=true;$('#compatibility').innerHTML=''};$('#check-factor').onclick=()=>act(async()=>{if(!$('#run-factor').value)throw Error('請先選擇因子。');const factorId=$('#run-factor').value,c=await api('/compatibility',{study_id:s.id,factor_id:factorId});if(state.study!==s.id||state.studies.find(x=>x.id===s.id)?.split_id!==s.split_id||$('#run-factor')?.value!==factorId||!state.factors.some(f=>f.id===factorId))return;$('#compatibility').innerHTML=`<div class="notice"><b>${c.compatible?'規格相容，可執行':'規格不相容'}</b><br>${c.compatible?`需 ${c.history_bars} 筆歷史；訓練 ${c.training_days} 日。仍須依各股實際缺值判斷。`:c.issues.map(esc).join('<br>')}</div>`;$('#run-factor-button').disabled=!c.compatible;});$('#run-factor-button').onclick=()=>act(async()=>{const j=await api('/runs',{study_id:s.id,factor_id:$('#run-factor').value});await showJob(j.id)});}
function drawRunUpdateStatus(){
 const status=$('#run-update-status');if(status){status.textContent=runUpdateError;status.hidden=!runUpdateError;}
}
let researchResults=null;
function drawStudyResults(){
 if(state.tab!=='studies')return;
 $$('[data-study-run-count]').forEach(el=>{el.textContent=state.runs.filter(r=>r.study_id===el.dataset.studyRunCount).length+' 個分析結果';});
 const root=$('#study-results');if(!root||root.dataset.studyId!==state.study)return;
 if(researchResults?.root!==root){researchResults?.dispose();researchResults=createResearchResults(root,{api,esc,fmt,pct,num,metricHeaders,metricRow,report,deleteRuns,showJob,onError:e=>toast(e.message,true)});}
 researchResults.update(state.runs.filter(r=>r.study_id===state.study),state.studies.find(s=>s.id===state.study));
 drawRunUpdateStatus();
}

const metricHeaders='<th>報酬期間</th><th>Coverage</th><th>配對覆蓋</th><th>RankIC Mean</th><th>Std</th><th>IR</th><th>HAC t-stat</th><th>Pearson IC</th><th>有效日</th>';
const metricRow=m=>`<td>${m.horizon} 日</td><td>${pct(m.coverage)}</td><td>${pct(m.pair_coverage)}</td><td>${fmt(m.rank_ic_mean)}</td><td>${fmt(m.rank_ic_std)}</td><td>${fmt(m.rank_ic_ir)}</td><td>${fmt(m.rank_ic_t_stat,2)}</td><td>${fmt(m.pearson_ic)}</td><td>${m.ic_days}</td>`;
function chart(rows,key='rank_ic'){const valid=rows.filter(r=>r[key]!=null);if(!valid.length)return empty('沒有可繪製的 IC','有效橫截面不足或因子／報酬為常數。');const width=850,height=220,pad=38,max=Math.max(.1,...valid.map(r=>Math.abs(r[key]))),x=i=>pad+i/Math.max(1,rows.length-1)*(width-2*pad),y=v=>height/2-v/max*(height/2-30);let path='',last=false;rows.forEach((r,i)=>{if(r[key]==null){last=false;return}path+=(last?'L':'M')+x(i).toFixed(2)+','+y(r[key]).toFixed(2)+' ';last=true});return `<svg class="report-chart" viewBox="0 0 ${width} ${height}" role="img" aria-label="每日 RankIC 時序圖">${[-max,0,max].map(v=>`<line x1="${pad}" x2="${width-pad}" y1="${y(v)}" y2="${y(v)}" stroke="#dfe8df" ${v===0?'stroke-dasharray="3 3"':''}/><text x="0" y="${y(v)+4}">${fmt(v,2)}</text>`).join('')}<path d="${path}" fill="none" stroke="#268768" stroke-width="1.8"/><text x="${pad}" y="215">${rows[0].date}</text><text x="${width-pad}" text-anchor="end" y="215">${rows.at(-1).date}</text></svg>`}
async function report(id,target=null){if(target){target.dataset.runId=id;target.innerHTML='<p class="hint">正在讀取單因子報告…</p>';}const r=await api('/catalog/runs/'+id);if(target&&(!target.isConnected||target.dataset.runId!==id))return;const $=selector=>(target||document).querySelector(selector);const present=(title,html)=>{if(target)target.innerHTML=html;else modal(title,html);};present('因子分析報告 · '+r.name,`<div class="inline"><span class="badge">訓練資料</span><span class="hint">結果 ${short(id)} · 因子 ${short(r.factor_id)}</span></div><div class="scroll" style="margin-top:20px"><table><thead><tr>${metricHeaders}</tr></thead><tbody>${r.metrics.map(m=>`<tr>${metricRow(m)}</tr>`).join('')}</tbody></table></div><p class="hint">Coverage＝有效因子／合格股日；配對覆蓋另要求有效未來報酬。IR 未年化；t-stat 使用 h−1 交易日落後項的 HAC。常數、樣本不足以 — 呈現。</p><div class="divider"></div><div class="panel-head"><h3>每日 RankIC</h3><select id="report-horizon" aria-label="報酬期間">${r.metrics.map(m=>`<option value="${m.horizon}">${m.horizon} 個交易日</option>`).join('')}</select></div><div id="report-chart"></div><div id="report-detail"></div><div class="actions"><a href="/api/reports/runs/${id}.pdf" download>匯出單因子 PDF</a>${specLink('runs',id,'下載完整結果 JSON')}<a href="/api/export/runs/${id}/observations.parquet" download>下載因子／報酬明細</a></div>`);const update=()=>{const h=Number($('#report-horizon').value),m=r.metrics.find(m=>m.horizon===h),daily=r.daily.filter(d=>d.horizon===h);$('#report-chart').innerHTML=chart(daily);$('#report-detail').innerHTML=`<details><summary>報酬排除原因與每日評估明細</summary><pre>${esc(JSON.stringify(m.label_exclusions,null,2))}</pre><div class="scroll" style="max-height:280px"><table><thead><tr><th>日期</th><th>合格</th><th>因子有效</th><th>配對</th><th>RankIC</th><th>狀態</th></tr></thead><tbody>${daily.map(d=>`<tr><td>${d.date}</td><td>${d.eligible}</td><td>${d.factor_valid}</td><td>${d.paired}</td><td>${fmt(d.rank_ic)}</td><td>${esc(d.reason)}</td></tr>`).join('')}</tbody></table></div></details>`};update();$('#report-horizon').onchange=update;}
function comparison(c){modal('因子分析比較',`<p class="hint">同一研究、同一資料與評估版本。指標依帶正負號的 RankIC Mean 由高到低排序。</p><div class="inline"><label for="compare-horizon">報酬期間</label><select id="compare-horizon">${c.correlations.map(m=>`<option value="${m.horizon}">${m.horizon} 個交易日</option>`).join('')}</select></div><div id="comparison-content"></div>`);function draw(){const h=Number($('#compare-horizon').value), matrix=c.correlations.find(m=>m.horizon===h), rank=[...c.common].sort((a,b)=>(b.metrics.find(m=>m.horizon===h).rank_ic_mean??-Infinity)-(a.metrics.find(m=>m.horizon===h).rank_ic_mean??-Infinity));$('#comparison-content').innerHTML=`<h3 style="margin-top:24px">共同樣本指標排名</h3><p class="hint">${num(matrix.pairs)} 個共同有效股日；共同樣本的 Coverage 為條件覆蓋率。</p><div class="scroll"><table><thead><tr><th>排名／因子</th>${metricHeaders}</tr></thead><tbody>${rank.map((r,i)=>`<tr><td>${i+1}. ${esc(r.name)}</td>${metricRow(r.metrics.find(m=>m.horizon===h))}</tr>`).join('')}</tbody></table></div><h3 style="margin-top:28px">原始樣本評估</h3><div class="scroll"><table><thead><tr><th>因子</th>${metricHeaders}</tr></thead><tbody>${c.runs.map(r=>`<tr><td>${esc(r.name)}</td>${metricRow(r.metrics.find(m=>m.horizon===h))}</tr>`).join('')}</tbody></table></div><h3 style="margin-top:28px">因子間相關矩陣</h3><p class="hint">${esc(c.correlation_method)}</p><div class="scroll"><table class="matrix"><thead><tr><th></th>${c.runs.map(r=>`<th>${esc(r.name)}</th>`).join('')}</tr></thead><tbody>${matrix.matrix.map((row,i)=>`<tr><th>${esc(c.runs[i].name)}</th>${row.map(v=>`<td style="background:${v==null?'#f8faf6':v>=0?`rgba(60,139,101,${Math.abs(v)*.3})`:`rgba(183,105,80,${Math.abs(v)*.3})`}">${fmt(v,3)}</td>`).join('')}</tr>`).join('')}</tbody></table></div><details><summary>共同樣本每日評估明細</summary><div class="scroll" style="max-height:280px"><table><thead><tr><th>因子</th><th>日期</th><th>配對股數</th><th>RankIC</th><th>原因</th></tr></thead><tbody>${c.common.flatMap(r=>r.daily.filter(d=>d.horizon===h).map(d=>`<tr><td>${esc(r.name)}</td><td>${d.date}</td><td>${d.paired}</td><td>${fmt(d.rank_ic)}</td><td>${esc(d.reason)}</td></tr>`)).join('')}</tbody></table></div></details>`;}draw();$('#compare-horizon').onchange=draw;}
function library(){ $('#top-action').onclick=()=>act(()=>newConversation());$('#content').innerHTML=`<div class="panel"><div class="panel-head"><h2>已建構因子</h2><span class="badge">${state.factors.length} 個版本</span></div><p class="hint">修改會開啟因子建構對話，基於原規格建立新版本；既有研究仍引用原版。</p><div class="scroll"><table><thead><tr><th>因子</th><th>歷史需求</th><th>版本</th><th>建立日期</th><th>操作</th></tr></thead><tbody>${state.factors.map(f=>`<tr><td><strong>${esc(f.name)}</strong></td><td data-factor-history="${f.id}">載入中</td><td>${short(f.id)}</td><td>${new Date(f.created_at).toLocaleDateString('zh-TW')}</td><td><button data-factor-view="${f.id}">查看</button> <button data-factor-edit="${f.id}">修改</button> <button data-factor-delete="${f.id}" class="danger">刪除</button></td></tr>`).join('')}</tbody></table></div>${!state.factors.length?empty('還沒有已儲存因子','與 Agent 討論想法、確認規格，再產生 Python 函數。'):''}</div>`;state.factors.forEach(f=>act(async()=>{const o=await api('/catalog/factors/'+f.id),el=$(`[data-factor-history="${f.id}"]`);if(el)el.textContent=o.spec.history_bars+' 筆日資料';}));$$('[data-factor-view]').forEach(b=>b.onclick=()=>act(async()=>{const f=await api('/catalog/factors/'+b.dataset.factorView);modal(f.name,specHtml(f.spec)+`<h3 style="margin-top:22px">因子函數</h3><pre>${esc(f.code)}</pre><div class="actions">${specLink('factors',f.id)}</div>`);}));$$('[data-factor-edit]').forEach(b=>b.onclick=()=>act(()=>newConversation(b.dataset.factorEdit)));$$('[data-factor-delete]').forEach(b=>b.onclick=()=>archive('factors',b.dataset.factorDelete));}
function specHtml(s){if(!s)return empty('等待形成因子規格','先在對話中描述你的想法。');return `<div class="spec-block"><h3>因子說明</h3><p><b>${esc(s.name)}</b><br>${esc(s.description)}</p></div><div class="spec-block"><h3>拿什麼資料</h3>${s.requirements.map(r=>`<p><code>${esc(r.field)}</code><br><span class="hint">${esc(r.dtype)} · ${esc(r.unit)} · ${esc(r.adjustment)}</span></p>`).join('')}<p style="margin-top:9px">至少 ${s.history_bars} 筆日資料</p></div><div class="spec-block"><h3>怎麼計算</h3><p>${esc(s.formula)}</p>${s.parameters.map(p=>`<span class="tag">${esc(p.name)} = ${p.value}</span>`).join('')}</div><div class="spec-block"><h3>回傳什麼</h3><p>${esc(s.output)}</p><p class="hint" style="margin-top:10px">缺值：${esc(s.missing_policy)}<br>異常值：${esc(s.outlier_policy)}</p></div>`}
async function newConversation(parent){if($('#chat-input'))$('#chat-input').disabled=true;if($('#send-chat'))$('#send-chat').disabled=true;const c=await api('/conversations',parent?{parent_id:parent}:{});state.conversation=c.id;state.system='factor';state.tab='builder';state.jobCursor=0;state.stream='';await render();}
async function builder(){const id=state.conversation;const c=id?await api('/catalog/conversations/'+id):null;if(state.tab!=='builder'||id!==state.conversation)return;state.chat=c;state.lastCompletedJob=null;
 $('#workspace').innerHTML=`<div class="chat-page"><div class="chat-top">${tabs()}</div><div class="chat-layout ${window.innerWidth<950?'hide-spec':''}" id="chat-layout"><aside class="chat-history"><button class="primary" id="new-chat">＋ 新的因子想法</button><p class="hint" style="padding:0 10px">最近的對話</p><div id="conversation-list">${conversationCards()}</div></aside><section class="chat-center"><div class="chat-toolbar"><span>Agno · EasyCLI <span class="muted">／ 因子研究助手</span></span><button id="mobile-history" class="mobile-history" style="display:none">對話</button><button id="toggle-spec">因子規格</button></div><div class="messages" id="messages"></div><div class="composer-wrap"><div class="agent-status" id="agent-status"></div><form class="composer" id="chat-form"><textarea id="chat-input" aria-label="與 Agent 討論因子" placeholder="描述你的因子想法，或提出想修改的地方…" rows="2"></textarea><div class="composer-footer"><span>Enter 送出 · Shift + Enter 換行</span><div><button type="button" id="cancel-chat" class="quiet" hidden>停止生成</button><button type="submit" id="send-chat" class="primary">送出</button></div></div></form><p class="composer-note">討論規格 → 確認內容 → 生成程式 → 儲存因子</p></div></section><aside class="spec-panel" id="spec-panel"></aside></div></div>`;bindTabs();$('#new-chat').onclick=()=>act(()=>newConversation());$$('[data-conversation]').forEach(b=>b.onclick=()=>act(async()=>{state.conversation=b.dataset.conversation;state.jobCursor=0;state.stream='';await builder()}));$('#toggle-spec').onclick=()=>$('#chat-layout').classList.toggle('hide-spec');$('#mobile-history').onclick=()=>{modal('因子對話',`<button id="modal-new-chat" class="primary">新的因子想法</button><div id="mobile-conversation-list">${conversationCards(true)}</div>`);$('#modal-new-chat').onclick=()=>act(async()=>{close();await newConversation()});$$('[data-mobile-chat]').forEach(b=>b.onclick=()=>act(async()=>{close();state.conversation=b.dataset.mobileChat;await builder()}))};
 $('#chat-form').onsubmit=e=>{e.preventDefault();act(sendChat)};$('#chat-input').onkeydown=e=>{if(e.key==='Enter'&&!e.shiftKey&&!e.isComposing){e.preventDefault();act(sendChat)}};$('#cancel-chat').onclick=()=>act(async()=>{if(state.chat?.active_job){await api('/jobs/'+state.chat.active_job+'/cancel',{});toast('正在停止模型或隔離計算');}});drawChat();await pollChat();}
function drawChat(){const c=state.chat;$('#messages').innerHTML=c?.messages.length?c.messages.map(m=>`<div class="message ${m.role}">${m.role==='assistant'?'<span class="role">因子研究助手</span>':''}${esc(m.text)}</div>`).join(''):`<div class="chat-empty"><div class="spark">✳</div><h2>從一個想法開始。</h2><p>一起釐清需要的資料、計算方式與輸出。<br>規格確認後，再把想法寫成可執行的因子。</p><div class="suggestions"><button data-suggestion="建立 20 日含息動能因子，將最近 20 筆 adjusted.total_return 連乘，缺值回傳 None。">探索 20 日含息動能</button><button data-suggestion="我想研究成交量放大與未來報酬的關係，請先與我討論因子規格。">研究成交量放大的訊號</button></div></div>`;$$('[data-suggestion]').forEach(b=>b.onclick=()=>{$('#chat-input').value=b.dataset.suggestion;$('#chat-input').focus()});const panel=$('#spec-panel');panel.innerHTML=`<div class="panel-head"><h2>因子規格</h2><span class="badge ${c?.confirmed_revision?'':'warn'}">${c?.confirmed_revision?'已確認':'待確認'}</span></div><p class="hint">抽象結構與實例化結果<br>${c?.revision?'版本 '+short(c.revision):'尚未形成規格'}</p>${specHtml(c?.spec)}${c?.spec?`<div class="actions"><button id="confirm-spec" ${c.confirmed_revision===c.revision?'disabled':''}>${c.confirmed_revision===c.revision?'此版規格已確認':'確認此版規格'}</button><button class="primary" id="instantiate" ${c.confirmed_revision===c.revision?'':'disabled'}>生成 Python 因子</button>${c.code?`<button class="primary" id="save-factor">${savedFactorLabel(c)}</button><details><summary>查看 Python 函數</summary><pre>${esc(c.code)}</pre></details><p class="hint">隔離輸出契約檢查：${c.trial?.passed?'通過':'尚未通過'}。此檢查不等於金融公式已驗證。</p>`:''}</div>`:''}`;if($('#confirm-spec'))$('#confirm-spec').onclick=()=>act(async()=>{await api('/conversations/'+c.id+'/confirm',{revision:c.revision});state.chat=await api('/catalog/conversations/'+c.id);drawChat();toast('已確認目前規格版本');});if($('#instantiate'))$('#instantiate').onclick=()=>act(()=>chatRun({action:'instantiate',revision:c.revision}));if($('#save-factor'))$('#save-factor').onclick=()=>act(async()=>{const f=await api('/conversations/'+c.id+'/save',{});await refresh();state.chat=await api('/catalog/conversations/'+c.id);drawChat();toast('已儲存因子：'+f.name);});$('#messages').scrollTop=$('#messages').scrollHeight;}
async function sendChat(){if($('#send-chat').disabled)return;const text=$('#chat-input').value.trim();if(!text)return;$('#send-chat').disabled=true;try{if(!state.chat){const c=await api('/conversations',{});state.conversation=c.id;state.chat=c;}$('#chat-input').value='';await chatRun({message:text})}catch(e){if($('#chat-input'))$('#chat-input').value=text;if($('#send-chat'))$('#send-chat').disabled=false;throw e}}
async function chatRun(body){const cid=state.chat.id;$('#send-chat').disabled=true;try{const j=await api('/conversations/'+cid+'/run',body);const c=await api('/catalog/conversations/'+cid);if(state.tab!=='builder'||state.conversation!==cid)return;state.lastJob=j.id;state.lastCompletedJob=null;state.jobCursor=0;state.stream='';state.chat=c;drawChat();await pollChat();}catch(e){if($('#send-chat'))$('#send-chat').disabled=false;throw e}}
let chatPolling=null;
function pollChat(){if(chatPolling)return chatPolling;chatPolling=pollChatOnce().finally(()=>{chatPolling=null;});return chatPolling;}
async function pollChatOnce(){
 if(state.tab!=='builder'||state.chat?.archived||!state.chat?.active_job||!$('#agent-status'))return;
 const cid=state.chat.id,id=state.chat.active_job,j=await api('/catalog/jobs/'+id),running=active(j);
 const current=()=>state.tab==='builder'&&state.chat?.id===cid&&state.chat?.active_job===id&&!!$('#agent-status');
 if(!current())return;
 if(!running&&state.lastCompletedJob===id)return;
 $('#send-chat').disabled=running;$('#cancel-chat').hidden=!running;$('#chat-input').disabled=false;
 ['#confirm-spec','#instantiate','#save-factor'].forEach(s=>{if($(s)&&running)$(s).disabled=true});
 const el=$('#agent-status');el.className='agent-status'+(running?' working':'');
 const message=running?(j.progress.stage||statusText[j.status]):j.status==='failed'?j.error:j.status==='cancelled'?'已停止，可修改訊息後再送出。':j.status==='interrupted'?'服務已重啟，可重新送出訊息。':'';
 el.textContent=message;
 if(state.lastJob!==id){state.lastJob=id;state.jobCursor=0;state.stream=''}
 const events=await api('/jobs/'+id+'/events?after='+state.jobCursor);if(!current())return;
 for(const e of events){state.jobCursor=e.seq;if(e.type==='delta')state.stream+=e.text}
 if(running&&state.stream){let content=state.stream;const start=content.indexOf('"message"');if(start>=0){const fragment=content.slice(start).replace(/^"message"\s*:\s*"/,'');content=fragment.split(/(?<!\\)"/)[0].replace(/\\n/g,'\n').replace(/\\"/g,'"').replace(/\\\\/g,'\\')}else if(content.trim().startsWith('{'))content='';if(content){let p=$('#stream-message');if(!p){p=document.createElement('div');p.id='stream-message';p.className='message assistant';$('#messages').append(p)}p.textContent=content;$('#messages').scrollTop=$('#messages').scrollHeight;}}
 if(!running){const version=++conversationVersion,c=await api('/catalog/conversations/'+cid);await refresh();if(!current()||version!==conversationVersion)return;state.lastCompletedJob=id;state.chat=c;drawChat();el.textContent=message;if(['failed','cancelled','interrupted'].includes(j.status)){const retry=document.createElement('button');retry.textContent='重試';retry.className='quiet small';retry.onclick=()=>act(()=>chatRun(j.name==='建構因子'?{action:'instantiate',revision:state.chat.revision}:{message:state.chat.messages.filter(m=>m.role==='user').at(-1)?.text||'請繼續討論因子規格。'}));el.append(retry);}}
}
// Keep job status outside modals. On analysis completion only refresh result
// rows and counts; forms, selected factors, open reports and drafts stay intact.
const knownJobs=new Map();
let taskNotice=null,taskPanelOpen=false,taskConnectionError=false,taskListSignature='';
async function showJob(id){
 const j=await api('/catalog/jobs/'+id);
 taskNotice=id;
 updateJobs([j,...state.jobs.filter(x=>x.id!==id)]);
 await refresh();
 toast(active(j)?`${j.name}已在背景執行，可繼續操作。`:`${j.name}：${statusText[j.status]}`);
}
function resultLabel(j){
 if(j.scope?.startsWith('conversation:'))return '返回對話';
 return ['建立基礎股票池','建立篩選股票池'].includes(j.name)?'查看股票池':j.name==='下載與建立研究資料'?'查看資料':j.name==='因子分析'?'查看報告':'查看結果';
}
function jobHtml(j){return `<article class="job" data-job-id="${j.id}"><div class="inline"><strong>${esc(j.name)}</strong><span class="badge ${['failed','interrupted'].includes(j.status)?'warn':''}">${statusText[j.status]||esc(j.status)}</span></div><p>${esc(j.status==='completed'?'結果已保存':j.progress?.stage||'')}</p>${j.progress?.total&&j.status!=='completed'?`<progress aria-label="${esc(j.name)}進度" value="${j.progress.done}" max="${j.progress.total}"></progress><p class="hint">${num(j.progress.done)} / ${num(j.progress.total)} ${esc(j.progress.unit)}</p>`:''}${j.error?`<div class="notice">${esc(j.error)}</div>`:''}<small>${short(j.id)} · ${new Date(j.created_at).toLocaleString('zh-TW')}</small><div class="actions">${active(j)?`<button data-cancel-job="${j.id}" ${j.status==='cancelling'?'disabled':''}>${j.status==='cancelling'?'正在取消…':'取消執行'}</button>`:''}${j.status==='completed'||j.scope?.startsWith('conversation:')?`<button data-open-job="${j.id}">${resultLabel(j)}</button>`:''}</div></article>`}
function updateJobs(jobs){
 researchResults?.poll(jobs);
 jobs=jobs.map(j=>{const old=knownJobs.get(j.id);return old&&!active(old)&&active(j)?old:j;});
 state.jobs=jobs;
 for(const j of jobs){
  const old=knownJobs.get(j.id);
  if(old&&active(old)&&!active(j)){
   taskNotice=j.id;
   const message=`${j.name}：${statusText[j.status]||j.status}`;
   $('#task-announcement').textContent=message;
   toast(message,['failed','interrupted'].includes(j.status));
  }
  knownJobs.set(j.id,j);
 }
 taskConnectionError=false;
 drawTasks();
}
function drawTasks(){
 const running=state.jobs.filter(active),notice=state.jobs.find(j=>j.id===taskNotice),j=running[0]||notice;
 $('#job-count').textContent=running.length;
 $('#jobs-button').setAttribute('aria-expanded',String(taskPanelOpen));
 $('#task-details').setAttribute('aria-expanded',String(taskPanelOpen));
 $('#task-center').hidden=!j&&!taskPanelOpen;
 $('#task-summary').hidden=!j;
 $('#task-panel').hidden=!taskPanelOpen;
 $('#task-connection').hidden=!taskConnectionError;
 $('#task-connection').textContent='暫時無法更新任務狀態，正在重新連線；顯示的是最後一次取得的進度。';
 if(j){
  $('#task-title').textContent=active(j)?`執行中 ${running.filter(x=>x.status!=='queued').length} / 5 · 排隊 ${running.filter(x=>x.status==='queued').length}`:`${j.name} · ${statusText[j.status]}`;
  const progress=j.progress||{},count=progress.total&&active(j)?`${num(progress.done)} / ${num(progress.total)} ${progress.unit||''}`:'';
  $('#task-stage').textContent=taskConnectionError?'連線中斷，保留最後進度，正在重試…':`${active(j)?j.name+' · ':''}${active(j)?progress.stage||statusText[j.status]:j.error||'可展開任務查看結果'}${count?' · '+count:''}`;
  $('#task-indicator').className='task-indicator'+(active(j)?' working':'')+(['failed','interrupted'].includes(j.status)?' failed':'');
  $('#task-progress').hidden=!active(j)||!progress.total;
  if(progress.total){$('#task-progress').max=progress.total;$('#task-progress').value=progress.done||0;}
  $('#task-dismiss').hidden=active(j);
  const cancel=$('#task-cancel');
  cancel.hidden=!active(j);
  cancel.dataset.cancelJob=j.id;
  cancel.disabled=j.status==='cancelling'||pendingCancellations.has(j.id);
  cancel.textContent=cancel.disabled?'正在取消…':'取消任務';
  cancel.setAttribute('aria-label','取消任務：'+j.name);
 }
 if(taskPanelOpen){
  const visible=[...running,...state.jobs.filter(j=>!active(j)).slice(0,35)];
  const signature=JSON.stringify(visible);
  if(signature!==taskListSignature){
   const focused=document.activeElement,focusId=focused?.dataset?.cancelJob||focused?.dataset?.openJob,focusAction=focused?.dataset?.cancelJob?'cancel':'open';
   const scroll=$('#task-list').scrollTop;
   $('#task-list').innerHTML=visible.map(jobHtml).join('')||empty('尚無執行紀錄','資料與 Agent 任務會顯示於此。');
   $('#task-list').scrollTop=scroll;
   if(focusId)$(`#task-list [data-${focusAction}-job="${focusId}"]`)?.focus({preventScroll:true});
   taskListSignature=signature;
  }
 }
 resizeTaskRegion();
}
function resizeTaskRegion(){document.documentElement.style.setProperty('--task-height','0px');}
const pendingCancellations=new Set();
async function cancelJob(id){
 if(!id||pendingCancellations.has(id))return;
 pendingCancellations.add(id);drawTasks();
 try{
  const j=await api('/jobs/'+id+'/cancel',{});
  updateJobs(state.jobs.map(x=>x.id===j.id?j:x));
  toast(active(j)?'已要求取消，正在停止任務':`${j.name}：${statusText[j.status]||j.status}`);
 }finally{pendingCancellations.delete(id);drawTasks();}
}
function toggleTasks(open){taskPanelOpen=open;drawTasks();}
$('#jobs-button').onclick=()=>{toggleTasks(!taskPanelOpen);pollJobs();};
$('#task-details').onclick=()=>toggleTasks(!taskPanelOpen);
$('#task-collapse').onclick=()=>{toggleTasks(false);$('#jobs-button').focus();};
$('#task-dismiss').onclick=()=>{taskNotice=null;drawTasks();};
$('#task-cancel').onclick=()=>act(()=>cancelJob($('#task-cancel').dataset.cancelJob));
window.addEventListener('resize',resizeTaskRegion);
$('#task-list').onclick=e=>{
 const cancel=e.target.closest('[data-cancel-job]'),open=e.target.closest('[data-open-job]');
 if(cancel)act(()=>cancelJob(cancel.dataset.cancelJob));
 if(open)act(()=>openJob(open.dataset.openJob));
};
async function openJob(id){
 const j=await api('/catalog/jobs/'+id);
 if(j.scope?.startsWith('conversation:')){state.system='factor';state.tab='builder';state.conversation=j.scope.slice('conversation:'.length);state.jobCursor=0;state.stream='';}
 else if(['建立基礎股票池','建立篩選股票池'].includes(j.name)){const pool=await api('/catalog/pools/'+j.result.id);if(pool.archived)return toast('此股票池已從清單刪除，歷史版本仍保留。');state.system='data';state.tab='pools';state.pool=pool.id;}
 else if(j.name==='下載與建立研究資料'){state.system='data';state.tab='datasets';}
 else if(['因子分析','因子分析比較'].includes(j.name)){state.system='factor';state.tab='studies';state.study=j.result?.study_id;}
 taskNotice=null;toggleTasks(false);await render();
 if(j.status==='completed'&&j.name==='因子分析'&&j.result?.id)await report(j.result.id);
 if(j.status==='completed'&&j.name==='因子分析比較'&&j.result)comparison(j.result);
 if(j.status==='completed'&&j.name==='下載與建立研究資料'&&j.result?.dataset_id)await datasetDetail(j.result.dataset_id);
}
let syncingCatalogs=null, syncAgain=false;
function syncCatalogs(force=false){
 if(syncingCatalogs){if(force)syncAgain=true;return syncingCatalogs;}
 syncingCatalogs=(async()=>{
  do{
   syncAgain=false;
   const snapshot=await api('/updates');
   catalogUpdates.observe(snapshot.revisions);
   updateJobs(snapshot.jobs);
   await catalogUpdates.flush();
  }while(syncAgain);
 })().finally(()=>{syncingCatalogs=null;});
 return syncingCatalogs;
}
async function pollJobs(){
 try{await syncCatalogs();if(!runUpdateError)drawSyncStatus();if(!$('#workspace').firstElementChild)await render();}
 catch{taskConnectionError=true;runUpdateError='連線中斷，保留上次資訊，正在自動重新連線…';drawTasks();drawSyncStatus();}
}
$('#monitor-button').onclick=()=>act(async()=>{modal('Agent 運作狀態','<p>正在讀取本機 AgentOS 與隔離執行器狀態…</p>');const h=await api('/health');monitorChecked=Date.now();if(!$('#dialog').open||$('#dialog-title').textContent!=='Agent 運作狀態')return;modal('Agent 運作狀態',`<div id="monitor-metrics" class="report-summary"><div class="metric"><div class="label">模型設定</div><strong style="font-size:17px">${esc(h.model.model||'未設定')}</strong><small>沿用 v3 EasyCLI</small></div><div class="metric"><div class="label">隔離執行器</div><strong style="font-size:19px">${h.sandbox.available?'Docker 可用':'尚未就緒'}</strong><small>${esc(h.sandbox.image)}</small></div><div class="metric"><div class="label">原生追蹤紀錄</div><strong>${num(h.native_records.agno_traces)}</strong><small>${num(h.native_records.agno_spans)} spans</small></div></div><h3>Agno 官方監控儀表板</h3><p>開啟官方頁面，將下方本機網址加入 AgentOS，查看 Sessions、Runs 與 Traces。</p><pre>${esc(h.agentos_url)}</pre><p class="hint">Agent 在本機執行，原生追蹤保存在 v4 專用 SQLite。官方網頁可能需要登入與允許本機網路連線。</p><a class="primary" style="display:inline-block;padding:11px 18px;border-radius:8px;text-decoration:none" href="https://os.agno.com/" target="_blank" rel="noopener">開啟 Agno 監控</a>`);});

function poolsCards(){return state.pools.map(p=>`<div class="pool-card"><button class="card ${p.id===state.pool?'active':''}" data-pool="${p.id}"><strong>${esc(p.name)}</strong><span class="badge ${p.kind==='base'?'':'warn'}">${p.kind==='base'?'基礎股票池':'篩選股票池'}</span><p>${p.start} — ${p.end}</p><div class="card-foot"><span>${num(p.securities)} 檔 · <span title="可選資料欄位總數；包含尚待下載或核對覆蓋的欄位，不代表已有有效數值。">${p.field_count==null?'—':num(p.field_count)} 個可選欄位</span></span><span>${short(p.id)}</span></div></button><button class="pool-fields-link" data-pool-fields="${p.id}" aria-label="${esc(p.name)}：查看可選欄位">查看可選欄位 ↗</button></div>`).join('')||empty('還沒有股票池','建立基礎股票池，開始整理資料。');}
function datasetsCards(){return state.datasets.map(d=>`<button class="card" data-dataset="${d.id}"><strong>${esc(d.name)}</strong><p>${d.start} — ${d.end}</p><div class="card-foot"><span>${num(d.securities)} 檔 · ${num(d.rows)} 股日</span><span class="badge warn">有資料限制</span></div></button>`).join('')||empty('尚未建立研究資料','選擇股票池後規劃欄位、期間與切分。');}
function studiesCards(){return state.studies.map(s=>`<button class="card ${s.id===state.study?'active':''}" data-study="${s.id}"><strong>${esc(s.name)}</strong><p>資料 ${short(s.dataset_id)}</p><div class="card-foot"><span data-study-run-count="${s.id}">${state.runs.filter(r=>r.study_id===s.id).length} 個分析結果</span><span>訓練限定</span></div></button>`).join('')||empty('開始第一個研究','固定資料與評估方法，再比較因子。');}
function savedFactorLabel(c){return !c?.saved_factor_id?'儲存因子版本':state.factors.some(f=>f.id===c.saved_factor_id)?'已儲存 · 再次取得此版':'已移出清單 · 重新儲存';}
function conversationCards(mobile=false){const c=state.chat;return state.conversations.map(x=>`<div class="conversation-row"><button class="history-item ${x.id===c?.id?'active':''}" ${mobile?'data-mobile-chat':'data-conversation'}="${x.id}">${esc(x.name)}<small>${x.saved_factor_id?'已建立因子版本':x.confirmed_revision?'規格已確認':'討論中'}</small></button><button class="conversation-delete" data-delete-conversation="${x.id}" aria-label="刪除對話：${esc(x.name)}" title="刪除對話">刪除</button></div>`).join('');}
document.addEventListener('click',e=>{const button=e.target.closest('[data-delete-conversation]');if(button)deleteConversation(button.dataset.deleteConversation);});
function deleteConversation(id){
 const conversation=state.conversations.find(c=>c.id===id);if(!conversation)return;
 modal('刪除對話',`<p>確定將「${esc(conversation.name)}」從最近的對話移除？</p><p class="hint">已儲存的因子與分析結果會保留。若 Agent 正在執行，請先取消任務再刪除。</p><div class="actions end"><button id="cancel-delete-conversation">取消</button><button id="confirm-delete-conversation" class="danger">確認刪除</button></div>`);
 $('#cancel-delete-conversation').onclick=close;
 const confirm=$('#confirm-delete-conversation');
 confirm.onclick=()=>act(async()=>{
  confirm.disabled=true;
  try{
   await api('/catalog/conversations/'+id+'/archive',{});
   const wasCurrent=state.conversation===id;
   if(wasCurrent){state.conversation=null;state.chat=null;state.jobCursor=0;state.stream='';++conversationVersion;}
   close();await refresh();
   if(wasCurrent&&state.tab==='builder')await builder();
   toast('已刪除對話，已儲存因子仍保留');
  }finally{if(confirm.isConnected)confirm.disabled=false;}
 });
}
// Replace only read-only lists. Keep surrounding forms, details and scroll intact.
function patchList(selector,html){
 const root=$(selector);if(!root||root._html===html)return;
 const focused=document.activeElement,inside=root.contains(focused),attrs=inside?[...focused.attributes].filter(a=>a.name.startsWith('data-')):[],scroll=root.scrollTop;
 root.innerHTML=html;root._html=html;root.scrollTop=scroll;
 if(inside){const target=[...root.querySelectorAll('button,input')].find(el=>attrs.length&&attrs.every(a=>el.getAttribute(a.name)===a.value));target?.focus({preventScroll:true});}
}
function syncSelect(selector,items,placeholder='請重新選擇'){
 const el=$(selector);if(!el)return false;
 const value=el.value,valid=items.some(x=>x.id===value),html=`<option value="">${placeholder}</option>`+options(items,value);
 if(el._options!==html){el.innerHTML=html;el._options=html;el.value=valid?value:'';}
 return valid;
}
function syncDialog(){
 if(!$('#dialog').open)return;
 const splitRoot=$('#dataset-splits');
 if(splitRoot)patchList('#dataset-splits',state.splits.filter(s=>s.dataset_id===splitRoot.dataset.datasetId).map(s=>`<div class="divider"></div><h3>${esc(s.name)}</h3>${splitView(s.parts)}`).join(''));
 if($('#study-split')){syncSelect('#study-split',availableStudySplits(state.splits,state.datasets));$('#study-split').onchange?.();}
 if($('#mobile-conversation-list')){patchList('#mobile-conversation-list',conversationCards(true));$$('[data-mobile-chat]').forEach(b=>b.onclick=()=>act(async()=>{close();state.conversation=b.dataset.mobileChat;state.jobCursor=0;state.stream='';await builder()}));}
 if(dialogResource){
  const missing=!state[dialogResource.kind]?.some(x=>x.id===dialogResource.id);
  let note=$('#dialog-resource-status');
  if(missing&&!note){note=document.createElement('p');note.id='dialog-resource-status';note.className='notice';$('#dialog-body').prepend(note);}
  if(note){note.hidden=!missing;note.textContent='此版本已移出清單；目前顯示保留的歷史內容。';}
 }
}
function syncLiveUi(kinds){
 if(kinds.includes('pools')){
  const old=state.pool;state.pool=state.pools.some(p=>p.id===old)?old:state.pools.find(p=>p.kind==='filtered')?.id||state.pools[0]?.id;
  if($('#pools-cards')){
   patchList('#pools-cards',poolsCards());
   $$('[data-pool]').forEach(b=>b.onclick=()=>act(async()=>{state.pool=b.dataset.pool;await pools()}));
   $('#pool-count').textContent=state.pools.length;$('#pool-securities').textContent=num(state.pools.find(p=>p.id===state.pool)?.securities);
   if(old!==state.pool){if(state.pool)act(()=>poolDetail());else{$('#pool-detail').innerHTML=empty('還沒有股票池','建立基礎股票池，開始整理資料。');++poolDetailVersion;}}
  }
  datasetFormController?.updatePools(state.pools);
 }
 if(kinds.includes('datasets')){
  if($('#dataset-count'))$('#dataset-count').textContent=state.datasets.length;
  if($('#datasets-cards')){patchList('#datasets-cards',datasetsCards());$('#dataset-list-count').textContent=state.datasets.length+' 個快照';$$('[data-dataset]').forEach(b=>b.onclick=()=>act(()=>datasetDetail(b.dataset.dataset)));}
 }
 if(kinds.includes('studies')){
  const old=state.study;state.study=state.studies.some(s=>s.id===old)?old:state.studies[0]?.id;
  if($('#studies-cards')){patchList('#studies-cards',studiesCards());$('#study-count').textContent=state.studies.length;$$('[data-study]').forEach(b=>b.onclick=()=>act(async()=>{state.study=b.dataset.study;await studies()}));
   if(old!==state.study||$('#study-detail')?.dataset.splitId!==state.studies.find(s=>s.id===state.study)?.split_id){if(state.study)act(()=>studyDetail());else $('#study-detail').innerHTML=empty('尚未選擇研究','建立研究後即可進行因子分析。');}
  }
 }
 if(kinds.includes('factors')){
  if($('#save-factor'))$('#save-factor').textContent=savedFactorLabel(state.chat);
  if(state.tab==='library'&&$('#content')){const scroll=$('#content .scroll')?.scrollTop||0;library();if($('#content .scroll'))$('#content .scroll').scrollTop=scroll;}
  if($('#run-factor')&&!syncSelect('#run-factor',state.factors,'請選擇已建構因子')){$('#run-factor-button').disabled=true;$('#compatibility').innerHTML='';}
 }
 if(kinds.some(k=>['runs','studies'].includes(k)))drawStudyResults();
 if(kinds.includes('conversations')){
  patchList('#conversation-list',conversationCards());
  $$('[data-conversation]').forEach(b=>b.onclick=()=>act(async()=>{state.conversation=b.dataset.conversation;state.jobCursor=0;state.stream='';await builder()}));
  if(state.tab==='builder'&&$('#messages')&&state.conversation)act(()=>syncConversation());
 }
 syncDialog();
}
async function syncConversation(){
 const id=state.conversation,version=++conversationVersion;if(!id)return;
 const c=await api('/catalog/conversations/'+id);
 if(version!==conversationVersion||state.conversation!==id||state.tab!=='builder'||!$('#messages'))return;
 const messages=$('#messages'),scroll=messages.scrollTop,atBottom=messages.scrollHeight-messages.clientHeight-scroll<50;
 state.chat=c;drawChat();if(!atBottom)messages.scrollTop=scroll;
 $('#send-chat').disabled=c.archived;
 if(c.archived){['#confirm-spec','#instantiate','#save-factor'].forEach(s=>{if($(s))$(s).disabled=true;});$('#agent-status').textContent='此對話已移出清單，草稿仍保留；請開啟其他對話。';return;}
 await pollChat();
}

let monitorChecked=0;
async function pollMonitor(){if(!$('#dialog').open||!$('#monitor-metrics')||Date.now()-monitorChecked<10000)return;monitorChecked=Date.now();try{const h=await api('/health');const root=$('#monitor-metrics');if(!root)return;root.querySelectorAll('strong')[0].textContent=h.model.model||'未設定';root.querySelectorAll('strong')[1].textContent=h.sandbox.available?'Docker 可用':'尚未就緒';root.querySelectorAll('strong')[2].textContent=num(h.native_records.agno_traces);root.querySelectorAll('small')[2].textContent=num(h.native_records.agno_spans)+' spans';root.title='狀態已更新：'+new Date().toLocaleTimeString('zh-TW');}catch{const root=$('#monitor-metrics');if(root)root.title='暫時無法更新，正在重試';}}
let polling=false;async function poll(){if(polling||document.hidden)return;polling=true;try{await Promise.allSettled([pollJobs(),state.tab==='builder'?pollChat():Promise.resolve(),pollMonitor()]);}finally{polling=false}}
setInterval(poll,1200);
document.addEventListener('visibilitychange',()=>{if(!document.hidden)poll();});
window.addEventListener('online',poll);
window.addEventListener('focus',poll);
$('#workspace').addEventListener('click',e=>{const button=e.target.closest('[data-pool-fields]');if(!button)return;const pool=state.pools.find(p=>p.id===button.dataset.poolFields);if(pool)openPoolFields(pool,{api,modal,esc});});
act(render);
