import {mountFieldPicker} from './field-picker.js';
export async function editDatasetFields(dataset, {api,modal,close,esc,onJob}) {
  modal('編輯研究資料欄位', `<p>${esc(dataset.name)}</p><p class="hint">期間固定：${esc(dataset.start)} — ${esc(dataset.end)}。所有分割沿用原版本，只能增刪欄位。完成後取代列表中的原資料集；既有研究仍引用原快照。</p><div id="edit-fields">正在載入可選欄位…</div><label class="check"><input id="edit-fetch" type="checkbox">下載缺少的來源資料</label><p class="hint">刪除評估必備欄位後，相關因子分析可能無法通過相容性檢查。</p><p id="edit-error" role="alert"></p><div class="actions end"><button id="edit-save" class="primary" disabled>儲存欄位變更</button></div>`);
  const root=document.querySelector('#edit-fields'), button=document.querySelector('#edit-save'), error=document.querySelector('#edit-error');
  const current=()=>root.isConnected&&root.closest('dialog').open;
  try {
    const fields=await api('/pools/'+dataset.pool_id+'/fields');
    if(!current())return;
    const picker=mountFieldPicker(root,fields.map(f=>({...f,required_for_evaluation:false,default_selected:f.id in dataset.fields})),esc,()=>{});
    root.querySelector('.field-picker-foot').textContent='勾選新增欄位，取消勾選刪除欄位；至少保留一個欄位。';
    button.disabled=false;
    button.onclick=async()=>{
      button.disabled=true;error.textContent='';
      try {
        const selected=picker.getSelected();
        if(!selected.length)throw Error('至少保留一個欄位。');
        if(selected.length===Object.keys(dataset.fields).length&&selected.every(f=>f in dataset.fields))throw Error('欄位未變更。');
        const job=await api('/datasets/'+dataset.id+'/fields',{fields:selected,fetch_extra:document.querySelector('#edit-fetch').checked});
        if(current())close();await onJob(job.id);
      }catch(e){if(current())error.textContent=e.message;}
      finally{if(current())button.disabled=false;}
    };
  }catch(e){if(current())error.textContent=e.message;}
}
