const esc=s=>String(s??'').replace(/[&<>'"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;',"'":'&#39;','"':'&quot;'}[c]));
const ageText=n=>n<60?'just now':n<3600?Math.floor(n/60)+'m':n<172800?Math.floor(n/3600)+'h':Math.floor(n/86400)+'d';
function rowHTML(row){
 const id=encodeURIComponent(row.work_item_id), blocker=row.blocker_sentence||row.derived||row.state;
 return `<a class="row" data-row-id="${esc(row.work_item_id)}" href="/w/${id}"><div class="rowtop"><div><div class="title">${esc(row.work_item_id)} — ${esc(row.title)}</div><div class="meta"><span>${esc(row.stage)} · try ${row.attempt}</span><span class="${esc(row.state)}">${esc(row.state)}</span><span data-age="${row.age_seconds}">${ageText(row.age_seconds)}</span></div></div>${row.primary_action?`<span class="button primary">${esc(row.primary_action)}</span>`:''}</div><div class="meta">${esc(blocker)}</div></a>`;
}
function renderRows(rows){
 const el=document.querySelector('[data-inbox-list]'); if(!el)return;
 el.innerHTML=rows.length?rows.map(rowHTML).join(''):'<div class="panel empty">Nothing needs you</div>';
}
function upsertRow(row){
 const el=document.querySelector('[data-inbox-list]'); if(!el)return;
 const old=el.querySelector(`[data-row-id="${CSS.escape(row.work_item_id)}"]`);
 const tmp=document.createElement('div'); tmp.innerHTML=rowHTML(row);
 if(old)old.replaceWith(tmp.firstElementChild); else el.prepend(tmp.firstElementChild);
}
function toast(text){const t=document.getElementById('toast');t.textContent=text;t.style.display='block';clearTimeout(t.timer);t.timer=setTimeout(()=>t.style.display='none',5000)}
let refreshTimer;
function refreshAuxiliaryPage(){
 if(location.pathname==='/')return;
 clearTimeout(refreshTimer);refreshTimer=setTimeout(()=>location.reload(),700);
}
if(window.EventSource){
 const source=new EventSource('/events');
 source.addEventListener('snapshot',e=>renderRows((JSON.parse(e.data).rows)||[]));
 const itemUpdate=e=>{if(document.querySelector('[data-inbox-list]'))upsertRow(JSON.parse(e.data));else refreshAuxiliaryPage()};
 source.addEventListener('item.updated',itemUpdate);
 source.addEventListener('stage_run.updated',itemUpdate);
 source.addEventListener('action.result',e=>{const a=JSON.parse(e.data);toast(`${a.action}: ${a.sentence||a.result}`);refreshAuxiliaryPage()});
 source.onerror=()=>toast('Reconnecting…');
}
setInterval(()=>document.querySelectorAll('[data-age]').forEach(el=>{const n=Number(el.dataset.age)+1;el.dataset.age=n;el.textContent=ageText(n)}),1000);
const form=document.querySelector('[data-action-form]');
if(form)form.addEventListener('submit',async ev=>{
 ev.preventDefault();
 const out=form.querySelector('.result'), submit=form.querySelector('button[type=submit]');
 out.className='result';out.textContent='Sending…';submit.disabled=true;
 const params={};
 if(form.elements.profile&&form.elements.profile.value)params.profile=form.elements.profile.value;
 if(form.elements.mode&&form.elements.mode.value)params.mode=form.elements.mode.value;
 try{
  const resp=await fetch(`/api/v1/work-items/${encodeURIComponent(form.dataset.id)}/actions/${encodeURIComponent(form.dataset.action)}`,{method:'POST',headers:{'Content-Type':'application/json','X-OCCA-CSRF':document.querySelector('meta[name=csrf-token]').content,'Idempotency-Key':crypto.randomUUID()},body:JSON.stringify({reason:form.elements.reason?.value||'',confirm:form.elements.confirm?.value||'',params})});
  const body=await resp.json();
  if(resp.status===202){out.className='result ok';out.textContent=body.thread_line||'Accepted.';setTimeout(()=>location.href=`/w/${encodeURIComponent(form.dataset.id)}`,1200)}
  else{out.className='result error';out.textContent=body.error?.sentence||'Action refused.';submit.disabled=false}
 }catch(err){out.className='result error';out.textContent='Action could not be sent.';submit.disabled=false}
});
const pairForm=document.querySelector('[data-pair-form]');
if(pairForm)pairForm.addEventListener('submit',async ev=>{
 ev.preventDefault();const out=pairForm.querySelector('.result');out.textContent='Pairing…';
 const resp=await fetch('/api/v1/pair',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({code:pairForm.elements.code.value})});
 if(resp.ok)location.href='/';else{const body=await resp.json();out.className='result error';out.textContent=body.error?.sentence||'Pairing failed.'}
});
