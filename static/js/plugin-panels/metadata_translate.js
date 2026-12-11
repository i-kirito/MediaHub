(() => {
  'use strict';
  const root = document.getElementById('mt-modal');
  const el = id => document.getElementById('mt-' + id);
  let preview = null, busy = false, previousFocus = null;
  let snapshot=0, page=0, cursors=[0], nextBefore=null, total=0, pageSize=25;
  let filterStatus='', filterQuery='';
  const states = {preview:'待确认',submitted:'已提交待核对',applied:'已核验',review:'需人工回查',skipped:'已跳过'};
  const labels = {Name:'集名',Overview:'简介',SortName:'排序名',ForcedSortName:'固定排序名'};
  const message = (text,error=false) => {el('message').textContent=text;el('message').classList.toggle('mt-error',error);};
  const node = (tag,text,cls) => {const n=document.createElement(tag);if(text!==undefined)n.textContent=text;if(cls)n.className=cls;return n;};
  const stamp = value => value ? new Date(value*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false}) : '未记录';
  const textValue = value => value===null ? '（空值）' : value===undefined ? '（未保存）' : typeof value==='string' ? value||'（空字符串）' : JSON.stringify(value,null,2);
  async function api(path, data) {
    const r = await fetch('/api/plugins/metadata_translate/' + path, {method:data===undefined?'GET':'POST',credentials:'same-origin',headers:{'Content-Type':'application/json'},body:data===undefined?undefined:JSON.stringify(data)});
    const v = await r.json(); if (!r.ok) throw new Error(typeof v.detail==='string'?v.detail:'操作未完成'); return v;
  }
  function paging(){el('history-prev').disabled=busy||page===0;el('history-next').disabled=busy||!nextBefore;}
  async function action(fn) {
    if (busy) return; busy=true;
    root.querySelectorAll('button:not(#mt-close)').forEach(b=>b.disabled=true);
    try {await fn();} catch(e) {message(e.message,true);} finally {busy=false;root.querySelectorAll('button:not(#mt-close)').forEach(b=>b.disabled=false);paging();}
  }
  function config() {return {base_url:el('url').value,model:el('model').value,api_key:el('key').value,glossary:el('glossary').value,auto_run:el('auto').checked,translate_episode_titles:el('titles').checked,libraries:[...el('libraries').querySelectorAll('input:checked')].map(x=>x.value)};}
  async function save() {await api('settings',config());el('key').value='';el('key-state').textContent='密钥由服务器加密保存，输入框不会回显';message('配置已保存');}
  function source(row,key){return (row.official_fields||[]).includes(key)?'TMDB 官方中文':(row.source||'来源未记录')+(row.model?' · '+row.model:'')+(row.cache_hit?' · 缓存复用':'');}
  function identity(row){const c=row.context||{},parts=['Emby '+row.item_id];if(c.SeriesName)parts.push(c.SeriesName);if(c.ParentIndexNumber!=null&&c.IndexNumber!=null)parts.push('S'+String(c.ParentIndexNumber).padStart(2,'0')+'E'+String(c.IndexNumber).padStart(2,'0'));if(c.ProductionYear)parts.push(c.ProductionYear);return parts.join(' · ');}
  function summary(row){
    const names=(row.actual_changes||[]).map(x=>x.label);
    const planned=(row.fields||[]).map(x=>x.label).join('、');
    if(row.evidence==='readback')return names.length?'实际变更：'+names.join('、'):'回读未发现字段变化';
    if(row.status==='applied')return (planned||'资料')+' · 旧版核验';
    if(row.status==='skipped')return row.related_job_id?'流程停止 · 查看关联记录 #'+row.related_job_id:'已跳过 · '+(row.message||'原因未记录');
    return (planned?'拟修改：'+planned:'尚无字段对照')+' · '+(row.status==='review'?'写入结果待确认':'未核验');
  }
  function column(label,value){const c=node('div',undefined,'mt-value');c.append(node('h5',label),node('pre',textValue(value)));return c;}
  function detail(row){
    const box=node('div',undefined,'mt-record-detail');
    const heading=node('div',undefined,'mt-detail-heading');heading.append(node('strong','记录 #'+row.id+' · '+(states[row.status]||row.status)));
    const download=node('button','导出此条 JSON','mt-secondary');download.type='button';download.onclick=()=>{const url=URL.createObjectURL(new Blob([JSON.stringify(row,null,2)],{type:'application/json;charset=utf-8'}));const a=node('a');a.href=url;a.download='translation-record-'+row.id+'.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);};heading.append(download);box.append(heading);
    box.append(node('p',row.evidence_note,'mt-evidence-note'),node('p',identity(row),'mt-muted'));
    if(row.message)box.append(node('p','处理说明：'+row.message,'mt-record-message'));
    if(row.related_job_id){const link=node('button','查看关联记录 #'+row.related_job_id,'mt-secondary');link.type='button';link.onclick=()=>action(async()=>{const r=await api('history/'+row.related_job_id);box.replaceChildren(detail(r));});box.append(link);}
    const a=row.audit||{},fields=Object.keys(row.translated||{});
    if(!fields.length)box.append(node('p','该记录未保存原文和拟写入字段。没有数据可供还原，不会用现有 Emby 内容冒充当时结果。','mt-muted'));
    for(const k of fields){
      const section=node('section',undefined,'mt-field-diff');section.append(node('h4',labels[k]||k),node('p',source(row,k),'mt-muted'));
      const columns=node('div',undefined,'mt-diff-columns');columns.append(column('修改前',row.original?.[k]),column('拟写入',row.translated[k]));
      columns.append(column('当次实际回读',a.readback_available?a.readback?.[k]:undefined));section.append(columns);
      const match=a.field_matches?.[k];section.append(node('p',match===true?'回读与拟写入一致':match===false?'回读不一致，需要回查':'逐字段回读未保存',match===false?'mt-error':'mt-muted'));box.append(section);
    }
    const extra=(a.changes||[]).filter(x=>x.kind!=='translation');
    for(const change of extra){const section=node('section',undefined,'mt-field-diff');section.append(node('h4',change.label+' · '+(change.kind==='sort'?'随集名变化':'非预期变化')));const cols=node('div',undefined,'mt-diff-columns mt-diff-two');cols.append(column('修改前',change.before),column('实际回读',change.after));section.append(cols);box.append(section);}
    const checks=node('section',undefined,'mt-record-checks');checks.append(node('h4','核验范围'));
    const list=node('ul');
    if(a.readback_available){
      list.append(node('li','回读时间：'+stamp(a.readback_at)));
      list.append(node('li',a.source_guard_matches===true?'源文件保护检查一致':a.source_guard_matches===false?'源文件保护检查不一致':'源文件保护检查未完成'));
      list.append(node('li',a.source_check?.content_hash_checked?'源 STRM 已核对内容哈希及目录证据':'源 STRM 仅核对 Emby 目录证据；未读取内容哈希'));
      list.append(node('li',(a.unexpected_fields||[]).length?'非预期变化：'+a.unexpected_fields.join('、'):'未发现检查范围内的其他资料变化'));
      if(a.sort_matches!==null&&a.sort_matches!==undefined)list.append(node('li',a.sort_matches?'固定排序名符合当次集名规则':'固定排序名不符合当次集名规则'));
      list.append(node('li','播放记录未包含在写回请求中；本记录不提供全部用户观看状态核验。'));
      const preserved=node('details');preserved.append(node('summary','查看保持不变的 '+(a.preserved_fields||[]).length+' 个字段'),node('p',(a.preserved_fields||[]).join('、'),'mt-muted'));checks.append(preserved);
      list.append(node('li','未纳入字段一致性检查：'+(a.excluded_fields||[]).join('、')));
    }else list.append(node('li','此记录缺少逐字段回读证据；不能确认排序等附带变化。'));
    checks.insertBefore(list,checks.children[1]||null);box.append(checks);
    if((row.unexpected_fields||[]).length&&!a.readback_available)box.append(node('p','旧版记录的异常字段：'+row.unexpected_fields.join('、'),'mt-error'));
    if(row.timeline?.length){const line=node('ol',undefined,'mt-timeline');for(const s of row.timeline)line.append(node('li',stamp(s.time)+' · '+(states[s.status]||s.status)));box.append(node('h4','处理过程'),line);}
    else box.append(node('p','旧版未记录处理过程时间；列表时间为最后更新。','mt-muted'));
    return box;
  }
  async function history(reset=false) {
    const targetPage=reset?0:page, targetCursors=reset?[0]:cursors;
    const params=new URLSearchParams({limit:String(pageSize),snapshot:String(reset?0:snapshot),before:String(targetCursors[targetPage]),status:filterStatus,query:filterQuery});
    const data=await api('history?'+params);
    page=targetPage;cursors=targetCursors;snapshot=data.snapshot;nextBefore=data.next_before;total=data.total;
    el('history').replaceChildren();
    el('history-count').textContent='共 '+total+' 条 · 第 '+(page+1)+' / '+Math.max(1,Math.ceil(total/pageSize))+' 页（北京时间）';
    el('history-error').textContent=data.last_error?'最近后台异常：'+data.last_error:'';el('history-error').hidden=!data.last_error;
    if (!data.items.length) {const tr=node('tr'),td=node('td','没有符合条件的处理记录');td.colSpan=5;tr.append(td);el('history').append(tr);}
    for(const row of data.items) {
      const tr=node('tr'),time=node('td',stamp(row.updated),'mt-time'),item=node('td',undefined,'mt-record-item');
      item.append(node('strong',row.title||'未命名条目'),node('small',identity(row)));
      const state=node('td');state.append(node('span',states[row.status]||row.status,'mt-status mt-status-'+row.status));
      const change=node('td',summary(row),'mt-change-summary'),op=node('td'),button=node('button','完整详情','mt-secondary mt-detail-toggle');button.type='button';button.setAttribute('aria-expanded','false');op.append(button);tr.append(time,item,state,change,op);
      const detailRow=node('tr',undefined,'mt-detail-row'),cell=node('td');cell.colSpan=5;detailRow.append(cell);detailRow.hidden=true;detailRow.id='mt-job-'+row.id;button.setAttribute('aria-controls',detailRow.id);
      button.onclick=()=>action(async()=>{if(!detailRow.hidden){detailRow.hidden=true;button.textContent='完整详情';button.setAttribute('aria-expanded','false');return;}const record=await api('history/'+row.id);cell.replaceChildren(detail(record));detailRow.hidden=false;button.textContent='收起详情';button.setAttribute('aria-expanded','true');});
      el('history').append(tr,detailRow);
    }
    paging();
  }
  async function open() {
    previousFocus=document.activeElement;root.hidden=false;el('close').focus();
    await action(async()=>{const d=await api('settings'),c=d.config;el('url').value=c.base_url;el('model').value=c.model;el('key').value='';el('glossary').value=c.glossary||'';el('auto').checked=c.auto_run;el('titles').checked=c.translate_episode_titles;el('key-state').textContent=d.key_configured?'已配置密钥，留空保留':'尚未配置密钥';el('libraries').replaceChildren();for(const l of d.libraries){const label=node('label',undefined,'mt-check');const input=node('input');input.type='checkbox';input.value=l.id;input.checked=c.libraries.includes(l.id);label.append(input,document.createTextNode(l.name));el('libraries').append(label);}message('');await history(true);});
  }
  function close(){root.hidden=true;previousFocus?.focus();}
  el('close').onclick=close;root.onclick=e=>{if(e.target===root)close();};
  root.addEventListener('keydown',e=>{if(e.key==='Escape')close();if(e.key==='Tab'){const focus=[...root.querySelectorAll('input,textarea,button,select,summary,a[href]')].filter(x=>!x.disabled&&x.getClientRects().length);if(e.shiftKey&&document.activeElement===focus[0]){e.preventDefault();focus.at(-1)?.focus();}else if(!e.shiftKey&&document.activeElement===focus.at(-1)){e.preventDefault();focus[0]?.focus();}}});
  el('save').onclick=()=>action(save);
  el('test').onclick=()=>action(async()=>{await save();message('正在请求 MiniMax…');const r=await api('test',{});el('models').replaceChildren();for(const m of r.models){const o=node('option');o.value=m;el('models').append(o);}message('连接成功 · '+r.model+'：'+r.text+(r.cache_hit?'（缓存复用）':''));});
  el('refresh').onclick=()=>action(()=>history(true));
  el('history-search').onclick=()=>action(async()=>{filterStatus=el('history-status').value;filterQuery=el('history-query').value.trim();pageSize=Number(el('history-size').value);await history(true);});
  el('history-query').onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();el('history-search').click();}};
  el('history-prev').onclick=()=>action(async()=>{const old=page;page-=1;try{await history();}catch(e){page=old;throw e;}});
  el('history-next').onclick=()=>action(async()=>{if(!nextBefore)return;const old=page;cursors[page+1]=nextBefore;page+=1;try{await history();}catch(e){page=old;throw e;}});
  el('preview').onclick=()=>action(async()=>{const id=el('item').value.trim();if(!/^\d+$/.test(id))throw new Error('请输入 Emby 条目数字 ID');message('核对官方中文资料并生成预览…');preview=await api('preview/'+id,{});el('comparison').replaceChildren();for(const k of Object.keys(preview.translated)){const section=node('section',undefined,'mt-field-diff');section.append(node('h4',labels[k]||k));const cols=node('div',undefined,'mt-diff-columns mt-diff-two');cols.append(column('修改前',preview.original[k]),column('拟写入',preview.translated[k]));section.append(cols,node('p',source(preview,k),'mt-muted'));el('comparison').append(section);}el('preview-box').hidden=false;el('apply').hidden=false;el('preview-title').textContent=preview.title+' · 翻译预览';el('preview-source').textContent=preview.source+(preview.cache_hit?' · 缓存复用':'');message('预览已生成，Emby 尚未修改');await history(true);});
  el('apply').onclick=()=>action(async()=>{if(!preview)return;message('写入并回读核对…');const r=await api('apply/'+preview.id,{});el('apply').hidden=true;message(r.message);await history(true);});
  window.PluginPanelLoader.register('metadata_translate',{open});
})();
