(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  let page = 1, total = 0, busy = false, generation = 0, pages = 1, pageSize = 20;
  let groups = [], stateLabels = {}, childRequest = 0, lastFilter = '', loadingList = false;
  const expanded = new Set(), children = new Map();
  try {const saved=Number(localStorage.getItem('sh-group-page-size'));if([10,20,50].includes(saved))pageSize=saved;} catch(_) {}
  $('sh-page-size').value=String(pageSize);
  let initialized = false, bulkRun = null, bulkPreview = null, bulkBusy = false, bulkPolling = false, bulkDialogMode = 'start', bulkStopId = '';
  let itemTarget = null, itemSubmitting = false, itemTrigger = null;
  const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const date = value => value ? new Date(value * 1000).toLocaleString('zh-CN', {hour12:false}) : '—';
  const active = state => ['queued','sending','waiting'].includes(state);
  const toast = message => { $('sh-toast').textContent = message; $('sh-toast').hidden = false; setTimeout(() => $('sh-toast').hidden = true, 5000); };
  async function api(url, method='GET', body={}) {
    const response = await fetch(url, {method, credentials:'same-origin', headers: method==='POST' ? {'Content-Type':'application/json'} : {}, ...(method==='POST' ? {body:JSON.stringify(body)} : {}), signal:AbortSignal.timeout(60000)});
    const data = await response.json();
    if (!response.ok) throw new Error(typeof data.detail==='string' ? data.detail : '请求失败，请稍后重试');
    return data;
  }
  // Keep the existing filter values; render searchable menus like playback history.
  const menus = [...document.querySelectorAll('.sh-select')].map(root => {
    const select = $(root.dataset.select), trigger = root.querySelector('.sh-select-trigger');
    const panel = root.querySelector('.sh-select-menu'), search = panel.querySelector('input');
    const list = panel.querySelector('[role="listbox"]'), clear = panel.querySelector('.sh-select-clear');
    const label = list.getAttribute('aria-label');
    function close(restoreFocus=false) {
      panel.hidden=true; trigger.setAttribute('aria-expanded','false');
      if(restoreFocus) trigger.focus();
    }
    function render() {
      const q=search.value.trim().toLocaleLowerCase();
      const options=[...select.options].filter(o=>!o.value || o.text.toLocaleLowerCase().includes(q));
      list.innerHTML=options.map(o=>`<button type="button" class="sh-select-option" role="option" aria-selected="${o.value===select.value}" data-value="${escape(o.value)}"><i class="fa-solid ${root.dataset.select==='sh-library'?'fa-folder-open':'fa-filter'}" aria-hidden="true"></i><span>${escape(o.text)}</span>${o.value===select.value?'<i class="fa-solid fa-check sh-option-check" aria-hidden="true"></i>':''}</button>`).join('');
      if(q && options.every(o=>!o.value)) list.insertAdjacentHTML('beforeend','<p class="sh-select-empty">没有匹配项</p>');
      const selected=select.options[select.selectedIndex]?.text || '全部'+label;
      trigger.querySelector('span').textContent=selected;
      trigger.setAttribute('aria-label',label+'：'+selected);
    }
    function open() {
      menus.forEach(menu=>menu.close()); search.value=''; render();
      panel.hidden=false; trigger.setAttribute('aria-expanded','true'); search.focus();
    }
    trigger.addEventListener('click',()=>panel.hidden?open():close());
    trigger.addEventListener('keydown',e=>{if(e.key==='ArrowDown'){e.preventDefault();open();}});
    search.addEventListener('input',render);
    clear.addEventListener('click',()=>{search.value='';render();search.focus();});
    list.addEventListener('click',e=>{
      const option=e.target.closest('[role="option"]'); if(!option)return;
      select.value=option.dataset.value; render(); close(true); page=1; load();
    });
    panel.addEventListener('keydown',e=>{
      const options=[...list.querySelectorAll('[role="option"]')];
      const index=options.indexOf(document.activeElement);
      if(e.key==='Escape'){e.preventDefault();e.stopPropagation();close(true);}
      else if(['ArrowDown','ArrowUp','Home','End'].includes(e.key) && (document.activeElement!==search || e.key.startsWith('Arrow'))){
        e.preventDefault();const next=e.key==='Home'?0:e.key==='End'?options.length-1:e.key==='ArrowDown'?Math.min(options.length-1,index+1):Math.max(0,index-1);options[next]?.focus();
      } else if(e.key==='Enter' && document.activeElement===search){e.preventDefault();(options.find(o=>o.dataset.value) || options[0])?.click();}
    });
    root.addEventListener('focusout',e=>{if(!root.contains(e.relatedTarget))close();});
    render();return {root,close,render};
  });
  document.addEventListener('click',e=>menus.forEach(menu=>{if(!menu.root.contains(e.target))menu.close();}));
  async function load() {
    const seq = ++generation;loadingList=true;
    const signature=JSON.stringify(filters());
    if(signature!==lastFilter){children.clear();lastFilter=signature;}
    const params = new URLSearchParams({library:$('sh-library').value, state:$('sh-state').value, q:$('sh-query').value, page:String(page),page_size:String(pageSize)});
    try {
      const data = await api('/api/scrape-history/groups?' + params);
      if(seq!==generation) return;
      if (!initialized) {
        data.libraries.forEach(x => $('sh-library').add(new Option(x.name, x.id)));
        Object.entries(data.states).forEach(([v,n]) => $('sh-state').add(new Option(n,v)));
        initialized = data.libraries.length > 0;
        menus.forEach(menu=>menu.render());
      }
      total=data.total;page=data.page;pages=data.pages;groups=data.groups;stateLabels=data.states;
      renderBulk(data.bulk);
      $('sh-error').hidden = !data.error;
      $('sh-error').textContent = data.error ? '核验暂缓：' + data.error + '。现有记录和检查点已保留。' : '';
      const counts = data.counts;
      const cards = [ ['已记录条目',Object.values(counts).reduce((a,b)=>a+b,0),'含首次盘点与后续变更','','fa-list-check'], ['核验通过',counts.ok||0,'已回查资料，未验证播放','success','fa-circle-check'], ['资料或识别待处理',(counts.incomplete||0)+(counts.mismatch||0),'查看字段缺失与季集冲突','warning','fa-triangle-exclamation'], ['尚未入库',counts.unindexed||0,'CMS STRM 存在，Emby 尚未检出','rose','fa-folder-open'] ];
      $('sh-cards').innerHTML = cards.map(([label,n,sub,cls,icon])=>`<div class="apple-card sh-card"><div class="sh-card-label"><span class="sh-card-icon ${cls}" aria-hidden="true"><i class="fa-solid ${icon}"></i></span>${label}</div><strong>${n.toLocaleString()}</strong><small>${sub}</small></div>`).join('');
      const p = data.inventory;
      $('sh-progress').textContent = !p.began ? '等待首次盘点；不会补造历史刮削记录。' : p.done ? `最近盘点 ${date(p.began)} · 等待下次增量核对` : `${p.since ? '增量核对' : '分批盘点'} · ${p.library || '准备中'} · 已查阅 ${(p.checked||0).toLocaleString()} 条`;
      const alive = data.heartbeat && Date.now()/1000 - data.heartbeat < 180;
      $('sh-live').textContent = alive ? '后台核验运行中' : '等待后台核验';
      renderGroups();
      renderPagination(data.record_total);
      for(const group of groups){
        if(seq!==generation)break;
        if(expanded.has(group.id))await loadChildren(group.id,children.get(group.id)?.page || 1);
      }
    } catch(e) {
      if(seq!==generation) return;
      $('sh-error').hidden=false; $('sh-error').textContent=e.message || '读取记录失败';
    } finally {if(seq===generation)loadingList=false;}
  }
  function renderRow(row) {

        const working = active(row.job_state);
        const state = working ? 'working' : row.state;
        const disabled = working || (!row.item_id && row.state!=='unindexed') || ['manual','mismatch','removed','ok'].includes(row.state);
        const episode = row.season == null ? ({Series:'剧集资料',Movie:'电影'}[row.kind] || row.kind) : `S${String(row.season).padStart(2,'0')}E${String(row.episode ?? '?').padStart(2,'0')}`;
        const reasons = [...row.reasons];
        if (row.job_state==='unresolved') reasons.unshift('上次补刮回查未完成');
        if (row.job_error) reasons.push(row.job_error);
        const checked = row.checked_at ? new Date(row.checked_at * 1000) : null;
        const day = checked ? checked.toLocaleDateString('zh-CN').replaceAll('/','-') : '—';
        const clock = checked ? checked.toLocaleTimeString('zh-CN',{hour12:false}) : '';
        return `<tr class="history-row sh-child-row"><td class="sh-time"><div>${escape(day)}</div><small>${escape(clock)}</small></td><td class="sh-content"><div class="sh-content-heading"><div class="sh-name" title="${escape(row.name)}">${escape(row.name)}</div><span class="sh-library-label">${escape(row.library_name)}</span></div><div class="sh-path" title="${escape(row.path)}">${escape(row.path)}</div></td><td class="sh-identity"><div>${escape(episode)}</div><div class="sh-library-label">${row.tmdb ? 'TMDB '+escape(row.tmdb) : 'TMDB —'}</div>${row.attempts?`<div class="sh-library-label">补刮 ${row.attempts} 次</div>`:''}</td><td class="sh-status-cell"><div class="sh-status-line"><span class="sh-tag ${escape(state)}">${escape(stateLabels[state]||state)}</span><div class="sh-reason" title="${escape(reasons.join('；'))}">${reasons.map(escape).join('；')}</div></div></td><td class="sh-operation-cell"><div class="sh-actions"><button class="sh-button" data-action="history" data-key="${row.key}">历史</button><button class="sh-button" data-action="check" data-key="${row.key}">回查</button><button class="sh-button" data-action="retry" data-key="${row.key}" ${disabled?'disabled':''}>${row.item_id?'补刮':'补入库'}</button></div></td></tr>`;

  }
  function episodeProgress(group) {
    if (!group.is_series) return {label: '', html: ''};
    const p = group.episode_progress || {};
    const absent = {pending:'查询中', error:'查询失败', unidentified:'待核实'}[p.state] || '查询中';
    const label = `集数（${Number.isInteger(p.current) ? number(p.current) : '待核实'}/${Number.isInteger(p.total) ? number(p.total) : absent}）`;
    const hints = ['已入库正篇按季、集去重，合并集按范围统计；不含特别篇', '总数为 TMDB 已登记正篇集数，含尚未播出的集数', '入库数随后台核验更新，不受当前筛选及分页影响'];
    if (p.numbering_unknown) hints.push(`${number(p.numbering_unknown)} 条分集编号不完整，暂未计入`);
    if (p.state === 'unidentified') hints.push('TMDB 标识缺失或冲突，总数待核实');
    else if (p.state === 'error') hints.push(`${p.error || 'TMDB 查询未完成'}${p.total == null ? '，稍后自动重试' : '，暂用上次查询总数'}`);
    else if (p.state === 'pending') hints.push('总集数已排队，后台分批查询后自动更新');
    else if (p.state === 'stale') hints.push('暂用上次查询总数，后台更新中');
    if (Number.isInteger(p.total) && p.current > p.total) hints.push('入库数大于 TMDB 总数，可能存在季集编号或分组差异，可打开 TMDB 核对');
    const tid = String(p.tmdb_id || '');
    if (/^[1-9]\d*$/.test(tid)) {
      hints.push('在新标签页打开 TMDB 剧集详情');
      return {label, html: `<a class="sh-episode-progress" href="https://www.themoviedb.org/tv/${tid}" target="_blank" rel="noopener noreferrer" referrerpolicy="no-referrer" aria-label="${escape(group.name)} ${escape(label)}，在新标签页查看 TMDB" title="${escape(hints.join('；'))}">${escape(label)}<span class="sh-tmdb-link-icon" aria-hidden="true">↗</span></a>`};
    }
    return {label, html: `<span class="sh-episode-progress" title="${escape(hints.join('；'))}">${escape(label)}</span>`};
  }
  function renderGroups() {
    $('sh-rows').innerHTML=groups.length ? groups.map(group=>{
      const open=expanded.has(group.id), cache=children.get(group.id);
      const progress=episodeProgress(group);
      const badge=(name,n,cls)=>n?`<span class="sh-tag ${cls}">${name} ${number(n)}</span>`:'';
      let html=`<tr class="sh-group-row"><td colspan="5"><div class="sh-group-header" data-group="${escape(group.id)}"><div class="sh-group-title"><button class="sh-group-toggle" data-group="${escape(group.id)}" aria-expanded="${open}" aria-label="${open?'收起':'展开'} ${escape(group.name)}"><span class="sh-group-chevron" aria-hidden="true">${open?'⌄':'›'}</span><i class="fa-solid ${group.is_series?'fa-tv':'fa-film'}" aria-hidden="true"></i><span class="sh-group-name">${escape(group.name)}</span></button>${progress.html}</div><span class="sh-group-meta">${escape(group.library_name)} · ${group.is_series?number(group.episodes)+' 条分集 · ':''}${number(group.total)} 条记录</span><span class="sh-group-badges">${badge('通过',group.ok,'ok')}${badge('待处理',group.attention,'incomplete')}${badge('回查中',group.working,'working')}${badge('报错',group.errors,'error')}</span></div></td></tr>`;
      if(!open)return html;
      if(cache?.error)return html+`<tr class="sh-group-message"><td colspan="5">${escape(cache.error)} <button class="sh-button" data-child-retry="${escape(group.id)}">重试展开</button></td></tr>`;
      if(!cache?.items)return html+'<tr class="sh-group-message"><td colspan="5">正在读取这组明细…</td></tr>';
      let season=null;
      for(const row of cache.items){
        if(row.kind==='Episode' && row.season!==season){season=row.season;html+=`<tr class="sh-season-row"><td colspan="5">${season===0?'特别篇':season==null?'季数待核实':'第 '+escape(season)+' 季'}</td></tr>`;}
        html+=renderRow(row);
      }
      if(!cache.items.length)html+='<tr class="sh-group-message"><td colspan="5">这组已无符合当前筛选的记录。</td></tr>';
      if(cache.pages>1)html+=`<tr class="sh-group-message"><td colspan="5"><div class="sh-child-pagination"><span>组内明细 ${cache.page} / ${cache.pages} 页 · 共 ${number(cache.total)} 条</span><button class="sh-button" data-child="${escape(group.id)}" data-child-page="${cache.page-1}" ${cache.page<=1 || cache.loading?'disabled':''}>上一批</button><button class="sh-button" data-child="${escape(group.id)}" data-child-page="${cache.page+1}" ${cache.page>=cache.pages || cache.loading?'disabled':''}>下一批</button></div></td></tr>`;
      return html;
    }).join('') : '<tr><td colspan="5" class="sh-empty">暂无符合条件的作品。</td></tr>';
    syncGroupSpans();
    $('sh-expand-page').disabled=$('sh-collapse-page').disabled=!groups.length;
  }
  // The shared table tool hides columns by index; group headers span the
  // remaining visible columns and must stay reachable when column 1 is hidden.
  function syncGroupSpans() {
    const table=$('sh-rows').closest('table');
    const columns=table.querySelectorAll('thead th:not([data-app-column-hidden])').length || 5;
    $('sh-rows').querySelectorAll('.sh-group-row>td,.sh-season-row>td,.sh-group-message>td').forEach(cell=>{if(cell.colSpan!==columns)cell.colSpan=columns;});
  }
  new MutationObserver(syncGroupSpans).observe($('sh-rows').closest('table').querySelector('thead'),{attributes:true,attributeFilter:['data-app-column-hidden'],subtree:true});
  async function loadChildren(id, childPage=1) {
    const seq=generation, request=++childRequest, previous=children.get(id);
    children.set(id,{...previous,page:childPage,loading:true,error:'',request});renderGroups();
    try {
      const params=new URLSearchParams({...filters(),page:String(childPage)});
      const data=await api('/api/scrape-history/groups/'+encodeURIComponent(id)+'/items?'+params);
      if(seq!==generation || children.get(id)?.request!==request)return;
      children.set(id,{...data,loading:false,request});renderGroups();
    } catch(e){
      if(seq!==generation || children.get(id)?.request!==request)return;
      children.set(id,{...previous,page:childPage,loading:false,error:e.message || '读取分组失败',request});renderGroups();
    }
  }
  function renderPagination(records) {
    $('sh-total').textContent=`共 ${number(total)} 组 · ${number(records)} 条记录`;
    $('sh-page-number').textContent=`${page} / ${pages}`;
    const wanted=new Set([1,pages,page-1,page,page+1]);
    if(page<3){wanted.add(2);wanted.add(3);}if(page>pages-2){wanted.add(pages-1);wanted.add(pages-2);}
    let prev=0,html='';
    [...wanted].filter(n=>n>0 && n<=pages).sort((a,b)=>a-b).forEach(n=>{
      if(prev && n>prev+1)html+='<span class="sh-page-gap" aria-hidden="true">…</span>';
      html+=`<button class="sh-button sh-page-button" data-page="${n}" aria-label="第 ${n} 页" ${n===page?'aria-current="page"':''}>${n}</button>`;prev=n;
    });
    $('sh-page-numbers').innerHTML=html;
    $('sh-prev').disabled=page<=1;$('sh-next').disabled=page>=pages;
    $('sh-jump-input').max=String(pages);$('sh-jump-input').value=String(page);
  }
  function changePage(next){page=Math.max(1,Math.min(pages,next));load();document.querySelector('.sh-group-tools').scrollIntoView({block:'start',behavior:'smooth'});}
  const filters = () => ({library:$('sh-library').value, state:$('sh-state').value, q:$('sh-query').value});
  const number = n => Number(n || 0).toLocaleString();
  function scopeText(f) {
    const library=[...$('sh-library').options].find(o=>o.value===f.library)?.text || f.library || '全部媒体库';
    const state=[...$('sh-state').options].find(o=>o.value===f.state)?.text || f.state || '全部状态';
    return `${library} · ${state}${f.q ? ' · 搜索：'+f.q : ''} · 全部页`;
  }
  function renderBulk(run) {
    bulkRun=run || null;
    const running=run && ['running','cancelling'].includes(run.state);
    $('sh-bulk-check').disabled=$('sh-bulk-retry').disabled=!!running || bulkBusy;
    $('sh-bulk-progress').hidden=!run;
    if(!run) return;
    const names={running:'执行中',cancelling:'已停止新增提交，正在回查已发送请求',cancelled:'已停止',done:'已结束'};
    $('sh-bulk-title').textContent=(run.action==='check'?'全部回查':'全部补刮')+' · '+(names[run.state] || run.state);
    $('sh-bulk-scope').textContent=scopeText(run.filters);
    $('sh-bulk-bar').max=Math.max(1,run.total); $('sh-bulk-bar').value=run.processed;
    const c=run.counts;
    $('sh-bulk-counts').textContent=`处理 ${number(run.processed)} / ${number(run.total)} · ${run.action==='check'?'已回查':'已通过'} ${number(c.done)} · 未处理 ${number(c.pending)} · 排队／回查中 ${number(c.waiting)} · 跳过 ${number(c.skipped)} · 未完成 ${number(c.unresolved)} · 报错 ${number(c.error)} · 已取消 ${number(c.cancelled)}`;
    $('sh-bulk-stop').hidden=!running;
    $('sh-bulk-stop').disabled=bulkBusy || run.state==='cancelling';
    $('sh-bulk-error').hidden=!run.error; $('sh-bulk-error').textContent=run.error ? '任务暂缓：'+run.error+'；检查点已保存，将自动重试。' : '';
    $('sh-bulk-issues').hidden=!(run.issues?.length);
    $('sh-bulk-issue-list').innerHTML=(run.issues || []).map(x=>`<li><strong>${escape(x.name)}</strong>：${escape(x.detail)}</li>`).join('');
  }
  async function previewBulk(action) {
    if(bulkBusy)return;
    bulkBusy=true; renderBulk(bulkRun);
    try {
      bulkDialogMode='start';
      bulkPreview=await api('/api/scrape-history/bulk/preview','POST',{action,filters:filters()});
      $('sh-bulk-dialog-title').textContent=action==='check'?'确认全部回查':'确认全部补刮';
      $('sh-bulk-confirm-scope').textContent=scopeText(bulkPreview.filters);
      $('sh-bulk-numbers').innerHTML=[['筛选命中',bulkPreview.matched],['本次处理',bulkPreview.total],['自动跳过',bulkPreview.skipped]].map(([name,n])=>`<div><strong>${number(n)}</strong><span>${name}</span></div>`).join('');
      $('sh-bulk-description').textContent=action==='check' ? '分批读取最新 Emby 资料并更新本页状态，不提交补刮。任务在后台继续，可离开页面或停止任务。' : '先回查，再对仍缺资料的影视条目补刮；尚未入库时通知 Emby 检查对应 STRM。保留已有资料和图片，跳过已通过、识别冲突、需人工处理及已有任务的条目。受理后继续回查，资料源缺失时仍可能未完成。';
      $('sh-bulk-confirm').textContent='确认，处理 '+number(bulkPreview.total)+' 条';
      $('sh-bulk-confirm').disabled=!bulkPreview.total;
      $('sh-bulk-confirm-error').hidden=true;
      $('sh-bulk-dialog').showModal();
    } catch(e) {toast(e.message || '读取批量范围失败');}
    finally {bulkBusy=false;renderBulk(bulkRun);}
  }
  $('sh-bulk-check').addEventListener('click',()=>previewBulk('check'));
  $('sh-bulk-retry').addEventListener('click',()=>previewBulk('retry'));
  [$('sh-bulk-close'),$('sh-bulk-back')].forEach(button=>button.addEventListener('click',()=>{if(!bulkBusy)$('sh-bulk-dialog').close();}));
  $('sh-bulk-dialog').addEventListener('cancel',e=>{if(bulkBusy)e.preventDefault();});
  $('sh-bulk-confirm').addEventListener('click',async()=>{
    if(bulkBusy || (bulkDialogMode==='start' && !bulkPreview?.total))return;
    bulkBusy=true; $('sh-bulk-confirm').disabled=true;
    try {
      const p=bulkPreview;
      const data=bulkDialogMode==='stop' ? await api('/api/scrape-history/bulk/'+bulkStopId+'/cancel','POST') : await api('/api/scrape-history/bulk/start','POST',{action:p.action,filters:p.filters,request_id:p.request_id,max_rowid:p.max_rowid,expected_count:p.total});
      $('sh-bulk-dialog').close(); toast(data.message); await load();
    } catch(e) {$('sh-bulk-confirm-error').hidden=false;$('sh-bulk-confirm-error').textContent=e.message+'。可取消后重新查看范围；连接中断时再次确认不会重复建立任务。';}
    finally {bulkBusy=false;$('sh-bulk-confirm').disabled=bulkDialogMode==='start' && !bulkPreview?.total;renderBulk(bulkRun);}
  });
  $('sh-bulk-stop').addEventListener('click',()=>{
    if(bulkBusy || !bulkRun)return;
    bulkDialogMode='stop';bulkStopId=bulkRun.id;
    $('sh-bulk-dialog-title').textContent='停止批量任务';
    $('sh-bulk-confirm-scope').textContent=scopeText(bulkRun.filters);
    $('sh-bulk-numbers').innerHTML='';
    $('sh-bulk-description').textContent='将取消尚未提交的条目。已经发送给 Emby 的请求无法撤回，会继续回查结果；其他单项任务不受影响。';
    $('sh-bulk-confirm-error').hidden=true;
    $('sh-bulk-confirm').textContent='确认，停止任务';$('sh-bulk-confirm').disabled=false;
    $('sh-bulk-dialog').showModal();
  });
  setInterval(async()=>{
    if(document.hidden || bulkBusy || bulkPolling || !bulkRun || !['running','cancelling'].includes(bulkRun.state))return;
    bulkPolling=true;
    try{const data=await api('/api/scrape-history/bulk/status');renderBulk(data.bulk);}
    catch(e){$('sh-bulk-error').hidden=false;$('sh-bulk-error').textContent='进度读取失败，后台任务可能仍在执行。'+e.message;}
    finally{bulkPolling=false;}
  },5000);
  $('sh-filter').addEventListener('submit', e=>{e.preventDefault();page=1;load();});
  $('sh-prev').addEventListener('click',()=>changePage(page-1));
  $('sh-next').addEventListener('click',()=>changePage(page+1));
  $('sh-page-numbers').addEventListener('click',e=>{const button=e.target.closest('button[data-page]');if(button)changePage(Number(button.dataset.page));});
  $('sh-page-jump').addEventListener('submit',e=>{e.preventDefault();const n=Number($('sh-jump-input').value);if(!Number.isInteger(n)||n<1||n>pages){toast('请输入 1 至 '+pages+' 的页码');return;}changePage(n);});
  $('sh-page-size').addEventListener('change',()=>{pageSize=Number($('sh-page-size').value);page=1;try{localStorage.setItem('sh-group-page-size',String(pageSize));}catch(_){}load();});
  $('sh-expand-page').addEventListener('click',async()=>{
    const seq=generation;
    groups.forEach(group=>expanded.add(group.id));renderGroups();
    for(const group of groups){if(seq!==generation)break;if(expanded.has(group.id) && !children.get(group.id)?.items)await loadChildren(group.id);}
  });
  $('sh-collapse-page').addEventListener('click',()=>{groups.forEach(group=>expanded.delete(group.id));renderGroups();});
  $('sh-reload').addEventListener('click',()=>load());
  $('sh-close').addEventListener('click',()=>$('sh-dialog').close());
  function openItemConfirm(button, key) {
    if (itemSubmitting || $('sh-item-dialog').open) return;
    const row = [...children.values()].flatMap(group => group.items || []).find(item => item.key === key);
    if (!row) { toast('记录已更新，请重新展开后操作'); return; }
    const label = row.item_id ? '补刮' : '补入库';
    itemTarget = {key, label}; itemTrigger = button;
    $('sh-item-dialog-title').textContent = '确认' + label;
    $('sh-item-name').textContent = row.name;
    $('sh-item-path').textContent = row.path || '未记录路径';
    $('sh-item-description').textContent = row.item_id
      ? '仅补刮这个条目缺失的资料，保留已有资料和图片。提交后会自动回查结果；资料源未提供的内容仍可能缺失。'
      : '仅通知 Emby 检查这个条目对应的 CMS STRM 路径，提交后会自动回查入库结果。';
    $('sh-item-confirm-error').hidden = true;
    $('sh-item-confirm').textContent = '确认' + label;
    $('sh-item-dialog').showModal();
  }
  [$('sh-item-close'), $('sh-item-back')].forEach(button => button.addEventListener('click', () => {
    if (!itemSubmitting) $('sh-item-dialog').close();
  }));
  $('sh-item-dialog').addEventListener('cancel', e => { if (itemSubmitting) e.preventDefault(); });
  $('sh-item-dialog').addEventListener('close', () => {
    itemTarget = null;
    if (itemTrigger?.isConnected) itemTrigger.focus();
    itemTrigger = null;
  });
  $('sh-item-confirm').addEventListener('click', async () => {
    if (itemSubmitting || !itemTarget) return;
    const target = itemTarget;
    itemSubmitting = busy = true;
    ['sh-item-confirm', 'sh-item-close', 'sh-item-back'].forEach(id => $(id).disabled = true);
    $('sh-item-dialog').setAttribute('aria-busy', 'true');
    $('sh-item-confirm').textContent = '正在提交…';
    $('sh-item-confirm-error').hidden = true;
    try {
      const data = await api('/api/scrape-history/' + encodeURIComponent(target.key) + '/retry', 'POST');
      $('sh-item-dialog').close(); toast(data.message); await load();
    } catch (e) {
      $('sh-item-confirm-error').textContent = (e.message || '提交未完成') + '。若连接中断，可取消后回查状态，再决定是否重试。';
      $('sh-item-confirm-error').hidden = false;
    } finally {
      itemSubmitting = busy = false;
      $('sh-item-dialog').removeAttribute('aria-busy');
      ['sh-item-confirm', 'sh-item-close', 'sh-item-back'].forEach(id => $(id).disabled = false);
      $('sh-item-confirm').textContent = '确认' + target.label;
    }
  });
  $('sh-rows').addEventListener('click',async e=>{
    if(e.target.closest('a.sh-episode-progress'))return;
    const toggle=e.target.closest('[data-group]');
    if(toggle){const id=toggle.dataset.group;if(expanded.has(id)){expanded.delete(id);renderGroups();}else{expanded.add(id);if(children.get(id)?.items)renderGroups();else await loadChildren(id);}return;}
    const child=e.target.closest('button[data-child]');if(child){await loadChildren(child.dataset.child,Number(child.dataset.childPage));return;}
    const retry=e.target.closest('button[data-child-retry]');if(retry){await loadChildren(retry.dataset.childRetry,children.get(retry.dataset.childRetry)?.page || 1);return;}
    const button=e.target.closest('button[data-action]');if(!button || button.disabled || busy)return;
    const {action,key}=button.dataset;
    if(action==='retry'){openItemConfirm(button,key);return;}
    busy=true; button.disabled=true;
    try {
      if(action==='history') {
        const data=await api('/api/scrape-history/'+key);
        $('sh-dialog-title').textContent=data.item.name+' · 处理历史';
        $('sh-dialog-path').textContent=data.item.path;
        $('sh-timeline').innerHTML=data.events.map(x=>`<li><time>${escape(date(x.at))}</time><strong>${escape(x.event)}</strong><p>${escape(x.detail)}</p></li>`).join('') || '<li>尚无处理记录</li>';
        $('sh-dialog').showModal();
      } else {
        const data=await api('/api/scrape-history/'+key+'/'+action,'POST');toast(data.message);await load();
      }
    } catch(e) { toast(e.message || '操作未完成'); }
    finally { busy=false;button.disabled=false; }
  });
  load();
  setInterval(()=>{if(!document.hidden && !loadingList && !busy && !$('sh-dialog').open && !$('sh-bulk-dialog').open && !$('sh-item-dialog').open && !bulkBusy) load();},30000);
})();
