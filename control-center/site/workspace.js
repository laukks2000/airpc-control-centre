/* The shell and screens use one workspace adapter. Authentication is provided separately. */
(() => {
  'use strict';
  let session = null;
  let toastTimer;
  let sessionSerial = 0;
  const appRoot = () => document.getElementById('airpc-app');
  const pages = {
    overview: ['Overview', '概览'], customers: ['Customers', '客户'], connections: ['API connections', 'API 连接'],
    staff: ['Staff access', '员工权限'], pipelines: ['Pipelines', '数据管道'], history: ['Run history', '运行记录']
  };
  const icons = {
    overview: ['M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z'],
    customers: ['M3 21h18 M5 21V6l9-3v18 M14 9h5v12 M8 8v1 M11 7v1 M8 12v1 M11 11v1 M8 16v1 M11 15v1'],
    connections: ['M9 14l6-6 M8 9l-3 3a4 4 0 0 0 6 6l3-3 M10 7l3-3a4 4 0 0 1 6 6l-3 3'],
    staff: ['M3 20v-2c0-3 3-5 7-5s7 2 7 5v2 M16 4a4 4 0 0 1 0 7 M19 14c2 1 3 2 3 5', 'M14 7a4 4 0 1 1-8 0 4 4 0 1 1 8 0'],
    pipelines: ['M3 4h6v6H3z M15 14h6v6h-6z M6 10v5c0 1.7 1.3 3 3 3h6 M9 7h6c1.7 0 3 1.3 3 3v4'],
    history: ['M3 10a9 9 0 1 1 1 7 M3 4v6h6 M12 7v5l4 2'],
    light: ['M12 1v2 M12 21v2 M1 12h2 M21 12h2 M4 4l2 2 M18 18l2 2 M4 20l2-2 M18 6l2-2', 'M17 12a5 5 0 1 1-10 0 5 5 0 1 1 10 0'],
    dark: ['M20 15A8 8 0 0 1 9 4a9 9 0 1 0 11 11z'],
    logout: ['M10 4H4v16h6 M10 12h11 M17 8l4 4-4 4'],
    arrow: ['M5 12h14 M13 6l6 6-6 6'], chevron: ['M9 5l7 7-7 7'],
    menu: ['M3 6h18 M3 12h18 M3 18h18'], close: ['M5 5l14 14 M19 5L5 19']
  };
  function el(tag, attrs = {}, ...children) {
    const n = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v == null || v === false) continue;
      if (k.startsWith('on') && typeof v === 'function') n.addEventListener(k.slice(2).toLowerCase(), v);
      else if (k === 'className' || k === 'class') n.className = v;
      else n.setAttribute(k, v === true ? '' : String(v));
    }
    children.flat(Infinity).forEach(c => { if (c != null && c !== false) n.append(c instanceof Node ? c : String(c)); });
    return n;
  }
  function icon(name) {
    const ns = 'http://www.w3.org/2000/svg'; const svg = document.createElementNS(ns,'svg');
    for (const [k,v] of Object.entries({viewBox:'0 0 24 24',width:19,height:19,fill:'none',stroke:'currentColor','stroke-width':1.65,'stroke-linecap':'round','stroke-linejoin':'round','aria-hidden':'true'})) svg.setAttribute(k,v);
    for (const d of icons[name] || []) {const p=document.createElementNS(ns,'path'); p.setAttribute('d',d); svg.append(p);}
    return svg;
  }
  function preference(name,value) { try { if (value!==undefined) localStorage.setItem('airpc.'+name,value); else return localStorage.getItem('airpc.'+name); } catch { /* The browser may restrict preference storage. */ } }
  const t = (en,zh) => session?.lang === 'zh' ? zh : en;
  const allowed = () => session.identity.role === 'operator' ? Object.keys(pages) : ['overview','pipelines','history'];
  const statusWords = {queued:['Queued','排队中'],running:['Running','运行中'],succeeded:['Succeeded','成功'],failed:['Failed','失败'],cancelled:['Cancelled','已取消']};
  const route = () => {const p=location.hash.replace(/^#\/?/,''); return allowed().includes(p) ? p : 'overview';};
  function navigate(p) {if (!session || !allowed().includes(p)) return; toggleMenu(false); if(route() !== p) location.hash='/'+p; else draw();}
  function toggleMenu(show) {
    const root=appRoot(); root.classList.toggle('menu-open', show);
    root.querySelector('.ws-menu')?.setAttribute('aria-expanded', String(show));
    if(show) root.querySelector('.ws-nav-item[aria-current="page"]')?.focus();
  }
  function toast(text) {
    if(!session) return;
    let n=document.getElementById('ws-toast');
    if (!n) {n=el('div',{id:'ws-toast',role:'status','aria-live':'polite'}); appRoot().append(n);}
    n.hidden=false; n.textContent=text; clearTimeout(toastTimer); toastTimer=setTimeout(()=>{n.hidden=true;},5200);
  }
  function dialog(title,build) {
    const trigger=document.activeElement;
    const box=el('dialog',{class:'ws-dialog','aria-label':title});
    const body=el('div',{class:'ws-dialog-body'});
    const close=()=>{if(box.open) box.close();};
    box.append(el('div',{class:'ws-dialog-head'},el('h2',{},title),el('button',{type:'button',class:'btn subtle','aria-label':t('Close','关闭'),onClick:close},icon('close'))),body);
    appRoot().append(box);
    box.addEventListener('close',()=>{box.remove(); if(trigger?.isConnected)trigger.focus(); else document.querySelector('#ws-content h1')?.focus();},{once:true});
    build(body,close); box.showModal();
  }
  function page(title,description,action) {
    const root=document.getElementById('ws-content');
    const head=el('div',{class:'page-head'},el('div',{class:'page-intro'},el('h1',{tabindex:'-1'},title),description?el('p',{},description):null),action?el('div',{class:'page-actions'},action):null);
    const body=el('div',{class:'page-body'}); root.replaceChildren(head,body); return body;
  }
  function dateText(v,options) {
    if(!v || Number.isNaN(Date.parse(v))) return '—';
    return new Intl.DateTimeFormat(session.lang === 'zh'?'zh-CN':'en-GB',options).format(new Date(v));
  }
  function overview(ctx) {
    const op=ctx.identity.role==='operator'; const selected=ctx.customerId;
    const inScope=x=>!selected || String(x.customerId)===String(selected);
    const pipelines=ctx.data.pipelines.filter(inScope), conns=ctx.data.connections.filter(inScope);
    const customers=ctx.data.customers.filter(c=>!selected||String(c.id)===String(selected));
    const runs=ctx.data.runs.filter(inScope).sort((a,b)=>String(b.requestedAt).localeCompare(String(a.requestedAt)));
    const active=runs.filter(r=>r.status==='running'||r.status==='queued');
    const body=page(t('Workspace overview','工作区概览'),
      selected ? customers[0]?.name || t('Selected customer','所选客户') : t('API connections, pipeline approvals and recent runs across your workspaces.','查看各工作区的 API 连接、管道审批及近期运行情况。'));
    const stat=(title,value,note,which)=>el('button',{type:'button',class:'stat-card',onClick:()=>navigate(which)},el('span',{class:'stat-label'},title,icon(which)),el('strong',{class:'stat-value'},value),el('span',{class:'stat-note'},note));
    const approved=pipelines.filter(p=>p.approved).length;
    body.append(el('div',{class:'stats-grid'},op ? stat(t('Customers','客户'),customers.length,t('Customer workspaces','客户工作区'),'customers') : null,
      op ? stat(t('API connections','API 连接'),conns.length,t('Enabled','已启用')+' · '+conns.filter(c=>c.enabled).length,'connections') : null,
      stat(t('Pipelines','数据管道'),pipelines.length,t('Approved for staff','已批准员工运行')+' · '+approved,'pipelines'),
      stat(t('Active runs','当前任务'),active.length,t('Queued or running','排队中或运行中'),'history')));
    const chart=el('section',{class:'overview-card'}), act=el('section',{class:'overview-card'});
    chart.append(el('div',{class:'overview-head'},el('h2',{},t('Run activity','运行活动')),el('span',{class:'muted'},t('Last 7 days','最近七天'))));
    const days=Array.from({length:7},(_,i)=>{const d=new Date();d.setHours(0,0,0,0);d.setDate(d.getDate()-6+i);const end=new Date(d);end.setDate(end.getDate()+1);return {d,n:runs.filter(r=>Date.parse(r.requestedAt)>=+d&&Date.parse(r.requestedAt)<+end).length};});
    const max=Math.max(1,...days.map(x=>x.n));
    const bars=el('div',{class:'ws-chart',role:'img','aria-label':days.map(x=>dateText(x.d.toISOString(),{month:'short',day:'numeric'})+' '+x.n).join(', ')});
    days.forEach(({d,n})=>{const column=el('div',{class:'ws-chart-column'},el('small',{},n));const bar=el('span',{class:'ws-chart-bar'});bar.style.height=Math.max(2,n/max*88)+'px';column.append(bar,el('small',{},dateText(d.toISOString(),{weekday:'short'})));bars.append(column);});
    chart.append(days.some(day=>day.n>0) ? bars : el('p',{class:'empty'},t('No runs in the last seven days.','最近七天尚无运行记录。')));
    act.append(el('div',{class:'overview-head'},el('h2',{},t('Recent runs','最近运行')),el('button',{type:'button',class:'row-link',onClick:()=>navigate('history')},t('View history','查看运行记录'),icon('arrow'))));
    const activity=el('div',{class:'activity-list'});
    for(const r of runs.slice(0,4)){
      const p=pipelines.find(x=>x.id===r.pipelineId);
      activity.append(el('div',{class:'activity-row'},el('div',{},el('strong',{},p?.name||t('Pipeline','数据管道')),el('small',{class:'muted'},dateText(r.requestedAt,{month:'short',day:'numeric',hour:'2-digit',minute:'2-digit',hour12:false,timeZone:'Asia/Kuala_Lumpur'}))),el('span',{class:'badge '+(Object.hasOwn(statusWords,r.status)?r.status:'')},t(...(Object.hasOwn(statusWords,r.status)?statusWords[r.status]:[r.status,r.status])))));
    }
    if(!runs.length) activity.append(el('p',{class:'empty'},t('No runs recorded in this workspace.','此工作区尚无运行记录。')));
    act.append(activity);body.append(el('div',{class:'overview-grid'},chart,act));
  }
  function currentCtx(p) {
    const owner=session;
    return {root:document.getElementById('ws-content'),data:session.data,identity:session.identity,
      expireSession:()=>{if(owner===session)owner.onExpired();},
      view:session.views[p] ||= {},pendingRuns:session.pendingRuns,customerId:session.customerId,t,el,page,dialog,act,refresh,toast,navigate};
  }
  function paintMain(){
    if(!session)return;const p=route();
    if(session.failure){
      const body=page(t('Workspace unavailable','工作区暂时无法使用'),session.failure);
      body.append(el('button',{class:'btn primary',type:'button',onClick:()=>refresh().catch(()=>{})},t('Retry','重试'))); return;
    }
    if(!session.data){page(t('Loading workspace…','正在加载工作区…'),'');return;}
    const ctx=currentCtx(p);
    if(p==='overview') overview(ctx);
    else if(p==='connections') window.AirpcConnections.connections(ctx);
    else if(p==='customers'||p==='staff') window.AirpcDirectory[p](ctx);
    else window.AirpcJobs[p](ctx);
  }
  function selectScope(value){session.customerId=value; session.views={}; draw();}
  function draw(){
    if(!session)return;
    const root=appRoot(), p=route(), active=session;
    const oldLayout=root.querySelector('.ws-layout');
    const rail=el('aside',{class:'ws-sidebar',id:'ws-sidebar','aria-label':t('Workspace navigation','工作区导航')});
    const brand=el('div',{class:'ws-brand'},el('span',{class:'ws-mark','aria-hidden':'true'},el('i'),el('i'),el('i')),el('div',{class:'ws-brand-copy'},el('strong',{},'AIRPC'),el('small',{},t('Control Centre','控制中心'))));
    const nav=el('nav',{class:'ws-nav','aria-label':t('Workspace','工作区')},el('span',{class:'ws-nav-label'},t('Workspace','工作区')));
    for(const k of allowed())nav.append(el('a',{class:'ws-nav-item',href:'#/'+k,'aria-current':k===p?'page':null,onClick:e=>{e.preventDefault(); navigate(k);}},icon(k),el('span',{},t(...pages[k]))));
    const foot=el('div',{class:'ws-foot'},el('div',{class:'ws-identity'},el('span',{class:'ws-avatar','aria-hidden':'true'},session.identity.username.slice(0,2).toUpperCase()),el('div',{},el('strong',{},session.identity.username),el('small',{},session.identity.role==='operator'?t('Platform operator','平台运营管理员'):t('Customer staff','客户员工')))));
    foot.append(el('button',{type:'button',class:'ws-nav-item',onClick:async e=>{const b=e.currentTarget;b.disabled=true;try{await active.onSignOut();}catch(err){if(active===session){toast(err.message||t('Unable to sign out. Try again.','无法退出，请重试。')); b.disabled=false;}}}},icon('logout'),t('Sign out','退出登录')));
    rail.append(brand,nav,foot);
    const top=el('div',{class:'ws-topbar'},el('button',{class:'ws-menu',type:'button','aria-controls':'ws-sidebar','aria-expanded':'false','aria-label':t('Open navigation','打开导航'),onClick:()=>toggleMenu(true)},icon('menu')),
      el('div',{class:'ws-crumb'},t('Workspace','工作区'),icon('chevron'),el('strong',{},t(...pages[p]))));
    const actions=el('div',{class:'ws-top-actions'});
    if(session.data && session.identity.role==='operator'){
      const scope=el('select',{class:'ws-customer','aria-label':t('Customer workspace','客户工作区'),onChange:e=>selectScope(e.target.value)},el('option',{value:''},t('All customers','所有客户')));
      for(const c of session.data.customers)scope.append(el('option',{value:c.id},c.name));scope.value=session.customerId;actions.append(scope);
    }
    const langButton=el('button',{type:'button',class:'btn subtle',onClick:()=>{session.lang=session.lang==='en'?'zh':'en';preference('language',session.lang);draw();}},session.lang==='en'?'中文':'English');
    const themeButton=el('button',{type:'button',class:'btn subtle','aria-label':session.theme==='dark'?t('Light mode','浅色模式'):t('Dark mode','深色模式'),onClick:()=>{session.theme=session.theme==='dark'?'light':'dark';preference('theme',session.theme);draw();}},icon(session.theme==='dark'?'light':'dark'));
    actions.append(el('div',{class:'ws-utilities'},langButton,themeButton));top.append(actions);
    const main=el('div',{class:'ws-main'},top);
    const content=el('div',{id:'ws-content',class:'ws-content',role:'main',tabindex:'-1'}); main.append(content);
    const layout=el('div',{class:'ws-layout'},rail,el('button',{type:'button',class:'ws-overlay',tabindex:'-1','aria-label':t('Close navigation','关闭导航'),onClick:()=>toggleMenu(false)}),main);
    if(oldLayout)oldLayout.replaceWith(layout);else root.prepend(layout);
    document.documentElement.lang=session.lang==='zh'?'zh-Hans':'en'; document.documentElement.dataset.theme=session.theme;
    document.title=t(...pages[p])+' · AIRPC'; paintMain();
  }
  async function refresh(){
    const s=session;if(!s)return;const seq=++s.loadSeq;
    try{const data=await s.adapter.load();if(s!==session||s.loadSeq!==seq)return;
      s.data=data;s.failure='';if(s.customerId&&!data.customers.some(c=>c.id===s.customerId))s.customerId='';draw();
    }catch(err){if(s!==session||s.loadSeq!==seq)return;if(err.status===401){s.onExpired();return;}
      s.data=null;s.failure=err.message||t('Workspace data could not be loaded.','无法加载工作区数据。');draw();throw err;}
  }
  async function act(name,payload){
    const s=session;
    if(!s)throw new Error('Session expired.');
    let result;try{result=await s.adapter.mutate(name,payload);}catch(err){if(s===session&&err.status===401)s.onExpired();throw err;}
    if(s===session){try{await refresh();}catch{/* The committed write succeeded. The retry control reloads the view. */}}
    return result;
  }
  function close(){
    if(!session)return;session=null;clearTimeout(toastTimer);
    const root=appRoot();for(const d of root.querySelectorAll('dialog[open]'))d.close();
    root.replaceChildren();root.hidden=true;root.classList.remove('menu-open');
  }
  function open({identity,onSignOut,onExpired}){
    if(!identity||!['operator','staff'].includes(identity.role))throw new Error('Unsupported role.');
    close();
    const theme=preference('theme');
    session={id:++sessionSerial,identity,onSignOut,onExpired:onExpired||(()=>close()),data:null,loadSeq:0,views:{},pendingRuns:new Map(),customerId:'',failure:'',
      lang:preference('language')==='zh'?'zh':'en',theme:['dark','light'].includes(theme)?theme:matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light',
      adapter:window.AirpcData.create({identity})};
    appRoot().hidden=false;draw();return refresh().catch(()=>{});
  }
  window.addEventListener('hashchange',()=>{if(session){toggleMenu(false);draw();document.querySelector('#ws-content h1')?.focus();}});
  document.addEventListener('keydown',e=>{if(e.key==='Escape'&&appRoot()?.classList.contains('menu-open')){toggleMenu(false);appRoot().querySelector('.ws-menu')?.focus();}});
  window.AirpcWorkspace={open,close};
})();
