(function () {
  'use strict';

  const states = {
    queued: ['Queued', '排队中'], running: ['Running', '运行中'],
    succeeded: ['Succeeded', '已成功'], failed: ['Failed', '已失败'],
    cancelled: ['Cancelled', '已取消']
  };
  const same = (a, b) => String(a) === String(b);
  const find = (rows, id) => rows.find(row => same(row.id, id));
  const isActive = run => run.status === 'queued' || run.status === 'running';
  const operator = ctx => ctx.identity.role === 'operator';

  function el(tag, className, ...children) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    for (const child of children.flat()) if (child != null) node.append(child);
    return node;
  }
  function button(label, action, variant = 'subtle') {
    const node = el('button', 'btn ' + variant, label);
    node.type = 'button';
    node.addEventListener('click', action);
    return node;
  }
  function link(label, action) {
    const node = button(label, action);
    node.className = 'row-link';
    return node;
  }
  function field(label, control) {
    return el('label', 'field', el('span', '', label), control);
  }
  function select(options, selected) {
    const node = el('select', 'input');
    options.forEach(([value, label]) => {
      const option = el('option', '', label);
      option.value = String(value);
      node.append(option);
    });
    node.value = selected ?? '';
    if (node.selectedIndex < 0 && node.options.length) node.selectedIndex = 0;
    return node;
  }
  function input(type, value, limit) {
    const node = el('input', 'input');
    node.type = type;
    node.value = value ?? '';
    if (limit) node.maxLength = limit;
    return node;
  }
  function badge(label, className) {
    return el('span', 'badge ' + className, label);
  }
  function stateBadge(ctx, status) {
    if (Object.hasOwn(states, status)) return badge(ctx.t(...states[status]), status);
    return badge(typeof status === 'string' && status.trim() ? status : ctx.t('Unknown', '未知'), 'unknown');
  }
  function approvalBadge(ctx, pipeline) {
    return pipeline.approved
      ? badge(ctx.t('Staff approved', '员工可运行'), 'approved')
      : badge(ctx.t('Unapproved', '未获批准'), 'pending');
  }
  function customerName(ctx, id) {
    return find(ctx.data.customers, id)?.name ?? ctx.t('Unavailable', '不可用');
  }
  function pipelineName(ctx, id) {
    return find(ctx.data.pipelines, id)?.name ?? ctx.t('Pipeline ', '管道 ') + String(id);
  }
  function localTime(ctx, value) {
    if (!value) return '—';
    const date = new Date(value);
    if (!Number.isFinite(date.getTime())) return '—';
    return new Intl.DateTimeFormat(ctx.t('en-GB', 'zh-CN'), {
      day: '2-digit', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit',
      hour12: false, timeZone: 'Asia/Kuala_Lumpur'
    }).format(date);
  }
  function scope(ctx, rows) {
    const customer = operator(ctx) ? ctx.customerId : ctx.identity.customerId;
    if (!operator(ctx) && !customer) return [];
    return customer ? rows.filter(row => same(row.customerId, customer)) : rows;
  }
  function table(label, headers, rows) {
    const head = el('tr');
    headers.forEach(title => {
      const cell = el('th', '', title);
      cell.scope = 'col';
      head.append(cell);
    });
    const body = el('tbody');
    for (const row of rows) body.append(el('tr', '', row.map(cell => el('td', '', cell))));
    const grid = el('table', 'data-table', el('thead', '', head), body);
    grid.setAttribute('aria-label', label);
    const wrap = el('div', 'table-wrap', grid);
    wrap.tabIndex = 0;
    wrap.setAttribute('role', 'region');
    wrap.setAttribute('aria-label', label);
    return wrap;
  }
  function details(items) {
    return el('dl', 'detail-grid', items.map(([key, value]) =>
      el('div', '', el('dt', '', key), el('dd', '', value ?? '—'))));
  }
  function feedback() {
    const node = el('p', 'feedback');
    node.setAttribute('role', 'alert');
    node.hidden = true;
    return node;
  }
  function report(node, text) {
    node.hidden = false;
    node.textContent = text;
  }
  function errorMessage(ctx, ex) {
    return ex?.message || ctx.t('The request could not be completed. Try again.', '请求未能完成，请重试。');
  }
  function submitAction(ctx, form, submit, message, fn) {
    form.addEventListener('submit', async event => {
      event.preventDefault();
      if (submit.disabled || !form.reportValidity()) return;
      submit.disabled = true;
      message.hidden = true;
      try { await fn(); }
      catch (ex) { report(message, errorMessage(ctx, ex)); }
      finally { submit.disabled = false; }
    });
  }
  function draftActions(ctx, label, close, variant = 'primary') {
    const submit = el('button', 'btn ' + variant, label);
    submit.type = 'submit';
    return {submit, row: el('div', 'form-actions', button(ctx.t('Cancel', '取消'), close), submit)};
  }
  function editPipeline(ctx, pipe) {
    if (!operator(ctx)) return;
    const t = ctx.t;
    ctx.dialog(pipe ? t('Edit pipeline', '编辑管道') : t('Add pipeline', '添加管道'), (body, close) => {
      const name = input('text', pipe?.name, 160);
      name.required = true;
      const note = el('textarea', 'input');
      note.rows = 3;
      note.maxLength = 800;
      note.value = pipe?.description ?? '';
      const clients = ctx.data.customers.filter(customer => !ctx.customerId || same(customer.id, ctx.customerId));
      const customer = select([['', t('Choose a customer', '选择客户')], ...clients.map(c => [c.id, c.name])],
        pipe?.customerId ?? (ctx.customerId || (clients.length === 1 ? clients[0].id : '')));
      customer.required = true;
      const connection = select([], '');
      function updateConnections(current) {
        const selectedCustomer = pipe?.customerId ?? customer.value;
        const available = (ctx.data.connections ?? []).filter(c => same(c.customerId, selectedCustomer)
          && (c.enabled || same(c.id, pipe?.connectionId)));
        connection.replaceChildren();
        const blank = el('option', '', t('No API connection', '无 API 连接'));
        blank.value = '';
        connection.append(blank);
        for (const c of available) {
          const option = el('option', '', c.name + (c.enabled ? '' : t(' (disabled)', '（已停用）')));
          option.value = String(c.id);
          connection.append(option);
        }
        connection.value = current || '';
        connection.disabled = !selectedCustomer;
      }
      updateConnections(pipe?.connectionId);
      customer.addEventListener('change', () => updateConnections(''));
      const fields = el('div', 'form-grid', field(t('Pipeline name', '管道名称'), name));
      if (pipe) fields.append(details([[t('Customer', '客户'), customerName(ctx, pipe.customerId)]]));
      else fields.append(field(t('Customer', '客户'), customer));
      fields.append(field(t('API connection (optional)', 'API 连接（可选）'), connection),
        field(t('Description (optional)', '描述（可选）'), note));
      const message = feedback();
      const action = draftActions(ctx, pipe ? t('Save changes', '保存更改') : t('Add pipeline', '添加管道'), close);
      const form = el('form', 'stack', fields);
      if (!pipe) form.append(el('p', 'muted', t('New pipelines require approval before staff can run them.', '新管道须经批准后员工才能运行。')));
      form.append(message, action.row);
      body.append(form);
      submitAction(ctx, form, action.submit, message, async () => {
        if (!name.value.trim()) {
          report(message, t('Enter a pipeline name.', '请输入管道名称。')); name.focus(); return;
        }
        const payload = {name:name.value.trim(), description:note.value.trim(), connectionId:connection.value || null};
        if (pipe) await ctx.act('updatePipeline', {...payload, id:pipe.id});
        else await ctx.act('createPipeline', {...payload, customerId:customer.value});
        close();
        ctx.toast(t('Pipeline saved.', '管道已保存。'));
      });
    });
  }
  function confirmApproval(ctx, pipe) {
    if (!operator(ctx)) return;
    const t = ctx.t;
    const approve = !pipe.approved;
    const title = approve ? t('Approve staff access', '批准员工运行') : t('Revoke staff approval', '撤销员工运行权限');
    ctx.dialog(title, (body, close) => {
      const statement = approve
        ? t('Staff assigned to this customer can run this pipeline when its Windows runner is connected.', '连接 Windows 执行机后，属于此客户的员工可直接启动该管道。')
        : t('Staff will no longer be able to start this pipeline.', '员工将无法再启动该管道。');
      const message = feedback();
      const action = draftActions(ctx, approve ? t('Approve', '批准') : t('Revoke approval', '撤销批准'), close, approve ? 'primary' : 'danger');
      const form = el('form', 'stack', details([[t('Pipeline', '管道'), pipe.name], [t('Customer', '客户'), customerName(ctx, pipe.customerId)]]),
        el('p', '', statement), message, action.row);
      body.append(form);
      submitAction(ctx, form, action.submit, message, async () => {
        await ctx.act('setApproval', {id:pipe.id, approved:approve});
        close();
        ctx.toast(t('Staff approval updated.', '已更新员工权限。'));
      });
    });
  }
  function runButton(ctx, pipe, beforeOpen) {
    const t = ctx.t;
    const permissions = pipe.approved && (operator(ctx) || same(pipe.customerId, ctx.identity.customerId));
    const active = ctx.data.runs.some(r => same(r.pipelineId, pipe.id) && same(r.customerId, pipe.customerId) && isActive(r));
    let label = t('Start run', '启动运行');
    if (active) label = t('Run in progress', '正在执行');
    else if (!pipe.approved) label = t('Approval required', '需要批准');
    else if (pipe.connectionEnabled === false) label = t('Connection disabled', '连接已停用');
    else if (pipe.runnerConnected !== true) label = t('Runner offline', '执行机离线');
    const buttonNode = button(label, () => {
      if (beforeOpen) beforeOpen();
      if (operator(ctx)) window.AirpcErp.open(ctx, pipe);
      else confirmRun(ctx, pipe);
    });
    buttonNode.disabled = active || !permissions || pipe.connectionEnabled === false || pipe.runnerConnected !== true;
    return buttonNode;
  }
  function confirmRun(ctx, pipe) {
    if (pipe.runnerConnected !== true || !pipe.approved || pipe.connectionEnabled === false ||
        (!operator(ctx) && !same(ctx.identity.customerId, pipe.customerId))) return;
    const t = ctx.t;
    const title = t('Start pipeline run', '启动管道运行');
    ctx.dialog(title, (body, close) => {
      const message = feedback();
      const action = draftActions(ctx, t('Start run', '启动运行'), close);
      const note = t('The runner will use the saved settings for this pipeline. Track its progress in Run history.', '执行机将使用此管道已保存的设置，进度可在运行记录中查看。');
      const form = el('form', 'stack', details([[t('Pipeline', '管道'), pipe.name], [t('Customer', '客户'), customerName(ctx, pipe.customerId)]]),
        el('p', '', note), message, action.row);
      body.append(form);
      submitAction(ctx, form, action.submit, message, async () => {
        // Retries after an unknown response must refer to the same request, even if the dialog is reopened.
        const pending = ctx.pendingRuns;
        const key = JSON.stringify([ctx.identity.username,pipe.customerId,pipe.id]);
        if (!pending.has(key)) pending.set(key, crypto.randomUUID());
        await ctx.act('startRun', {id:pipe.id, requestId:pending.get(key)});
        pending.delete(key);
        close();
        ctx.toast(t('Run request accepted.', '运行请求已接受。'));
      });
    });
  }
  function pipelineDetails(ctx, pipe) {
    const t = ctx.t;
    ctx.dialog(pipe.name, (body, close) => {
      const fields = [
        [t('Pipeline ID', '管道编号'), String(pipe.id)], [t('Customer', '客户'), customerName(ctx, pipe.customerId)],
        [t('Staff access', '员工权限'), approvalBadge(ctx, pipe)], [t('Description', '描述'), pipe.description || '—']
      ];
      if (operator(ctx)) {
        const connection = pipe.connectionId && find(ctx.data.connections ?? [], pipe.connectionId);
        const value = connection ? connection.name + (connection.enabled ? '' : t(' (disabled)', '（已停用）'))
          : pipe.connectionId ? t('Connection unavailable', '连接不可用') : t('No API connection', '无 API 连接');
        fields.push([t('API connection', 'API 连接'), value]);
      }
      body.append(details(fields));
      const actions = el('div', 'form-actions');
      if (operator(ctx)) {
        actions.append(button(t('ERP setup', 'ERP 设置'), () => { close(); window.AirpcErp.open(ctx, pipe); }, 'primary'),
          button(t('Edit pipeline', '编辑管道'), () => { close(); editPipeline(ctx, pipe); }),
          button(pipe.approved ? t('Revoke approval', '撤销批准') : t('Approve for staff', '批准员工运行'), () => { close(); confirmApproval(ctx, pipe); }));
      }
      actions.append(runButton(ctx, pipe, close));
      body.append(actions);
    });
  }
  function counter() {
    const node = el('span', 'muted');
    node.setAttribute('role', 'status');
    return node;
  }
  function pipelines(ctx) {
    const t = ctx.t;
    const hasCustomer = ctx.data.customers.some(c => !ctx.customerId || same(c.id, ctx.customerId));
    let add;
    if (operator(ctx)) add = hasCustomer
      ? button(t('Add pipeline', '添加管道'), () => editPipeline(ctx), 'primary')
      : button(t('Set up a customer', '设置客户'), () => ctx.navigate('customers'), 'primary');
    const host = ctx.page(t('Pipelines', '数据管道'), operator(ctx)
      ? t('Configure ERP tables, sync settings and staff access for each pipeline.', '配置每条管道的 ERP 表、同步设置和员工权限。')
      : t('Run the pipelines approved for your workspace.', '运行已为您所在工作区批准的管道。'), add);
    const catalogue = scope(ctx, ctx.data.pipelines).filter(p => operator(ctx) || p.approved);
    const query = input('search', ctx.view.search);
    query.placeholder = t('Search pipelines', '搜索管道');
    const filters = el('div', 'toolbar', field(t('Search', '搜索'), query));
    const approval = select([['', t('All approvals', '全部权限')], ['yes', t('Staff approved', '员工可运行')], ['no', t('Unapproved', '未获批准')]], ctx.view.approval);
    if (operator(ctx)) filters.append(field(t('Staff access', '员工权限'), approval));
    const results = el('div'), count = counter();
    filters.append(count);
    function paint() {
      const term = query.value.toLocaleLowerCase().trim();
      const rows = catalogue.filter(p => (!operator(ctx) || !approval.value || p.approved === (approval.value === 'yes'))
        && [p.name, p.description, customerName(ctx, p.customerId)].join(' ').toLocaleLowerCase().includes(term));
      count.textContent = t(rows.length === 1 ? '1 pipeline' : rows.length + ' pipelines', rows.length + ' 条管道');
      if (!rows.length) {
        let text = t('No pipelines match these filters.', '没有符合筛选条件的管道。');
        if (!catalogue.length) text = operator(ctx) ? t('No pipelines in this workspace yet.', '此工作区尚无管道。')
          : t('No approved pipelines are available in your workspace.', '您的工作区暂无获批管道。');
        results.replaceChildren(el('div', 'empty', text)); return;
      }
      results.replaceChildren(table(t('Pipeline catalogue', '管道目录'), [
        t('Pipeline', '管道'), t('Customer', '客户'), t('Staff access', '员工权限'),
        ...(operator(ctx) ? [t('Configuration', '设置')] : []), t('Run', '运行')
      ], rows.map(pipe => [
        link(pipe.name, () => pipelineDetails(ctx, pipe)), customerName(ctx, pipe.customerId), approvalBadge(ctx, pipe),
        ...(operator(ctx) ? [button(t('ERP setup', 'ERP 设置'), () => window.AirpcErp.open(ctx, pipe))] : []), runButton(ctx, pipe)
      ])));
    }
    query.addEventListener('input', () => { ctx.view.search = query.value; paint(); });
    approval.addEventListener('change', () => { ctx.view.approval = approval.value; paint(); });
    host.append(el('section', 'panel', filters, results));
    paint();
  }
  function runDetails(ctx, run) {
    const t = ctx.t;
    ctx.dialog(t('Run details', '运行详情') + ' · ' + run.id, (body, close) => {
      body.append(details([
        [t('Pipeline', '管道'), pipelineName(ctx, run.pipelineId)], [t('Customer', '客户'), customerName(ctx, run.customerId)],
        [t('Requested by', '请求人'), run.actor || '—'], [t('Status', '状态'), stateBadge(ctx, run.status)],
        [t('Requested (MYT)', '请求时间（马来西亚时间）'), localTime(ctx, run.requestedAt)],
        [t('Started (MYT)', '开始时间（马来西亚时间）'), localTime(ctx, run.startedAt)],
        [t('Finished (MYT)', '结束时间（马来西亚时间）'), localTime(ctx, run.finishedAt)],
        [t('Result message', '结果消息'), run.message || '—']
      ]), el('div', 'form-actions', button(t('Close', '关闭'), close)));
    });
  }
  function historyFor(ctx, pipe) {
    const t = ctx.t;
    const records = scope(ctx, ctx.data.runs)
      .filter(run => same(run.customerId, pipe.customerId) && same(run.pipelineId, pipe.id))
      .sort((a,b) => (Date.parse(b.requestedAt) || 0) - (Date.parse(a.requestedAt) || 0));
    const label = t('Run history', '运行记录');
    const history = records.length ? table(label, [t('Run ID','运行编号'),t('Requested (MYT)','请求时间（MYT）'),t('Status','状态')],
      records.map(run => [link(String(run.id),()=>runDetails(ctx,run)),localTime(ctx,run.requestedAt),stateBadge(ctx,run.status)])) :
      el('p','muted',t('No runs recorded for this pipeline.', '此管道尚无运行记录。'));
    return el('details','erp-pipeline-history',el('summary','',label),history);
  }
  function history(ctx) {
    const t = ctx.t;
    const refresh = button(t('Refresh', '刷新'), async () => {
      refresh.disabled = true;
      try { await ctx.refresh(); }
      catch (ex) { ctx.toast(errorMessage(ctx, ex)); }
      finally { refresh.disabled = false; }
    });
    const host = ctx.page(t('Run history', '运行记录'), t('Inspect run outcomes and timing in Malaysia time (MYT).', '按马来西亚时间（MYT）查看运行结果和时间。'), refresh);
    const items = scope(ctx, ctx.data.runs).slice().sort((a,b) => (Date.parse(b.requestedAt) || 0) - (Date.parse(a.requestedAt) || 0));
    const options = scope(ctx, ctx.data.pipelines).filter(p => operator(ctx) || p.approved || items.some(r => same(r.pipelineId, p.id)));
    const pipeSelect = select([['',t('All pipelines','全部管道')], ...options.map(p => [p.id,p.name])], ctx.view.pipeline);
    const legacyStates = [...new Set(items.map(run => run.status).filter(status =>
      typeof status === 'string' && status.trim() && !Object.hasOwn(states, status)))].sort();
    const statusSelect = select([['',t('All statuses','全部状态')], ...Object.entries(states).map(([key, labels]) => [key,t(...labels)]),
      ...legacyStates.map(status => [status,status])], ctx.view.status);
    const search = input('search', ctx.view.search);
    search.placeholder = t('Run ID or requester', '运行编号或请求人');
    const filters = el('div', 'toolbar', field(t('Search', '搜索'), search), field(t('Pipeline', '管道'), pipeSelect), field(t('Status', '状态'), statusSelect));
    const results = el('div'), count = counter();
    filters.append(count);
    function paint() {
      const term = search.value.trim().toLocaleLowerCase();
      const rows = items.filter(r => (!pipeSelect.value || same(r.pipelineId, pipeSelect.value)) && (!statusSelect.value || r.status === statusSelect.value)
        && [r.id, r.actor].join(' ').toLocaleLowerCase().includes(term));
      count.textContent = t(rows.length === 1 ? '1 run' : rows.length + ' runs', rows.length + ' 条记录');
      if (!rows.length) {
        results.replaceChildren(el('div', 'empty', items.length ? t('No runs match these filters.', '没有符合筛选条件的记录。')
          : t('No runs have been recorded in this workspace.', '此工作区尚无运行记录。'))); return;
      }
      results.replaceChildren(table(t('Pipeline run history', '管道运行记录'), [
        t('Run ID', '运行编号'), t('Pipeline', '管道'), t('Customer', '客户'), t('Requested (MYT)', '请求时间（MYT）'), t('Requested by', '请求人'), t('Status', '状态')
      ], rows.map(run => [link(String(run.id), () => runDetails(ctx, run)), pipelineName(ctx, run.pipelineId), customerName(ctx, run.customerId),
        localTime(ctx, run.requestedAt), run.actor || '—', stateBadge(ctx, run.status)])));
    }
    pipeSelect.addEventListener('change', () => { ctx.view.pipeline = pipeSelect.value; paint(); });
    statusSelect.addEventListener('change', () => { ctx.view.status = statusSelect.value; paint(); });
    search.addEventListener('input', () => { ctx.view.search = search.value; paint(); });
    host.append(el('section', 'panel', filters, results));
    paint();
  }
  window.AirpcJobs = {pipelines, history, historyFor};
})();
