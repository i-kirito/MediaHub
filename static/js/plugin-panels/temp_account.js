    let tempAccountData = { accounts: [], templateUsers: [], routes: [] };
    let showTempPasswords = false;
    let tempAccountCreating = false;

    function openTempAccountPanel() {
        const modal = document.getElementById('temp-account-panel-modal');
        const content = document.getElementById('temp-account-panel-content');
        modal.classList.remove('hidden'); modal.classList.add('flex');
        setTimeout(() => { modal.classList.remove('opacity-0'); content.classList.remove('scale-95'); }, 10);
        tempAccountLoadData();
    }

    function closeTempAccountPanel() {
        const modal = document.getElementById('temp-account-panel-modal');
        const content = document.getElementById('temp-account-panel-content');
        modal.classList.add('opacity-0'); content.classList.add('scale-95');
        setTimeout(() => { modal.classList.add('hidden'); modal.classList.remove('flex'); }, 300);
    }

    async function tempAccountLoadData() {
        try {
            const accountsUrl = showTempPasswords
                ? '/api/plugins/temp_account/accounts?reveal=true'
                : '/api/plugins/temp_account/accounts';
            const [accountsRes, usersRes, routesRes] = await Promise.all([
                fetch(accountsUrl),
                fetch('/api/plugins/temp_account/template_users'),
                fetch('/api/plugins/temp_account/routes')
            ]);
            const accountsData = await accountsRes.json();
            const usersData = await usersRes.json();
            const routesData = await routesRes.json();

            if (accountsData.status === 'success') tempAccountData.accounts = accountsData.data;
            if (usersData.status === 'success') tempAccountData.templateUsers = usersData.data;
            if (routesData.status === 'success') tempAccountData.routes = routesData.data;

            tempAccountRenderList();
            tempAccountRenderOptions();
        } catch (e) {
            console.error('加载临时账号数据失败:', e);
        }
    }

    function tempAccountToggleShowPassword() {
        showTempPasswords = !showTempPasswords;
        const btn = document.getElementById('temp-account-eye-btn');
        if (btn) {
            btn.querySelector('i').className = showTempPasswords ? 'fa-solid fa-eye-slash' : 'fa-solid fa-eye';
            btn.title = showTempPasswords ? '隐藏密码' : '显示密码';
        }
        tempAccountLoadData();
    }

    // 临时账号状态
    let tempAccountRouteMode = 'block';
    let tempAccountNotifyTg = true;
    let tempAccountNotifyWecom = false;
    let tempAccountAutoUpdateEnabled = true;

    function tempAccountRenderOptions() {
        // 渲染模板用户选项
        const userSelect = document.getElementById('temp-account-template-user');
        if (userSelect) {
            userSelect.innerHTML = '<option value="">不使用模板</option>' +
                tempAccountData.templateUsers.map(u => `<option value="${u.id}">${escapeHtml(u.name)}</option>`).join('');
        }

        // 渲染线路勾选框列表
        const routesList = document.getElementById('temp-account-routes-list');
        if (routesList && tempAccountData.routes) {
            if (tempAccountData.routes.length === 0) {
                routesList.innerHTML = '<span class="text-[10px] text-gray-400 col-span-full text-center py-2">暂无可选线路</span>';
            } else {
                routesList.innerHTML = tempAccountData.routes.map(r => `
                    <label class="flex items-center gap-2 p-2 rounded-lg border border-gray-100 dark:border-white/5 cursor-pointer hover:bg-violet-50 dark:hover:bg-violet-500/10 text-[11px] transition-all">
                        <input type="checkbox" value="${escapeHtml(r.name)}" class="temp-account-route-checkbox w-4 h-4 rounded text-violet-500 focus:ring-violet-500">
                        <span class="text-gray-700 dark:text-gray-300 font-medium">${escapeHtml(r.name)}</span>
                    </label>
                `).join('');
            }
        }
    }

    function tempAccountSetRouteMode(mode) {
        tempAccountRouteMode = mode;
        const blockBtn = document.getElementById('temp-account-route-btn-block');
        const allowBtn = document.getElementById('temp-account-route-btn-allow');
        const desc = document.getElementById('temp-account-route-mode-desc');

        if (mode === 'block') {
            blockBtn.className = 'px-3 py-1.5 text-[11px] font-bold rounded-lg transition-all bg-violet-100 dark:bg-violet-500/20 text-violet-600 dark:text-violet-400 border border-violet-200 dark:border-violet-500/30';
            allowBtn.className = 'px-3 py-1.5 text-[11px] font-bold rounded-lg transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700';
            desc.textContent = '选择要屏蔽的线路';
        } else {
            allowBtn.className = 'px-3 py-1.5 text-[11px] font-bold rounded-lg transition-all bg-violet-100 dark:bg-violet-500/20 text-violet-600 dark:text-violet-400 border border-violet-200 dark:border-violet-500/30';
            blockBtn.className = 'px-3 py-1.5 text-[11px] font-bold rounded-lg transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700';
            desc.textContent = '选择用户专享可见的线路';
        }
    }

    function tempAccountToggleNotify(type) {
        if (type === 'tg') {
            tempAccountNotifyTg = !tempAccountNotifyTg;
            const btn = document.getElementById('temp-account-notify-tg-btn');
            if (tempAccountNotifyTg) {
                btn.className = 'flex items-center gap-1.5 px-3 py-2 rounded-xl text-[11px] font-bold transition-all bg-blue-100 dark:bg-blue-500/20 text-blue-600 dark:text-blue-400 border border-blue-200 dark:border-blue-500/30';
            } else {
                btn.className = 'flex items-center gap-1.5 px-3 py-2 rounded-xl text-[11px] font-bold transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700';
            }
        } else {
            tempAccountNotifyWecom = !tempAccountNotifyWecom;
            const btn = document.getElementById('temp-account-notify-wecom-btn');
            if (tempAccountNotifyWecom) {
                btn.className = 'flex items-center gap-1.5 px-3 py-2 rounded-xl text-[11px] font-bold transition-all bg-green-100 dark:bg-green-500/20 text-green-600 dark:text-green-400 border border-green-200 dark:border-green-500/30';
            } else {
                btn.className = 'flex items-center gap-1.5 px-3 py-2 rounded-xl text-[11px] font-bold transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700';
            }
        }
    }

    function tempAccountToggleAutoUpdate() {
        tempAccountAutoUpdateEnabled = !tempAccountAutoUpdateEnabled;
        const btn = document.getElementById('temp-account-auto-update-btn');
        if (tempAccountAutoUpdateEnabled) {
            btn.className = 'flex items-center gap-2 px-3 py-2.5 rounded-xl text-[11px] font-bold transition-all bg-emerald-100 dark:bg-emerald-500/20 text-emerald-600 dark:text-emerald-400 border border-emerald-200 dark:border-emerald-500/30 w-full justify-center';
            btn.innerHTML = '<i class="fa-solid fa-check"></i><span>已开启</span>';
        } else {
            btn.className = 'flex items-center gap-2 px-3 py-2.5 rounded-xl text-[11px] font-bold transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700 w-full justify-center';
            btn.innerHTML = '<i class="fa-solid fa-xmark"></i><span>已关闭</span>';
        }
    }

    function tempAccountFormatExpires(expiresAt) {
        if (!expiresAt) return null;
        const exp = new Date(expiresAt);
        const now = new Date();
        const diff = exp - now;
        if (diff <= 0) return { text: '已过期', cls: 'text-red-500' };
        const h = Math.floor(diff / 3600000);
        const m = Math.floor((diff % 3600000) / 60000);
        if (h >= 24) {
            const d = Math.floor(h / 24);
            return { text: d + '天后过期', cls: 'text-amber-500' };
        }
        return { text: h + 'h' + m + 'm后过期', cls: h < 1 ? 'text-red-500' : 'text-amber-500' };
    }

    function tempAccountRenderList() {
        const container = document.getElementById('temp-account-list');
        if (!container) return;

        if (tempAccountData.accounts.length === 0) {
            container.innerHTML = '<div class="col-span-full text-center py-12 text-gray-400"><i class="fa-solid fa-user-clock text-4xl mb-3 block opacity-50"></i><p class="text-[13px]">暂无临时账号</p></div>';
            return;
        }

        container.innerHTML = tempAccountData.accounts.map(a => `
            <div class="bg-white dark:bg-black/20 rounded-xl p-4 border border-gray-100 dark:border-white/5 hover:shadow-lg hover:border-violet-200 dark:hover:border-violet-500/30 transition-all">
                <div class="flex items-center justify-between mb-3">
                    <div class="font-bold text-gray-800 dark:text-white text-[13px] flex items-center gap-2">
                        <i class="fa-solid fa-user text-violet-500 text-[11px]"></i>
                        ${escapeHtml(a.username)}
                    </div>
                    <span class="text-[10px] px-2 py-1 rounded-full font-bold ${a.enabled ? 'bg-emerald-100 text-emerald-600 dark:bg-emerald-500/20 dark:text-emerald-400' : 'bg-gray-100 text-gray-500 dark:bg-gray-700 dark:text-gray-400'}">${a.enabled ? '启用' : '禁用'}</span>
                </div>
                <div class="bg-gray-50 dark:bg-black/30 rounded-lg px-3 py-2 mb-3 flex items-center justify-between">
                    <div class="flex items-center gap-2">
                        <i class="fa-solid fa-key text-gray-400 text-[10px]"></i>
                        <span class="font-mono text-[12px] text-gray-700 dark:text-gray-300">${escapeHtml(a.current_password)}</span>
                    </div>
                    <button data-pw="${escapeHtml(a.current_password)}" onclick="navigator.clipboard.writeText(this.dataset.pw).then(() => tempAccountShowNotify('success', '已复制', this.dataset.pw))" class="text-gray-400 hover:text-violet-500 transition-colors"><i class="fa-solid fa-copy text-[11px]"></i></button>
                </div>
                <div class="space-y-1 mb-3">
                    <div class="flex items-center gap-2 text-[11px] text-gray-500">
                        <i class="fa-solid fa-note-sticky text-[9px]"></i>
                        <span>${escapeHtml(a.remark || '临时账号')}</span>
                    </div>
                    <div class="flex items-center gap-2 text-[11px]">
                        <i class="fa-solid fa-key text-[9px] text-gray-400"></i>
                        <span class="px-1.5 py-0.5 rounded text-[10px] font-bold ${a.password_chars === 'numeric' ? 'bg-amber-100 text-amber-600 dark:bg-amber-500/20 dark:text-amber-400' : a.password_chars === 'full' ? 'bg-violet-100 text-violet-600 dark:bg-violet-500/20 dark:text-violet-400' : a.password_chars === 'alphanumeric' ? 'bg-green-100 text-green-600 dark:bg-green-500/20 dark:text-green-400' : 'bg-gray-100 text-gray-500 dark:bg-gray-700 dark:text-gray-400'}">${a.password_chars === 'numeric' ? '纯数字' : a.password_chars === 'full' ? '完整' : a.password_chars === 'alphanumeric' ? '字母+数字' : '默认'}</span>
                    </div>
                    <div class="flex items-center gap-2 text-[11px] text-gray-500">
                        <i class="fa-solid fa-clock text-[9px]"></i>
                        <span>下次更新: ${a.next_password_update ? new Date(a.next_password_update).toLocaleString('zh-CN') : '-'}</span>
                    </div>
                    ${a.expires_at ? (() => { const ex = tempAccountFormatExpires(a.expires_at); return ex ? `<div class="flex items-center gap-2 text-[11px] ${ex.cls}"><i class="fa-solid fa-clock text-[9px]"></i><span>${ex.text}</span></div>` : ''; })() : ''}
                    <div class="flex items-center gap-2 text-[11px] text-gray-500">
                        <i class="fa-solid fa-bell text-[9px]"></i>
                        <span>${a.notify_tg ? '<span class="text-blue-500">TG</span>' : ''}${a.notify_tg && a.notify_wecom ? ' + ' : ''}${a.notify_wecom ? '<span class="text-green-500">企微</span>' : ''}${!a.notify_tg && !a.notify_wecom ? '无' : ''}</span>
                    </div>
                </div>
                <div class="flex items-center gap-2 pt-3 border-t border-gray-100 dark:border-white/5">
                    <button onclick="tempAccountRefreshPassword(${a.id})" class="flex-1 text-[11px] px-2 py-1.5 bg-violet-50 dark:bg-violet-500/10 text-violet-600 dark:text-violet-400 rounded-lg hover:bg-violet-100 dark:hover:bg-violet-500/20 font-bold transition-all flex items-center justify-center gap-1">
                        <i class="fa-solid fa-rotate"></i>刷新
                    </button>
                    <button onclick="tempAccountToggle(${a.id}, ${a.enabled ? 0 : 1})" class="flex-1 text-[11px] px-2 py-1.5 ${a.enabled ? 'bg-gray-50 dark:bg-gray-800 text-gray-500' : 'bg-emerald-50 dark:bg-emerald-500/10 text-emerald-600 dark:text-emerald-400'} rounded-lg font-bold transition-all flex items-center justify-center gap-1">
                        <i class="fa-solid fa-${a.enabled ? 'ban' : 'check'}"></i>${a.enabled ? '禁用' : '启用'}
                    </button>
                    <button onclick="tempAccountEdit(${a.id})" class="text-[11px] px-2 py-1.5 bg-amber-50 dark:bg-amber-500/10 text-amber-600 dark:text-amber-400 rounded-lg hover:bg-amber-100 dark:hover:bg-amber-500/20 font-bold transition-all flex items-center justify-center gap-1">
                        <i class="fa-solid fa-pen"></i>
                    </button>
                    <button data-id="${a.id}" data-username="${escapeHtml(a.username)}" onclick="tempAccountDelete(+this.dataset.id, this.dataset.username)" class="text-[11px] px-2 py-1.5 bg-red-50 dark:bg-red-500/10 text-red-500 dark:text-red-400 rounded-lg hover:bg-red-100 dark:hover:bg-red-500/20 font-bold transition-all flex items-center justify-center gap-1">
                        <i class="fa-solid fa-trash"></i>
                    </button>
                </div>
            </div>
        `).join('');
    }

    let tempAccountEditingId = null;
    let tempAccountEditNotifyTg = false;
    let tempAccountEditNotifyWecom = false;
    let tempAccountEditAutoUpdate = true;
    let tempAccountEditRouteMode = 'none';
    let tempAccountEditSelectedRoutes = [];

    async function tempAccountEdit(id) {
        tempAccountEditingId = id;
        const account = tempAccountData.accounts.find(a => a.id === id);
        if (!account) return;

        // 填充编辑表单
        document.getElementById('temp-account-edit-username').textContent = account.username;
        document.getElementById('temp-account-edit-remark').value = account.remark || '';
        document.getElementById('temp-account-edit-interval-hours').value = account.update_interval_hours || 0;
        document.getElementById('temp-account-edit-interval-minutes').value = account.update_interval_minutes || 0;
        document.getElementById('temp-account-edit-tags').value = account.tags || '';
        document.getElementById('temp-account-edit-password-chars').value = account.password_chars || '';
        document.getElementById('temp-account-edit-password-chars-hint').classList.toggle('hidden', (account.password_chars || '') !== 'numeric');

        // 通知渠道
        tempAccountEditNotifyTg = account.notify_tg === 1;
        tempAccountEditNotifyWecom = account.notify_wecom === 1;
        tempAccountEditUpdateNotifyButtons();

        // 自动更新
        tempAccountEditAutoUpdate = account.auto_update_enabled !== 0;
        tempAccountEditUpdateAutoUpdateBtn();

        // 有效期
        const editExpiresSelect = document.getElementById('temp-account-edit-expires-hours');
        const editExpiresHint = document.getElementById('temp-account-edit-expires-hint');
        if (account.expires_at) {
            const exp = new Date(account.expires_at);
            const now = new Date();
            const remainHours = Math.max(0, Math.floor((exp - now) / 3600000));
            // 选择最接近的选项
            const opts = [0, 1, 6, 24, 72, 168, 720];
            let best = 0;
            for (const o of opts) { if (o <= remainHours) best = o; }
            editExpiresSelect.value = String(best);
            const ex = tempAccountFormatExpires(account.expires_at);
            editExpiresHint.textContent = '当前: ' + (ex ? ex.text : '已过期');
        } else {
            editExpiresSelect.value = '0';
            editExpiresHint.textContent = '';
        }

        // 线路权限
        if (account.allow_routes) {
            tempAccountEditRouteMode = 'allow';
            tempAccountEditSelectedRoutes = account.allow_routes.split(',').map(r => r.trim()).filter(Boolean);
        } else if (account.block_routes) {
            tempAccountEditRouteMode = 'block';
            tempAccountEditSelectedRoutes = account.block_routes.split(',').map(r => r.trim()).filter(Boolean);
        } else {
            tempAccountEditRouteMode = 'none';
            tempAccountEditSelectedRoutes = [];
        }
        tempAccountEditUpdateRouteModeBtns();
        tempAccountEditRenderRoutes();

        // 显示编辑模态框
        const modal = document.getElementById('temp-account-edit-modal');
        const content = modal.querySelector('div');
        modal.classList.remove('hidden'); modal.classList.add('flex');
        setTimeout(() => { modal.classList.remove('opacity-0'); content.classList.remove('scale-95'); }, 10);
    }

    function tempAccountEditToggleAutoUpdate() {
        tempAccountEditAutoUpdate = !tempAccountEditAutoUpdate;
        tempAccountEditUpdateAutoUpdateBtn();
    }

    function tempAccountEditUpdateAutoUpdateBtn() {
        const btn = document.getElementById('temp-account-edit-auto-update-btn');
        if (tempAccountEditAutoUpdate) {
            btn.className = 'flex items-center gap-2 px-3 py-2.5 rounded-xl text-[11px] font-bold transition-all bg-emerald-100 dark:bg-emerald-500/20 text-emerald-600 dark:text-emerald-400 border border-emerald-200 dark:border-emerald-500/30 w-full justify-center';
            btn.innerHTML = '<i class="fa-solid fa-check"></i><span>已开启</span>';
        } else {
            btn.className = 'flex items-center gap-2 px-3 py-2.5 rounded-xl text-[11px] font-bold transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700 w-full justify-center';
            btn.innerHTML = '<i class="fa-solid fa-xmark"></i><span>已关闭</span>';
        }
    }

    function tempAccountEditSetRouteMode(mode) {
        tempAccountEditRouteMode = mode;
        tempAccountEditUpdateRouteModeBtns();
        tempAccountEditRenderRoutes();
    }

    function tempAccountEditUpdateRouteModeBtns() {
        const modes = ['block', 'allow', 'none'];
        modes.forEach(m => {
            const btn = document.getElementById('temp-account-edit-route-btn-' + m);
            if (m === tempAccountEditRouteMode) {
                btn.className = 'px-3 py-1.5 text-[11px] font-bold rounded-lg transition-all bg-violet-100 dark:bg-violet-500/20 text-violet-600 dark:text-violet-400 border border-violet-200 dark:border-violet-500/30';
            } else {
                btn.className = 'px-3 py-1.5 text-[11px] font-bold rounded-lg transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700';
            }
        });
    }

    function tempAccountEditRenderRoutes() {
        const container = document.getElementById('temp-account-edit-routes-list');
        if (tempAccountEditRouteMode === 'none') {
            container.classList.add('hidden');
            return;
        }
        container.classList.remove('hidden');
        const routes = (tempAccountData.routes || []).map(r => r.name || r).filter(Boolean);
        if (routes.length === 0) {
            container.innerHTML = '<span class="text-[10px] text-gray-400 col-span-full text-center py-2">暂无线路</span>';
            return;
        }
        container.innerHTML = routes.map(name => {
            const checked = tempAccountEditSelectedRoutes.includes(name);
            return '<label class="flex items-center gap-1.5 cursor-pointer"><input type="checkbox" class="temp-account-edit-route-cb rounded accent-violet-500" value="' + escapeHtml(name) + '"' + (checked ? ' checked' : '') + ' onchange="tempAccountEditToggleRoute(this)"><span class="text-[11px] text-gray-700 dark:text-gray-300">' + escapeHtml(name) + '</span></label>';
        }).join('');
    }

    function tempAccountEditToggleRoute(cb) {
        const name = cb.value;
        if (cb.checked) {
            if (!tempAccountEditSelectedRoutes.includes(name)) tempAccountEditSelectedRoutes.push(name);
        } else {
            tempAccountEditSelectedRoutes = tempAccountEditSelectedRoutes.filter(r => r !== name);
        }
    }

    function tempAccountEditToggleNotify(type) {
        if (type === 'tg') {
            tempAccountEditNotifyTg = !tempAccountEditNotifyTg;
        } else {
            tempAccountEditNotifyWecom = !tempAccountEditNotifyWecom;
        }
        tempAccountEditUpdateNotifyButtons();
    }

    function tempAccountEditUpdateNotifyButtons() {
        const tgBtn = document.getElementById('temp-account-edit-notify-tg');
        const wecomBtn = document.getElementById('temp-account-edit-notify-wecom');

        if (tempAccountEditNotifyTg) {
            tgBtn.className = 'flex items-center gap-1.5 px-3 py-2 rounded-xl text-[11px] font-bold transition-all bg-blue-100 dark:bg-blue-500/20 text-blue-600 dark:text-blue-400 border border-blue-200 dark:border-blue-500/30';
        } else {
            tgBtn.className = 'flex items-center gap-1.5 px-3 py-2 rounded-xl text-[11px] font-bold transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700';
        }

        if (tempAccountEditNotifyWecom) {
            wecomBtn.className = 'flex items-center gap-1.5 px-3 py-2 rounded-xl text-[11px] font-bold transition-all bg-green-100 dark:bg-green-500/20 text-green-600 dark:text-green-400 border border-green-200 dark:border-green-500/30';
        } else {
            wecomBtn.className = 'flex items-center gap-1.5 px-3 py-2 rounded-xl text-[11px] font-bold transition-all bg-gray-100 dark:bg-gray-800 text-gray-500 border border-gray-200 dark:border-gray-700';
        }
    }

    function closeTempAccountEditModal() {
        const modal = document.getElementById('temp-account-edit-modal');
        const content = modal.querySelector('div');
        modal.classList.add('opacity-0'); content.classList.add('scale-95');
        setTimeout(() => { modal.classList.add('hidden'); modal.classList.remove('flex'); }, 300);
        tempAccountEditingId = null;
    }

    async function tempAccountSaveEdit() {
        if (!tempAccountEditingId) return;

        const btn = document.getElementById('temp-account-edit-save-btn');
        btn.innerHTML = '<i class="fa-solid fa-spinner fa-spin"></i> 保存中...';
        btn.disabled = true;

        try {
            const res = await fetch(`/api/plugins/temp_account/accounts/${tempAccountEditingId}`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    remark: document.getElementById('temp-account-edit-remark').value,
                    update_interval_hours: Math.max(0, parseInt(document.getElementById('temp-account-edit-interval-hours').value) || 0),
                    update_interval_minutes: Math.min(59, Math.max(0, parseInt(document.getElementById('temp-account-edit-interval-minutes').value) || 0)),
                    auto_update_enabled: tempAccountEditAutoUpdate ? 1 : 0,
                    expires_hours: parseInt(document.getElementById('temp-account-edit-expires-hours').value) || 0,
                    allow_routes: tempAccountEditRouteMode === 'allow' ? tempAccountEditSelectedRoutes.join(',') : '',
                    block_routes: tempAccountEditRouteMode === 'block' ? tempAccountEditSelectedRoutes.join(',') : '',
                    tags: document.getElementById('temp-account-edit-tags').value,
                    notify_tg: tempAccountEditNotifyTg ? 1 : 0,
                    notify_wecom: tempAccountEditNotifyWecom ? 1 : 0,
                    password_chars: document.getElementById('temp-account-edit-password-chars').value
                })
            });

            const data = await res.json();
            if (data.status === 'success') {
                tempAccountShowNotify('success', '保存成功');
                closeTempAccountEditModal();
                tempAccountLoadData();
            } else {
                tempAccountShowNotify('error', '保存失败', data.message);
            }
        } catch (e) {
            showToast('error', '保存失败', e.message);
        } finally {
            btn.innerHTML = '<i class="fa-solid fa-check mr-1"></i>保存';
            btn.disabled = false;
        }
    }

    async function tempAccountCreate() {
        const usernames = document.getElementById('temp-account-usernames').value.trim();
        if (!usernames) {
            showToast('warning', '提示', '请输入用户名');
            return;
        }

        const btn = document.getElementById('temp-account-create-btn');
        btn.innerHTML = '<i class="fa-solid fa-spinner fa-spin"></i> 创建中...';
        btn.disabled = true;

        try {
            const res = await fetch('/api/plugins/temp_account/accounts', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    usernames: usernames.split('\n').filter(u => u.trim()),
                    remark_prefix: document.getElementById('temp-account-remark').value || '临时账号',
                    template_user_id: document.getElementById('temp-account-template-user').value,
                    route_mode: tempAccountRouteMode,
                    routes: Array.from(document.querySelectorAll('#temp-account-routes-list .temp-account-route-checkbox:checked')).map(cb => cb.value).join(','),
                    update_interval_hours: parseInt(document.getElementById('temp-account-interval-hours').value) || 24,
                    update_interval_minutes: parseInt(document.getElementById('temp-account-interval-minutes').value) || 0,
                    expires_hours: parseInt(document.getElementById('temp-account-expires-hours').value) || 0,
                    auto_update_enabled: tempAccountAutoUpdateEnabled ? 1 : 0,
                    notify_tg: tempAccountNotifyTg ? 1 : 0,
                    notify_wecom: tempAccountNotifyWecom ? 1 : 0,
                    tags: document.getElementById('temp-account-tags').value || '临时账号',
                    password_chars: document.getElementById('temp-account-password-chars').value
                })
            });

            const data = await res.json();
            if (data.status === 'success') {
                const created = data.data.created || [];
                const failed = data.data.failed || [];

                // 显示创建结果
                if (created.length > 0) {
                    const first = created[0];
                    tempAccountShowNotify('success', `创建成功 (${created.length}个)`,
                        created.length === 1 ? `用户名: ${first.username}` : null,
                        first.password);
                    if (created.length > 1) {
                        // 多个账号时显示列表
                        created.forEach((c, i) => {
                            if (i > 0 && i < 3) {
                                setTimeout(() => {
                                    tempAccountShowNotify('info', c.username, null, c.password);
                                }, i * 500);
                            }
                        });
                    }
                }
                if (failed.length > 0) {
                    const failedMsg = failed.map(f => `${f.username}: ${f.error}`).join(', ');
                    tempAccountShowNotify('warning', `${failed.length} 个失败`, failedMsg);
                }
                document.getElementById('temp-account-usernames').value = '';
                tempAccountLoadData();
            } else {
                tempAccountShowNotify('error', '创建失败', data.message);
            }
        } catch (e) {
            tempAccountShowNotify('error', '创建失败', e.message);
        } finally {
            btn.innerHTML = '<i class="fa-solid fa-plus mr-1"></i>创建账号';
            btn.disabled = false;
        }
    }

    async function tempAccountRefreshPassword(id) {
        try {
            const res = await fetch(`/api/plugins/temp_account/accounts/${id}/refresh_password`, { method: 'POST' });
            const data = await res.json();
            if (data.status === 'success') {
                tempAccountShowNotify('success', '密码已更新', null, data.data.password);
                tempAccountLoadData();
            } else {
                tempAccountShowNotify('error', '刷新失败', data.message);
            }
        } catch (e) {
            tempAccountShowNotify('error', '刷新失败', e.message);
        }
    }

    async function tempAccountToggle(id, enabled) {
        try {
            const res = await fetch(`/api/plugins/temp_account/accounts/${id}/toggle`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ enabled })
            });
            const data = await res.json();
            if (data.status === 'success') {
                tempAccountLoadData();
            } else {
                tempAccountShowNotify('error', '操作失败', data.message);
            }
        } catch (e) {
            tempAccountShowNotify('error', '操作失败', e.message);
        }
    }

    // 自定义通知弹窗（顶部居中胶囊样式）
    function tempAccountShowNotify(type, title, message, password = null) {
        const container = document.getElementById('temp-account-notify-container') || createTempAccountNotifyContainer();

        const icons = {
            success: '<i class="fa-solid fa-check-circle text-green-500"></i>',
            error: '<i class="fa-solid fa-times-circle text-red-500"></i>',
            info: '<i class="fa-solid fa-info-circle text-blue-500"></i>',
            warning: '<i class="fa-solid fa-exclamation-circle text-amber-500"></i>'
        };

        const bgColors = {
            success: 'bg-green-100 dark:bg-green-500/20 border-green-300 dark:border-green-500/30',
            error: 'bg-red-100 dark:bg-red-500/20 border-red-300 dark:border-red-500/30',
            info: 'bg-blue-100 dark:bg-blue-500/20 border-blue-300 dark:border-blue-500/30',
            warning: 'bg-amber-100 dark:bg-amber-500/20 border-amber-300 dark:border-amber-500/30'
        };

        const notify = document.createElement('div');
        notify.className = `${bgColors[type]} border rounded-full px-4 py-2 shadow-lg transform transition-all duration-300 -translate-y-2 opacity-0 flex items-center gap-2`;

        let passwordHtml = '';
        if (password) {
            passwordHtml = `<code class="bg-white/50 dark:bg-black/20 px-2 py-0.5 rounded text-[11px] font-mono font-bold">${escapeHtml(password)}</code>`;
        }

        notify.innerHTML = `
            ${icons[type]}
            <span class="text-[12px] font-bold text-gray-800 dark:text-gray-200">${escapeHtml(title)}</span>
            ${message ? `<span class="text-[11px] text-gray-600 dark:text-gray-400">${escapeHtml(message)}</span>` : ''}
            ${passwordHtml}
            <button onclick="this.parentElement.remove()" class="ml-1 w-5 h-5 flex items-center justify-center rounded-full hover:bg-white/30 dark:hover:bg-black/20 transition-colors">
                <i class="fa-solid fa-xmark text-gray-500 text-[10px]"></i>
            </button>
        `;
        notify.classList.add('notify-item');
        container.appendChild(notify);

        // 动画显示
        setTimeout(() => {
            notify.classList.remove('-translate-y-2', 'opacity-0');
            notify.classList.add('translate-y-0', 'opacity-100');
        }, 10);

        // 自动关闭
        setTimeout(() => {
            notify.classList.add('-translate-y-2', 'opacity-0');
            setTimeout(() => notify.remove(), 300);
        }, password ? 8000 : 4000);
    }

    function createTempAccountNotifyContainer() {
        const container = document.createElement('div');
        container.id = 'temp-account-notify-container';
        container.className = 'fixed top-4 left-1/2 -translate-x-1/2 z-[300] flex flex-col gap-2 items-center';
        document.body.appendChild(container);
        return container;
    }

    async function tempAccountDelete(id, username) {
        const confirmed = await showConfirm({type: 'danger', title: '删除账号', message: `确定要删除账号 "${username}" 吗？\n这将同时删除 Emby 中的用户。`, confirmText: '删除'});
        if (!confirmed) return;
        try {
            const res = await fetch(`/api/plugins/temp_account/accounts/${id}`, { method: 'DELETE' });
            const data = await res.json();
            if (data.status === 'success') {
                tempAccountShowNotify('success', '删除成功');
                tempAccountLoadData();
            } else {
                tempAccountShowNotify('error', '删除失败', data.message);
            }
        } catch (e) {
            tempAccountShowNotify('error', '删除失败', e.message);
        }
    }

// ========== 剧集封面自动更新 ==========

window.PluginPanelLoader.register('temp_account', { open: window.openTempAccountPanel });
