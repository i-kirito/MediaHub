    // ==========================================
    // 保号规则面板
    // ==========================================
    let keepAliveCurrentPage = 1;
    let keepAliveCurrentMonth = null;

    function openKeepAlivePanel() {
        const modal = document.getElementById('keepalive-panel-modal');
        const content = document.getElementById('keepalive-panel-content');
        modal.classList.remove('hidden'); modal.classList.add('flex');
        setTimeout(() => { modal.classList.remove('opacity-0'); content.classList.remove('scale-95'); }, 10);
        loadKeepAliveStats();
        loadKeepAliveViolations();
    }

    function closeKeepAlivePanel() {
        const modal = document.getElementById('keepalive-panel-modal');
        const content = document.getElementById('keepalive-panel-content');
        modal.classList.add('opacity-0'); content.classList.add('scale-95');
        setTimeout(() => { modal.classList.add('hidden'); modal.classList.remove('flex'); }, 300);
    }

    async function loadKeepAliveStats() {
        try {
            const res = await (await fetch('/api/plugins/keep_alive/stats')).json();
            if (res.status === 'success') {
                const d = res.data;
                document.getElementById('stat-total-violations').innerText = d.total_violations || 0;
                document.getElementById('stat-total-disabled').innerText = d.total_disabled || 0;
                document.getElementById('stat-month-violations').innerText = d.month_violations || 0;
                document.getElementById('stat-unique-users').innerText = d.unique_users || 0;
            }
        } catch(e) { console.error('加载统计失败:', e); }
    }

    async function loadKeepAliveViolations() {
        const monthSelect = document.getElementById('keepalive-month-select');
        const yearMonth = monthSelect.value || keepAliveCurrentMonth;
        const tbody = document.getElementById('keepalive-violations-body');
        tbody.innerHTML = '<tr><td colspan="6" class="text-center py-8 text-gray-400"><i class="fa-solid fa-spinner fa-spin mr-2"></i>加载中...</td></tr>';

        try {
            const res = await (await fetch(`/api/plugins/keep_alive/violations?year_month=${yearMonth || ''}&page=${keepAliveCurrentPage}&limit=20`)).json();
            if (res.status === 'success') {
                const d = res.data;
                keepAliveCurrentMonth = d.year_month;

                // 更新月份选择器
                if (d.month_list && d.month_list.length > 0) {
                    let monthHtml = '';
                    d.month_list.forEach(m => {
                        const selected = m === d.year_month ? 'selected' : '';
                        monthHtml += `<option value="${m}" ${selected}>${m}</option>`;
                    });
                    monthSelect.innerHTML = monthHtml;
                } else {
                    monthSelect.innerHTML = '<option value="">暂无数据</option>';
                }

                // 渲染表格
                if (d.violations.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="6" class="text-center py-8 text-gray-400"><i class="fa-solid fa-check-circle mr-2 text-emerald-500"></i>该月份无违规记录</td></tr>';
                } else {
                    tbody.innerHTML = d.violations.map(v => {
                        const actionText = {warn: '⚠️ 警告', notify_user: '📢 通知用户', disable: '🚫 禁用账号'}[v.action] || v.action;
                        const statusBadge = v.currently_disabled
                            ? '<span class="inline-flex items-center px-2 py-0.5 rounded text-[10px] font-bold bg-red-100 dark:bg-red-500/20 text-red-600 dark:text-red-400">🚫 已禁用</span>'
                            : '<span class="inline-flex items-center px-2 py-0.5 rounded text-[10px] font-bold bg-emerald-100 dark:bg-emerald-500/20 text-emerald-600 dark:text-emerald-400">✅ 正常</span>';
                        const unbanBtn = v.currently_disabled
                            ? `<button onclick="unbanKeepAliveUser('${v.user_id}', ${v.id})" class="text-[11px] font-bold text-emerald-600 hover:text-emerald-700 px-2 py-1 rounded bg-emerald-50 dark:bg-emerald-500/10 hover:bg-emerald-100 dark:hover:bg-emerald-500/20 transition-colors">解禁</button>`
                            : '-';
                        return `<tr class="hover:bg-gray-50 dark:hover:bg-white/5 transition-colors">
                            <td class="px-4 py-3 font-medium text-gray-800 dark:text-gray-200">${escapeHtml(v.user_name)}</td>
                            <td class="px-4 py-3 text-gray-600 dark:text-gray-400">${escapeHtml(v.year_month)}</td>
                            <td class="px-4 py-3">
                                <div class="text-[11px] text-gray-600 dark:text-gray-400">
                                    <span class="text-red-500 font-bold">${v.hours}h</span> / ${v.min_hours}h
                                    <span class="mx-1">|</span>
                                    <span class="text-red-500 font-bold">${v.days}</span> / ${v.min_days}天
                                </div>
                            </td>
                            <td class="px-4 py-3 text-gray-600 dark:text-gray-400">${actionText}</td>
                            <td class="px-4 py-3 text-center">${statusBadge}</td>
                            <td class="px-4 py-3 text-center">${unbanBtn}</td>
                        </tr>`;
                    }).join('');
                }

                // 更新分页
                const pg = d.pagination;
                const totalPages = pg.total_pages || 1;
                document.getElementById('keepalive-page-info').innerText = `第 ${pg.page} / ${totalPages} 页 (共${pg.total}条)`;
                document.getElementById('keepalive-btn-prev').disabled = pg.page <= 1;
                document.getElementById('keepalive-btn-next').disabled = pg.page >= totalPages;
            } else {
                tbody.innerHTML = `<tr><td colspan="6" class="text-center py-8 text-red-500">${escapeHtml(res.message) || '加载失败'}</td></tr>`;
            }
        } catch(e) {
            tbody.innerHTML = '<tr><td colspan="6" class="text-center py-8 text-red-500">网络异常</td></tr>';
        }
    }

    async function doKeepAliveCheckNow(evt) {
        const rangeSelect = document.getElementById('keepalive-check-range');
        const checkRange = rangeSelect.value;
        const rangeLabel = checkRange === 'this_month' ? '本月' : '上个月';
        const confirmed = await showConfirm({type: 'warning', title: '执行检测', message: `确定要立即执行保号检测吗？\n检测范围：${rangeLabel}`, confirmText: '确定'}); if (!confirmed) return;
        const btn = evt ? (evt.target.closest('button') || evt.target) : document.querySelector('button[onclick^="doKeepAliveCheckNow"]');
        const originalHtml = btn.innerHTML;
        btn.innerHTML = '<i class="fa-solid fa-spinner fa-spin"></i> 检测中...';
        btn.disabled = true;

        try {
            const res = await (await fetch('/api/plugins/keep_alive/check_now', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({check_range: checkRange})
            })).json();
            if (res.status === 'success') {
                const d = res.data;
                let msg = `检测完成！\n\n检测范围: ${d.range_label}\n检测月份: ${d.year_month}\n用户总数: ${d.total_users}\n违规人数: ${d.violations_count}\n处理方式: ${d.action}`;
                if (d.disabled_count > 0) msg += `\n已禁用: ${d.disabled_count}人`;
                if (d.violations.length > 0) {
                    msg += '\n\n违规用户:\n' + d.violations.slice(0, 5).map(v => `• ${v.name}: ${v.reason}`).join('\n');
                    if (d.violations.length > 5) msg += `\n...等共${d.violations.length}人`;
                }
                showToast('success', '检测完成', `在线 ${d.online_count || 0}，违规 ${d.violations?.length || 0}`);
                loadKeepAliveStats();
                loadKeepAliveViolations();
            } else {
                showToast('error', '检测失败', res.message || '请稍后重试');
            }
        } catch(e) {
            showToast('error', '网络异常', '请稍后重试');
        } finally {
            btn.innerHTML = originalHtml;
            btn.disabled = false;
        }
    }

    async function unbanKeepAliveUser(userId, violationId) {
        const confirmed = await showConfirm({type: 'warning', title: '解禁用户', message: '确定要解禁该用户吗？', confirmText: '确定'}); if (!confirmed) return;
        try {
            const res = await (await fetch('/api/plugins/keep_alive/unban', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({user_id: userId, violation_id: violationId})
            })).json();
            if (res.status === 'success') {
                showToast('success', '解禁成功', res.message);
                loadKeepAliveViolations();
            } else {
                showToast('error', '解禁失败', res.message || '请稍后重试');
            }
        } catch(e) {
            showToast('error', '网络异常', '请稍后重试');
        }
    }

    function changeKeepAlivePage(delta) {
        keepAliveCurrentPage += delta;
        if (keepAliveCurrentPage < 1) keepAliveCurrentPage = 1;
        loadKeepAliveViolations();
    }

    // ==========================================

window.PluginPanelLoader.register('keep_alive', { open: window.openKeepAlivePanel });
