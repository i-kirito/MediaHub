    // ==========================================
    // 到期提醒面板
    // ==========================================
    function openAutoExpirePanel() {
        const modal = document.getElementById('autoexpire-panel-modal');
        const content = document.getElementById('autoexpire-panel-content');
        modal.classList.remove('hidden'); modal.classList.add('flex');
        setTimeout(() => { modal.classList.remove('opacity-0'); content.classList.remove('scale-95'); }, 10);
        refreshAutoExpireUsers();
    }
    function closeAutoExpirePanel() {
        const modal = document.getElementById('autoexpire-panel-modal');
        const content = document.getElementById('autoexpire-panel-content');
        modal.classList.add('opacity-0'); content.classList.add('scale-95');
        setTimeout(() => { modal.classList.add('hidden'); modal.classList.remove('flex'); }, 300);
    }

    async function refreshAutoExpireUsers() {
        const days = document.getElementById('autoexpire-days-select').value;
        const listEl = document.getElementById('autoexpire-users-list');
        const countEl = document.getElementById('autoexpire-user-count');
        listEl.innerHTML = '<div class="text-center py-8 text-gray-400 text-[12px]"><i class="fa-solid fa-spinner fa-spin mr-2"></i>加载中...</div>';

        try {
            const res = await (await fetch(`/api/plugins/auto_expire/expiring_users?days=${days}`)).json();
            if (res.status === 'success') {
                const users = res.data || [];
                const activeUsers = users.filter(u => !u.is_deleted);
                const deletedUsers = users.filter(u => u.is_deleted);
                countEl.textContent = `共 ${users.length} 人${deletedUsers.length > 0 ? ` (${deletedUsers.length} 已删除)` : ''}`;
                if (users.length === 0) {
                    listEl.innerHTML = '<div class="text-center py-8 text-gray-400 text-[12px]"><i class="fa-solid fa-check-circle mr-2 text-green-500"></i>暂无即将到期的用户</div>';
                    return;
                }
                let html = '';
                // 显示已删除用户
                if (deletedUsers.length > 0) {
                    html += `<div class="px-4 py-2 bg-red-50 dark:bg-red-500/10 border-b border-red-100 dark:border-red-500/20">
                        <div class="flex items-center justify-between">
                            <span class="text-[11px] font-bold text-red-600 dark:text-red-400"><i class="fa-solid fa-user-slash mr-1"></i>已删除用户 (${deletedUsers.length})</span>
                            <button onclick="cleanDeletedExpiredUsers()" class="text-[10px] font-bold text-red-500 hover:text-red-600 px-2 py-1 rounded bg-red-100 dark:bg-red-500/20 hover:bg-red-200 dark:hover:bg-red-500/30 transition-colors">
                                <i class="fa-solid fa-broom mr-1"></i>清理记录
                            </button>
                        </div>
                    </div>`;
                    deletedUsers.forEach(u => {
                        html += `
                            <div class="flex items-center justify-between px-4 py-3 border-b border-gray-100 dark:border-white/5 bg-red-50/30 dark:bg-red-500/5">
                                <div class="flex items-center gap-3">
                                    <div class="w-8 h-8 rounded-full bg-gray-300 dark:bg-gray-600 flex items-center justify-center text-gray-500 dark:text-gray-400 text-[11px] font-bold">
                                        <i class="fa-solid fa-user-slash text-[10px]"></i>
                                    </div>
                                    <div>
                                        <div class="text-[13px] font-bold text-gray-400 dark:text-gray-500 line-through">${escapeHtml(u.name)}</div>
                                        <div class="text-[10px] text-gray-400">${escapeHtml(u.user_id.substring(0, 8))}... <span class="text-red-400">(已删除)</span></div>
                                    </div>
                                </div>
                                <div class="text-right">
                                    <div class="text-[13px] font-bold text-gray-400">${u.days_left} 天后到期</div>
                                    <div class="text-[10px] text-gray-400">${escapeHtml(u.expire)}</div>
                                </div>
                            </div>`;
                    });
                }
                // 显示正常用户
                if (activeUsers.length > 0) {
                    if (deletedUsers.length > 0) {
                        html += `<div class="px-4 py-2 bg-gray-50 dark:bg-gray-800/50 border-b border-gray-100 dark:border-white/5">
                            <span class="text-[11px] font-bold text-gray-600 dark:text-gray-400"><i class="fa-solid fa-users mr-1"></i>正常用户 (${activeUsers.length})</span>
                        </div>`;
                    }
                    activeUsers.forEach(u => {
                        html += `
                            <div class="flex items-center justify-between px-4 py-3 border-b border-gray-100 dark:border-white/5 last:border-b-0 hover:bg-gray-50 dark:hover:bg-white/5 transition-colors">
                                <div class="flex items-center gap-3">
                                    <div class="w-8 h-8 rounded-full bg-gradient-to-br from-amber-400 to-orange-500 flex items-center justify-center text-white text-[11px] font-bold">
                                        ${escapeHtml(u.name.charAt(0).toUpperCase())}
                                    </div>
                                    <div>
                                        <div class="text-[13px] font-bold text-gray-800 dark:text-gray-200">${escapeHtml(u.name)}</div>
                                        <div class="text-[10px] text-gray-500">${escapeHtml(u.user_id.substring(0, 8))}...</div>
                                    </div>
                                </div>
                                <div class="text-right">
                                    <div class="text-[13px] font-bold ${u.days_left <= 1 ? 'text-red-500' : u.days_left <= 3 ? 'text-orange-500' : 'text-amber-500'}">${u.days_left} 天后到期</div>
                                    <div class="text-[10px] text-gray-500">${escapeHtml(u.expire)}</div>
                                </div>
                            </div>`;
                    });
                }
                listEl.innerHTML = html;
            } else {
                listEl.innerHTML = `<div class="text-center py-8 text-red-500 text-[12px]"><i class="fa-solid fa-exclamation-circle mr-2"></i>${escapeHtml(res.message) || '加载失败'}</div>`;
            }
        } catch (e) {
            listEl.innerHTML = `<div class="text-center py-8 text-red-500 text-[12px]"><i class="fa-solid fa-exclamation-circle mr-2"></i>加载失败: ${escapeHtml(e.message)}</div>`;
        }
    }

    async function cleanDeletedExpiredUsers() {
        const confirmed = await showConfirm({type: 'warning', title: '清理记录', message: '确定要清理已删除用户的到期记录吗？', confirmText: '确定'});
        if (!confirmed) return;
        try {
            const res = await fetch('/api/plugins/auto_expire/clean_deleted', { method: 'POST' });
            const data = await res.json();
            if (data.status === 'success') {
                showToast('success', '清理完成', `已清理 ${data.data.cleaned} 条记录`);
                refreshAutoExpireUsers();
            } else {
                showToast('error', '清理失败', data.message || '未知错误');
            }
        } catch (e) {
            showToast('error', '清理失败', e.message);
        }
    }

    async function doAutoExpireCheckNow() {
        const confirmed = await showConfirm({type: 'warning', title: '执行检测', message: '确定要立即执行到期检测并发送提醒吗？', confirmText: '确定'}); if (!confirmed) return;
        const btn = event.target.closest('button');
        const originalHtml = btn.innerHTML;
        btn.innerHTML = '<i class="fa-solid fa-spinner fa-spin"></i> 执行中...';
        btn.disabled = true;

        try {
            const res = await fetch('/api/plugins/auto_expire/check_now', { method: 'POST' });
            const data = await res.json();
            if (data.status === 'success') {
                const result = data.data;
                showToast('success', '检测完成', `已提醒 ${result.count} 位即将到期的用户`);
                refreshAutoExpireUsers();
            } else {
                showToast('error', '检测失败', data.message || '未知错误');
            }
        } catch (e) {
            showToast('error', '检测失败', e.message);
        } finally {
            btn.innerHTML = originalHtml;
            btn.disabled = false;
        }
    }

    // 监听天数选择变化
    document.getElementById('autoexpire-days-select')?.addEventListener('change', refreshAutoExpireUsers);


window.PluginPanelLoader.register('auto_expire', { open: window.openAutoExpirePanel });
