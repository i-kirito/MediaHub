(function () {
  "use strict";

  var PROFILE_ROOT_ID = "ep115-profile-binding";
  var PROFILE_DIALOG_ID = "ep115-profile-dialog";
  var ADMIN_TAB_ID = "tab-btn-115-binding";
  var ADMIN_PANEL_ID = "edit-tab-115-binding";
  var STYLE_ID = "ep115-binding-style-v37";
  var installed = false;
  var profileState = null;
  var adminState = null;

  // Publish the open handler immediately so Alpine @click on the
  // server-injected button works even before the rest of setup finishes.
  function ep115Open115Binding(event) {
    if (event) {
      try {
        event.preventDefault();
        event.stopPropagation();
      } catch (_) {}
    }
    try {
      if (typeof window.__ep115ToggleProfileBindingImpl === "function") {
        return window.__ep115ToggleProfileBindingImpl(event);
      }
    } catch (err) {
      try { window.alert("打开 115 绑定失败，请刷新后重试"); } catch (_) {}
    }
    return false;
  }
  window.__ep115Open115Binding = ep115Open115Binding;
  // Backward-compatible alias used by older injected markup.
  window.__ep115ToggleProfileBinding = ep115Open115Binding;

  function currentPath() {
    var path = window.location.pathname || "";
    if (path.length > 1 && path.charAt(path.length - 1) === "/") {
      path = path.slice(0, -1);
    }
    return path;
  }

  function isProfilePage() {
    var path = currentPath();
    if (path === "/request" || /\/request$/i.test(path)) return true;
    return !!(
      document.querySelector(".profile-action-grid") ||
      document.getElementById("ep115-profile-toggle")
    );
  }

  function isUsersPage() {
    var path = currentPath();
    return (
      path === "/users" ||
      path === "/users_manage" ||
      /\/users_manage$/i.test(path) ||
      /\/users$/i.test(path)
    );
  }

  function safeText(value) {
    return typeof value === "string" ? value : "";
  }

  function fixedError(response, category) {
    if (response && response.status === 401) return "登录状态已失效，请重新登录。";
    if (response && response.status === 403) return "没有权限或页面校验已过期，请刷新后重试。";
    if (response && response.status === 404) return "对应的 Emby 用户不存在或已停用。";
    if (response && response.status === 409) return "已有绑定操作正在进行，请关闭弹窗后重试。";
    if (response && response.status === 410) return "绑定会话已失效，请重新开始。";
    if (response && response.status === 429) return "操作过于频繁，请稍后重试。";
    if (response && response.status >= 500) return "绑定服务暂时不可用，请稍后重试。";
    if (category === "network") return "网络连接失败，请稍后重试。";
    return "请求无效，请刷新后重试。";
  }

  function requestError(message, status, retryable) {
    var error = new Error(message);
    error.status = Number(status || 0);
    error.retryable = !!retryable;
    return error;
  }

  async function requestJson(url, options) {
    var requestOptions = Object.assign(
      {
        cache: "no-store",
        credentials: "same-origin",
        headers: { Accept: "application/json" }
      },
      options || {}
    );
    requestOptions.headers = Object.assign(
      { Accept: "application/json" },
      (options && options.headers) || {}
    );
    var response;
    var controller = null;
    var timeoutId = null;
    var timeoutMs = Number(requestOptions.timeoutMs || 20000);
    try {
      if (typeof AbortController !== "undefined" && !requestOptions.signal) {
        controller = new AbortController();
        requestOptions.signal = controller.signal;
        timeoutId = window.setTimeout(function () {
          try { controller.abort(); } catch (__ ) {}
        }, timeoutMs);
      }
      response = await fetch(url, requestOptions);
    } catch (err) {
      if (err && (err.name === "AbortError" || String(err).indexOf("AbortError") >= 0)) {
        throw requestError("请求超时，系统将自动重试。", 0, true);
      }
      throw requestError(fixedError(null, "network"), 0, true);
    } finally {
      if (timeoutId) window.clearTimeout(timeoutId);
    }
    var text = await response.text();
    var payload = {};
    try {
      payload = text ? JSON.parse(text) : {};
    } catch (_) {
      payload = {};
    }
    if (!response.ok) {
      var detail = payload && (payload.detail || payload.message);
      if (Array.isArray(detail)) {
        detail = detail
          .map(function (item) {
            if (!item) return "";
            if (typeof item === "string") return item;
            return item.msg || item.message || "";
          })
          .filter(Boolean)
          .join("；");
      } else if (detail && typeof detail === "object") {
        detail = detail.msg || detail.message || "";
      }
      var message =
        typeof detail === "string" && detail.trim()
          ? detail.trim()
          : fixedError(response);
      throw requestError(
        message,
        response.status,
        response.status === 429 || response.status >= 500
      );
    }
    return payload;
  }

  function postJson(url, body) {
    return requestJson(url, {
      method: "POST",
      headers: {
        Accept: "application/json",
        "Content-Type": "application/json"
      },
      body: JSON.stringify(body)
    });
  }

  function ensureStyles() {
    if (document.getElementById(STYLE_ID)) return;
    var style = document.createElement("style");
    style.id = STYLE_ID;
    style.textContent =
      ".ep115-card{padding:20px;border:1px solid rgba(148,163,184,.22);border-radius:20px;background:rgba(255,255,255,.72);box-shadow:0 10px 30px rgba(15,23,42,.08);color:#0f172a}" +
      ".dark .ep115-card{background:rgba(28,28,30,.82);border-color:rgba(255,255,255,.08);color:#f8fafc}" +
      ".ep115-head{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:14px}" +
      ".ep115-title{font-size:16px;font-weight:800}.ep115-sub{font-size:12px;color:#64748b;margin-top:3px}.dark .ep115-sub{color:#94a3b8}" +
      ".ep115-summary{margin:0 0 14px;padding:10px 12px;border:1px solid rgba(99,102,241,.12);border-radius:13px;background:rgba(238,242,255,.72);color:#475569;font-size:12px;line-height:1.55}.dark .ep115-summary{border-color:rgba(129,140,248,.18);background:rgba(49,46,129,.18);color:#dbeafe}" +
      ".ep115-summary-main{display:flex;align-items:center;gap:10px}" +
      ".ep115-summary-icon{display:grid;place-items:center;flex:0 0 18px;width:18px;height:18px;color:#6366f1}" +
      ".ep115-summary-copy{min-width:0;flex:1;display:flex;flex-direction:column;align-items:flex-start;justify-content:center;gap:2px}" +
      ".ep115-summary-target{font-size:13px;font-weight:800;color:#334155;line-height:1.25;white-space:nowrap;max-width:100%;overflow:hidden;text-overflow:ellipsis}.dark .ep115-summary-target{color:#f8fafc}" +
      ".ep115-summary-detail{margin:0;font-size:12px;font-weight:600;color:#64748b;line-height:1.35;min-width:0;max-width:100%;white-space:normal;word-break:break-all}.dark .ep115-summary-detail{color:#c7d2fe}" +
      ".ep115-summary-detail-line{display:block}" +
      ".ep115-summary-detail-meta{display:block;margin-top:1px;color:#94a3b8;font-size:11px;font-weight:700}.dark .ep115-summary-detail-meta{color:#94a3b8}" +
      ".ep115-summary.is-bound{border-color:rgba(16,185,129,.24);background:rgba(236,253,245,.78)}.dark .ep115-summary.is-bound{border-color:rgba(16,185,129,.28);background:rgba(6,78,59,.22)}" +
      ".ep115-summary.is-unavailable{border-color:rgba(245,158,11,.3);background:rgba(255,251,235,.86)}.dark .ep115-summary.is-unavailable{border-color:rgba(245,158,11,.28);background:rgba(120,53,15,.22)}" +
      ".ep115-summary.is-anomaly{border-color:rgba(239,68,68,.35);background:rgba(254,242,242,.92)}.dark .ep115-summary.is-anomaly{border-color:rgba(248,113,113,.35);background:rgba(127,29,29,.28)}" +
      ".ep115-summary-detail.is-anomaly{color:#b91c1c}.dark .ep115-summary-detail.is-anomaly{color:#fecaca}" +
      ".ep115-target{font-size:12px;color:#475569;margin:0}.dark .ep115-target{color:#cbd5e1}" +
      ".ep115-tabs{display:flex;gap:8px;margin-bottom:14px}" +
      ".ep115-btn{min-height:40px;border:0;border-radius:12px;padding:9px 14px;font-weight:700;font-size:13px;cursor:pointer;transition:.15s ease}" +
      ".ep115-btn:disabled{opacity:.5;cursor:not-allowed}.ep115-mode{background:#e2e8f0;color:#334155}.dark .ep115-mode{background:#2c2c2e;color:#d1d5db}" +
      ".ep115-mode.is-active,.ep115-primary{background:#6366f1;color:#fff}.ep115-secondary{background:#e2e8f0;color:#334155}.dark .ep115-secondary{background:#2c2c2e;color:#e5e7eb}" +
      ".ep115-field{display:block;margin:10px 0;font-size:12px;font-weight:700;color:#475569}.dark .ep115-field{color:#cbd5e1}" +
      ".ep115-field select,.ep115-field textarea,.ep115-field input{display:block;width:100%;margin-top:7px;border:1px solid #cbd5e1;border-radius:12px;background:#fff;color:#0f172a;padding:10px 12px;font:inherit;box-sizing:border-box}" +
      ".dark .ep115-field select,.dark .ep115-field textarea,.dark .ep115-field input{background:#111827;border-color:#374151;color:#f8fafc}" +
      ".ep115-field textarea{min-height:88px;resize:vertical}.ep115-actions{display:flex;gap:10px;margin-top:14px}.ep115-actions .ep115-btn{flex:1}" +
      ".ep115-client-picker{position:relative;margin-top:7px;z-index:1}" +
      ".ep115-client-trigger{width:100%;min-height:48px;display:flex;align-items:center;justify-content:space-between;gap:12px;border:1px solid #cbd5e1;border-radius:14px;background:rgba(255,255,255,.94);color:#0f172a;padding:10px 12px;font:inherit;text-align:left;cursor:pointer;box-sizing:border-box;transition:border-color .18s ease,box-shadow .18s ease,background-color .18s ease,transform .18s ease}" +
      ".ep115-client-trigger:hover{border-color:#a5b4fc;transform:translateY(-1px)}.ep115-client-trigger:focus-visible{outline:3px solid rgba(99,102,241,.45);outline-offset:2px}" +
      ".ep115-client-trigger[aria-expanded=\"true\"]{border-color:#818cf8;box-shadow:0 0 0 3px rgba(99,102,241,.14);background:#fff}" +
      ".ep115-client-trigger:disabled{opacity:.55;cursor:not-allowed;transform:none}" +
      ".ep115-client-trigger-main{display:flex;align-items:center;gap:10px;min-width:0;flex:1}" +
      ".ep115-client-trigger-copy{display:flex;flex-direction:column;gap:2px;min-width:0}" +
      ".ep115-client-trigger-title{font-size:13px;font-weight:800;color:#0f172a;line-height:1.25;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" +
      ".ep115-client-trigger-sub{font-size:11px;font-weight:700;color:#64748b;line-height:1.2;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" +
      ".ep115-client-trigger-caret{width:28px;height:28px;border-radius:999px;display:inline-flex;align-items:center;justify-content:center;background:rgba(99,102,241,.08);color:#6366f1;flex:0 0 auto;transition:transform .18s ease}" +
      ".ep115-client-trigger[aria-expanded=\"true\"] .ep115-client-trigger-caret{transform:rotate(180deg)}" +
      ".ep115-client-menu{position:fixed;z-index:11000;display:none;width:min(360px,calc(100vw - 24px));max-height:min(300px,46vh);overflow:auto;padding:0;border:1px solid rgba(148,163,184,.2);border-radius:18px;background:#fff;box-shadow:0 22px 50px rgba(15,23,42,.2),0 0 0 1px rgba(99,102,241,.05);box-sizing:border-box}" +
      ".ep115-client-menu.is-open{display:flex;flex-direction:column;gap:0;animation:ep115-dropdown-in .14s ease-out}" +
      ".ep115-client-menu-head{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:10px 12px 8px;position:sticky;top:0;z-index:5;margin:0;background:#fff;border-bottom:1px solid rgba(148,163,184,.14);box-shadow:0 8px 16px rgba(255,255,255,.95)}" +
      ".ep115-client-menu-title{font-size:11px;font-weight:900;color:#64748b;letter-spacing:.02em}" +
      ".ep115-client-menu-meta{font-size:10px;font-weight:800;color:#94a3b8}" +
      ".ep115-client-menu-body{display:flex;flex-direction:column;gap:6px;padding:8px}" +
      ".ep115-client-group{display:flex;flex-direction:column;gap:4px;padding:2px 0 4px}" +
      ".ep115-client-group + .ep115-client-group{border-top:1px solid rgba(148,163,184,.14);padding-top:8px;margin-top:2px}" +
      ".ep115-client-group-head{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:2px 8px}" +
      ".ep115-client-group-title{font-size:11px;font-weight:900;color:#64748b}" +
      ".ep115-client-group-count{font-size:10px;font-weight:800;color:#94a3b8}" +
      ".ep115-client-options{display:flex;flex-direction:column;gap:4px}" +
      ".ep115-client-option{appearance:none;width:100%;border:1px solid transparent;border-radius:12px;background:transparent;color:#0f172a;padding:9px 10px;min-height:42px;display:flex;align-items:center;justify-content:space-between;gap:10px;text-align:left;cursor:pointer;transition:border-color .15s ease,box-shadow .15s ease,background .15s ease}" +
      ".ep115-client-option:hover{background:rgba(238,242,255,.78);border-color:rgba(99,102,241,.14)}" +
      ".ep115-client-option:focus-visible{outline:3px solid rgba(99,102,241,.45);outline-offset:1px}" +
      ".ep115-client-option.is-active{border-color:rgba(99,102,241,.34);background:linear-gradient(180deg,rgba(238,242,255,.98),rgba(224,231,255,.88));box-shadow:0 0 0 1px rgba(99,102,241,.08)}" +
      ".ep115-client-option-main{display:flex;align-items:center;gap:8px;min-width:0}" +
      ".ep115-client-option-platform{font-size:13px;font-weight:800;color:#0f172a;line-height:1.2;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" +
      ".ep115-client-option-meta{display:flex;align-items:center;gap:6px;flex:0 0 auto}" +
      ".ep115-client-option-check{width:18px;height:18px;border-radius:999px;display:inline-flex;align-items:center;justify-content:center;background:rgba(99,102,241,.12);color:#4f46e5;font-size:10px;font-weight:900;opacity:0}" +
      ".ep115-client-option.is-active .ep115-client-option-check{opacity:1}" +
      ".ep115-chip{display:inline-flex;align-items:center;gap:4px;border-radius:999px;padding:3px 8px;font-size:10px;font-weight:800;line-height:1;letter-spacing:.01em;white-space:nowrap}" +
      ".ep115-chip-life{background:rgba(99,102,241,.1);color:#4f46e5}" +
      ".ep115-chip-classic{background:rgba(14,165,233,.1);color:#0284c7}" +
      ".ep115-chip-admin{background:rgba(245,158,11,.12);color:#d97706}" +
      ".ep115-chip-soft{background:rgba(148,163,184,.12);color:#64748b}" +
      ".ep115-client-empty{padding:14px;border-radius:14px;background:rgba(248,250,252,.95);color:#64748b;font-size:12px;font-weight:700;text-align:center}" +
      ".dark .ep115-client-trigger{background:rgba(17,24,39,.82);border-color:#3f3f46;color:#f8fafc}" +
      ".dark .ep115-client-trigger[aria-expanded=\"true\"]{background:#111827;border-color:#818cf8}" +
      ".dark .ep115-client-trigger-title{color:#f8fafc}.dark .ep115-client-trigger-sub{color:#94a3b8}" +
      ".dark .ep115-client-trigger-caret{background:rgba(99,102,241,.18);color:#c7d2fe}" +
      ".dark .ep115-client-menu{background:#18181b;border-color:rgba(255,255,255,.08);box-shadow:0 24px 52px rgba(0,0,0,.5)}" +
      ".dark .ep115-client-menu-head{background:#18181b;border-bottom-color:rgba(255,255,255,.08);box-shadow:0 8px 16px rgba(24,24,27,.95)}" +
      ".dark .ep115-client-menu-title,.dark .ep115-client-group-title{color:#a1a1aa}.dark .ep115-client-menu-meta,.dark .ep115-client-group-count{color:#71717a}" +
      ".dark .ep115-client-group + .ep115-client-group{border-top-color:rgba(255,255,255,.08)}" +
      ".dark .ep115-client-option{color:#f8fafc}.dark .ep115-client-option:hover{background:rgba(49,46,129,.28);border-color:rgba(129,140,248,.22)}" +
      ".dark .ep115-client-option.is-active{border-color:rgba(129,140,248,.45);background:linear-gradient(180deg,rgba(49,46,129,.42),rgba(30,27,75,.5))}" +
      ".dark .ep115-client-option-platform{color:#f8fafc}.dark .ep115-client-option-check{background:rgba(99,102,241,.22);color:#c7d2fe}" +
      ".dark .ep115-client-empty{background:rgba(39,39,42,.9);color:#a1a1aa}" +
      ".ep115-profile-modal .ep115-client-trigger{min-height:48px;border-radius:13px;background:rgba(255,255,255,.88)}" +
      ".ep115-profile-modal .ep115-client-trigger:hover{border-color:#a5b4fc}.dark .ep115-profile-modal .ep115-client-trigger{background:rgba(17,24,39,.76);border-color:#3f3f46}" +
      "@keyframes ep115-dropdown-in{from{opacity:0;transform:translateY(-4px) scale(.985)}to{opacity:1;transform:translateY(0) scale(1)}}" +
      "@media(max-width:520px){.ep115-client-menu{width:min(100vw - 20px,420px);max-height:min(340px,50vh)}.ep115-client-trigger{min-height:46px}}" +
      "@media(prefers-reduced-motion:reduce){.ep115-client-menu.is-open{animation:none!important}}" +
      ".ep115-qr{display:block;width:220px;max-width:100%;margin:14px auto 0;border-radius:16px;background:#fff;padding:8px}" +
      ".ep115-qr-countdown{margin:8px auto 0;text-align:center;font-size:11px;font-weight:800;line-height:1.4;color:#64748b}.ep115-qr-countdown.is-expiring{color:#d97706}.ep115-qr-countdown.is-refreshing{color:#4f46e5}.dark .ep115-qr-countdown{color:#94a3b8}.dark .ep115-qr-countdown.is-expiring{color:#fbbf24}.dark .ep115-qr-countdown.is-refreshing{color:#c7d2fe}" +
      ".ep115-status{min-height:20px;margin:12px 0 0;font-size:12px;color:#475569}.dark .ep115-status{color:#cbd5e1}" +
      ".ep115-binding-status{margin:0;padding:0;border:0;background:transparent;font:inherit;color:inherit}.ep115-binding-status-title{font-weight:800;color:#334155}.dark .ep115-binding-status-title{color:#f8fafc}.ep115-binding-status-detail{margin-top:3px}" +
      ".ep115-hidden{display:none!important}.ep115-profile-modal{position:fixed;inset:0;z-index:10050;display:flex;align-items:center;justify-content:center;padding:20px;background:rgba(15,23,42,.62);backdrop-filter:blur(12px) saturate(125%);-webkit-backdrop-filter:blur(12px) saturate(125%);animation:ep115-profile-overlay-in .18s ease-out}" +
      ".ep115-profile-modal .ep115-profile-surface{position:relative;width:min(540px,100%);max-height:calc(100vh - 40px);overflow:auto;text-align:left;border-radius:28px;border-color:rgba(255,255,255,.72);background:linear-gradient(145deg,rgba(255,255,255,.96),rgba(248,250,252,.90));box-shadow:0 30px 85px rgba(15,23,42,.32),0 0 0 1px rgba(99,102,241,.05);animation:ep115-profile-card-in .22s cubic-bezier(.2,.8,.2,1)}.dark .ep115-profile-modal .ep115-profile-surface{border-color:rgba(255,255,255,.1);background:linear-gradient(145deg,rgba(39,39,42,.97),rgba(24,24,27,.95));box-shadow:0 32px 90px rgba(0,0,0,.56),0 0 55px rgba(99,102,241,.10)}" +
      ".ep115-profile-modal .ep115-heading{display:flex;align-items:center;gap:12px;min-width:0}.ep115-profile-modal .ep115-heading-copy{min-width:0}.ep115-profile-modal .ep115-brand-icon{display:grid;place-items:center;flex:0 0 44px;width:44px;height:44px;border-radius:14px;background:linear-gradient(135deg,#6366f1,#8b5cf6);color:#fff;box-shadow:0 10px 22px rgba(99,102,241,.28);font-size:18px}.ep115-profile-modal .ep115-title-row{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.ep115-profile-modal .ep115-title{font-size:17px;font-weight:850;letter-spacing:-.01em}.ep115-profile-modal .ep115-trust{display:inline-flex;align-items:center;gap:5px;padding:3px 7px;border:1px solid rgba(99,102,241,.18);border-radius:999px;background:rgba(99,102,241,.08);color:#4f46e5;font-size:10px;font-weight:800;white-space:nowrap}.dark .ep115-profile-modal .ep115-trust{border-color:rgba(129,140,248,.25);background:rgba(99,102,241,.16);color:#c7d2fe}.ep115-profile-modal .ep115-sub{line-height:1.55}" +
      ".ep115-profile-modal .ep115-summary{margin:0 0 16px;padding:11px 12px;border:1px solid rgba(99,102,241,.12);border-radius:13px;background:rgba(238,242,255,.72)}.ep115-profile-modal .ep115-summary-main{align-items:flex-start}.ep115-profile-modal .ep115-summary-icon{margin-top:2px}.ep115-profile-modal .ep115-summary-copy{gap:3px}.ep115-profile-modal .ep115-summary-icon{color:#6366f1;margin-top:0}.dark .ep115-profile-modal .ep115-summary{color:#dbeafe;border-color:rgba(129,140,248,.18);background:rgba(49,46,129,.18)}.ep115-profile-modal .ep115-summary.is-bound{border-color:rgba(16,185,129,.24)}.ep115-profile-modal .ep115-summary.is-unavailable{border-color:rgba(245,158,11,.3)}" +
      ".ep115-profile-modal .ep115-tabs{padding:4px;border:1px solid rgba(148,163,184,.18);border-radius:15px;background:rgba(226,232,240,.68)}.dark .ep115-profile-modal .ep115-tabs{border-color:rgba(255,255,255,.07);background:rgba(24,24,27,.72)}.ep115-profile-modal .ep115-mode{display:flex;align-items:center;justify-content:center;gap:7px;flex:1;min-height:42px;background:transparent;color:#64748b}.dark .ep115-profile-modal .ep115-mode{background:transparent;color:#a1a1aa}.ep115-profile-modal .ep115-mode.is-active{background:#fff;color:#4f46e5;box-shadow:0 4px 14px rgba(15,23,42,.09)}.dark .ep115-profile-modal .ep115-mode.is-active{background:#3f3f46;color:#c7d2fe;box-shadow:0 5px 16px rgba(0,0,0,.25)}" +
      ".ep115-profile-modal .ep115-btn{min-height:42px;transition:transform .18s ease,box-shadow .18s ease,background-color .18s ease,color .18s ease}.ep115-profile-modal .ep115-btn:not(:disabled):hover{transform:translateY(-1px)}.ep115-profile-modal .ep115-primary{background:linear-gradient(135deg,#6366f1,#7c3aed);color:#fff;box-shadow:0 9px 20px rgba(99,102,241,.24)}.ep115-profile-modal .ep115-primary:not(:disabled):hover{box-shadow:0 12px 26px rgba(99,102,241,.32)}.ep115-profile-modal .ep115-secondary{background:#eef2f7;color:#475569}.dark .ep115-profile-modal .ep115-secondary{background:#2c2c2e;color:#e5e7eb}" +
      ".ep115-profile-modal .ep115-field{margin:11px 0}.ep115-profile-modal .ep115-field select,.ep115-profile-modal .ep115-field textarea,.ep115-profile-modal .ep115-field input{min-height:44px;border-radius:13px;background:rgba(255,255,255,.88);transition:border-color .18s ease,box-shadow .18s ease,background-color .18s ease}.ep115-profile-modal .ep115-field select:hover,.ep115-profile-modal .ep115-field textarea:hover,.ep115-profile-modal .ep115-field input:hover{border-color:#a5b4fc}.dark .ep115-profile-modal .ep115-field select,.dark .ep115-profile-modal .ep115-field textarea,.dark .ep115-profile-modal .ep115-field input{background:rgba(17,24,39,.76);border-color:#3f3f46}.ep115-profile-modal .ep115-field textarea{min-height:96px;line-height:1.55}.ep115-profile-modal .ep115-actions{margin-top:16px}.ep115-profile-modal .ep115-qr{margin-top:15px;border:1px solid rgba(148,163,184,.22);border-radius:18px;padding:10px;box-shadow:0 14px 32px rgba(15,23,42,.12)}" +
      ".ep115-profile-modal .ep115-status:not(:empty){display:flex;align-items:center;gap:8px;min-height:0;padding:9px 11px;border:1px solid rgba(99,102,241,.14);border-radius:12px;background:rgba(238,242,255,.72);line-height:1.45}.ep115-profile-modal .ep115-status:empty{min-height:0;margin:0;padding:0;border:0;background:transparent}.ep115-profile-modal .ep115-status:not(:empty):before{content:'\\f05a';font-family:'Font Awesome 6 Free';font-weight:900;color:#6366f1}.dark .ep115-profile-modal .ep115-status:not(:empty){border-color:rgba(129,140,248,.18);background:rgba(49,46,129,.18);color:#dbeafe}" +
      ".ep115-close{display:grid;place-items:center;flex:0 0 40px;width:40px;height:40px;border:0;border-radius:12px;background:#e2e8f0;color:#334155;font-size:24px;line-height:1;cursor:pointer;transition:.15s ease}.ep115-close:hover{background:#cbd5e1}.dark .ep115-close{background:#2c2c2e;color:#e5e7eb}.dark .ep115-close:hover{background:#3f3f46}" +
      ".ep115-profile-modal .ep115-close{border:1px solid rgba(148,163,184,.16);border-radius:13px;background:rgba(241,245,249,.82);color:#475569;font-size:22px;transition:.18s ease}.ep115-profile-modal .ep115-close:hover{background:#e2e8f0;color:#1e293b;transform:rotate(3deg)}.dark .ep115-profile-modal .ep115-close{border-color:rgba(255,255,255,.08);background:#2c2c2e;color:#e5e7eb}.dark .ep115-profile-modal .ep115-close:hover{background:#3f3f46;color:#fff}" +
      ".ep115-profile-modal button:focus-visible,.ep115-profile-modal select:focus-visible,.ep115-profile-modal textarea:focus-visible,.ep115-profile-modal input:focus-visible{outline:3px solid rgba(99,102,241,.45);outline-offset:2px}.ep115-modal-open{overflow:hidden}" +
      ".ep115-admin-panel{display:none}" +
      ".ep115-bind-cell{min-width:132px}" +
      ".ep115-bind-stack{display:flex;flex-direction:column;gap:4px;align-items:flex-start}" +
      ".ep115-bind-pill{display:inline-flex;align-items:center;gap:5px;border-radius:999px;padding:3px 8px;font-size:10px;font-weight:800;line-height:1.2;white-space:nowrap}" +
      ".ep115-bind-pill.is-bound{background:rgba(16,185,129,.12);color:#059669}" +
      ".ep115-bind-pill.is-unbound{background:rgba(148,163,184,.14);color:#64748b}" +
      ".ep115-bind-pill.is-loading{background:rgba(99,102,241,.10);color:#6366f1}" +
      ".ep115-bind-pill.is-error{background:rgba(245,158,11,.14);color:#d97706}" +
      ".dark .ep115-bind-pill.is-bound{background:rgba(16,185,129,.18);color:#34d399}" +
      ".dark .ep115-bind-pill.is-unbound{background:rgba(148,163,184,.16);color:#94a3b8}" +
      ".dark .ep115-bind-pill.is-loading{background:rgba(99,102,241,.18);color:#a5b4fc}" +
      ".dark .ep115-bind-pill.is-error{background:rgba(245,158,11,.18);color:#fbbf24}" +
      ".ep115-bind-sid{font-size:10px;font-weight:700;color:#64748b;font-variant-numeric:tabular-nums}" +
      ".dark .ep115-bind-sid{color:#94a3b8}" +
      ".ep115-bind-sid.is-missing{color:#94a3b8;font-weight:600}" +
      "#ep115-profile-toggle{position:relative;z-index:20;cursor:pointer;pointer-events:auto;-webkit-tap-highlight-color:transparent;background-color:#faf5ff;color:#9333ea;border:1px solid #e9d5ff;transition:background-color .15s ease,color .15s ease,border-color .15s ease,box-shadow .15s ease,transform .15s ease}" +"#ep115-profile-toggle:hover{background-color:#f3e8ff;color:#7e22ce;border-color:#d8b4fe}" +"#ep115-profile-toggle:active{transform:scale(.98)}" +".dark #ep115-profile-toggle{background-color:rgba(168,85,247,.10);color:#c084fc;border-color:rgba(168,85,247,.20)}" +".dark #ep115-profile-toggle:hover{background-color:rgba(168,85,247,.20);color:#d8b4fe;border-color:rgba(192,132,252,.35)}" +"#ep115-profile-toggle.ep115-toggle-anomaly{box-shadow:inset 0 0 0 1px rgba(239,68,68,.45);color:#b91c1c}" +
      ".dark #ep115-profile-toggle.ep115-toggle-anomaly{color:#fecaca;box-shadow:inset 0 0 0 1px rgba(248,113,113,.45)}" +
      ".ep115-field-required{margin-left:6px;color:#dc2626;font-size:10px;font-weight:800}" +
      ".dark .ep115-field-required{color:#f87171}" +
      ".ep115-field input:required:invalid{border-color:#fca5a5}" +
      ".dark .ep115-field input:required:invalid{border-color:#f87171}" +

      "@keyframes ep115-profile-overlay-in{from{opacity:0}to{opacity:1}}@keyframes ep115-profile-card-in{from{opacity:0;transform:translateY(10px) scale(.975)}to{opacity:1;transform:translateY(0) scale(1)}}" +
      "@media(prefers-reduced-motion:reduce){.ep115-profile-modal,.ep115-profile-modal .ep115-profile-surface{animation:none!important}.ep115-profile-modal *{transition:none!important}}" +
      "@media(max-width:520px){.ep115-profile-modal{align-items:center;justify-content:center;padding:max(12px,env(safe-area-inset-top)) max(12px,env(safe-area-inset-right)) max(12px,env(safe-area-inset-bottom)) max(12px,env(safe-area-inset-left))}.ep115-profile-modal .ep115-profile-surface{width:min(100%,420px);max-height:min(calc(100vh - 24px),calc(100dvh - 24px));margin:0 auto;border-radius:24px;padding:18px}.ep115-profile-modal .ep115-actions{flex-direction:column-reverse}.ep115-profile-modal .ep115-qr{width:190px;margin-left:auto;margin-right:auto}.ep115-profile-modal .ep115-brand-icon{width:40px;height:40px;flex-basis:40px}.ep115-profile-modal .ep115-trust{display:none}}";
    document.head.appendChild(style);
  }

  function makeButton(text, className) {
    var button = document.createElement("button");
    button.type = "button";
    button.className = "ep115-btn " + className;
    button.textContent = text;
    return button;
  }

  function makeSelect(id) {
    var select = document.createElement("select");
    select.id = id;
    select.name = id;
    return select;
  }

  function makeField(labelText, control) {
    var label = document.createElement("label");
    label.className = "ep115-field";
    label.appendChild(document.createTextNode(labelText));
    label.appendChild(control);
    return label;
  }

  function makeBindingControls(prefix, targetText) {
    var root = document.createElement("section");
    root.id = prefix + "-binding";
    root.className = "ep115-card";
    root.setAttribute("aria-label", "115 账号绑定");

    var head = document.createElement("div");
    head.className = "ep115-head";
    var heading = document.createElement("div");
    var title = document.createElement("div");
    title.className = "ep115-title";
    title.textContent = "115 账号绑定";
    var subtitle = document.createElement("div");
    subtitle.className = "ep115-sub";
    subtitle.textContent = "扫码或 Cookie 绑定；必须填写 CID，否则无法转存播放";
    heading.appendChild(title);
    heading.appendChild(subtitle);
    head.appendChild(heading);
    root.appendChild(head);

    var summary = document.createElement("div");
    summary.className = "ep115-summary";
    summary.setAttribute("role", "status");
    summary.setAttribute("aria-live", "polite");

    var summaryMain = document.createElement("div");
    summaryMain.className = "ep115-summary-main";

    var summaryIcon = document.createElement("span");
    summaryIcon.className = "ep115-summary-icon";
    summaryIcon.setAttribute("aria-hidden", "true");
    var summaryIconGlyph = document.createElement("i");
    summaryIconGlyph.className = "fa-solid fa-user-shield";
    summaryIcon.appendChild(summaryIconGlyph);

    var summaryCopy = document.createElement("div");
    summaryCopy.className = "ep115-summary-copy";

    var target = document.createElement("span");
    target.className = "ep115-target ep115-summary-target";
    target.textContent = safeText(targetText || "当前用户");

    var bindingStatus = document.createElement("span");
    bindingStatus.className = "ep115-binding-status ep115-summary-detail";

    summaryCopy.appendChild(target);
    summaryCopy.appendChild(bindingStatus);
    summaryMain.appendChild(summaryIcon);
    summaryMain.appendChild(summaryCopy);
    summary.appendChild(summaryMain);
    root.appendChild(summary);

    var tabs = document.createElement("div");
    tabs.className = "ep115-tabs";
    var qrButton = makeButton("扫码", "ep115-mode is-active");
    var cookieButton = makeButton("Cookie", "ep115-mode");
    qrButton.setAttribute("aria-pressed", "true");
    cookieButton.setAttribute("aria-pressed", "false");
    tabs.appendChild(qrButton);
    tabs.appendChild(cookieButton);
    root.appendChild(tabs);

    var qrPanel = document.createElement("div");
    var qrClient = makeSelect(prefix + "-qr-client");
    qrPanel.appendChild(makeField("选择扫码客户端", qrClient));
    var qrImage = document.createElement("img");
    qrImage.className = "ep115-qr ep115-hidden";
    qrImage.alt = "115 登录二维码";
    qrPanel.appendChild(qrImage);
    var qrCountdown = document.createElement("p");
    qrCountdown.className = "ep115-qr-countdown ep115-hidden";
    qrCountdown.setAttribute("role", "timer");
    qrCountdown.setAttribute("aria-live", "polite");
    qrCountdown.textContent = "二维码有效期 --:--";
    qrPanel.appendChild(qrCountdown);
    root.appendChild(qrPanel);

    var cookiePanel = document.createElement("div");
    cookiePanel.className = "ep115-hidden";
    var cookieClient = makeSelect(prefix + "-cookie-client");
    cookiePanel.appendChild(makeField("选择 Cookie 客户端", cookieClient));
    var cookieInput = document.createElement("textarea");
    cookieInput.id = prefix + "-cookie";
    cookieInput.name = prefix + "-cookie";
    cookieInput.autocomplete = "off";
    cookieInput.spellcheck = false;
    cookieInput.placeholder = "填写完整 115 Cookie；页面不会回显";
    cookiePanel.appendChild(makeField("115 Cookie", cookieInput));
    root.appendChild(cookiePanel);

    var sidInput = document.createElement("input");
    sidInput.type = "text";
    sidInput.id = prefix + "-cid";
    sidInput.name = prefix + "-cid";
    sidInput.autocomplete = "off";
    sidInput.spellcheck = false;
    sidInput.inputMode = "text";
    sidInput.maxLength = 128;
    sidInput.placeholder = "填写即保存 115 CID；关闭卡片也不会丢失";
    sidInput.required = false;
    sidInput.removeAttribute("aria-required");
    sidInput.setAttribute("autocomplete", "off");
    root.appendChild(makeField("115 CID（填写即保存）", sidInput));

    var actions = document.createElement("div");
    actions.className = "ep115-actions";
    var action = makeButton("生成二维码", "ep115-primary");
    var cancel = makeButton("取消", "ep115-secondary");
    actions.appendChild(action);
    actions.appendChild(cancel);
    root.appendChild(actions);

    var status = document.createElement("p");
    status.className = "ep115-status";
    status.setAttribute("role", "status");
    status.setAttribute("aria-live", "polite");
    root.appendChild(status);

    return {
      root: root,
      summary: summary,
      target: target,
      bindingStatus: bindingStatus,
      qrButton: qrButton,
      cookieButton: cookieButton,
      qrPanel: qrPanel,
      cookiePanel: cookiePanel,
      qrClient: qrClient,
      cookieClient: cookieClient,
      cookieInput: cookieInput,
      sidInput: sidInput,
      qrImage: qrImage,
      qrCountdown: qrCountdown,
      action: action,
      cancel: cancel,
      status: status
    };
  }

  function decorateProfileControls(controls) {
    controls.root.classList.add("ep115-profile-surface");
    var head = controls.root.querySelector(".ep115-head");
    var heading = head && head.firstElementChild;
    var title = heading && heading.querySelector(".ep115-title");
    var subtitle = heading && heading.querySelector(".ep115-sub");
    if (heading && title && subtitle) {
      heading.classList.add("ep115-heading");
      var brandIcon = document.createElement("span");
      brandIcon.className = "ep115-brand-icon";
      brandIcon.setAttribute("aria-hidden", "true");
      var brandIconGlyph = document.createElement("i");
      brandIconGlyph.className = "fa-solid fa-cloud-arrow-up";
      brandIcon.appendChild(brandIconGlyph);

      var headingCopy = document.createElement("div");
      headingCopy.className = "ep115-heading-copy";
      var titleRow = document.createElement("div");
      titleRow.className = "ep115-title-row";
      title.textContent = "绑定 115 账号";
      var trust = document.createElement("span");
      trust.className = "ep115-trust";
      var trustIcon = document.createElement("i");
      trustIcon.className = "fa-solid fa-shield-halved";
      trustIcon.setAttribute("aria-hidden", "true");
      trust.appendChild(trustIcon);
      trust.appendChild(document.createTextNode("安全提交"));
      titleRow.appendChild(title);
      titleRow.appendChild(trust);
      subtitle.textContent = "选择扫码或 Cookie；必须填写 CID，否则无法转存播放";
      headingCopy.appendChild(titleRow);
      headingCopy.appendChild(subtitle);
      heading.appendChild(brandIcon);
      heading.appendChild(headingCopy);
    }

    var tabs = controls.qrButton.parentNode;
    tabs.setAttribute("role", "group");
    tabs.setAttribute("aria-label", "选择绑定方式");
    controls.qrButton.textContent = "";
    var qrButtonIcon = document.createElement("i");
    qrButtonIcon.className = "fa-solid fa-qrcode";
    qrButtonIcon.setAttribute("aria-hidden", "true");
    controls.qrButton.appendChild(qrButtonIcon);
    controls.qrButton.appendChild(document.createTextNode("扫码绑定"));
    controls.cookieButton.textContent = "";
    var cookieButtonIcon = document.createElement("i");
    cookieButtonIcon.className = "fa-solid fa-cookie-bite";
    cookieButtonIcon.setAttribute("aria-hidden", "true");
    controls.cookieButton.appendChild(cookieButtonIcon);
    controls.cookieButton.appendChild(document.createTextNode("Cookie 绑定"));
  }

  function setStatus(state, text, options) {
    if (!state || !state.controls) return;
    var opts = options || {};
    // Avoid background status refresh overwriting an in-flight bind message.
    if (
      state.busy &&
      !opts.force &&
      !opts.allowDuringBusy &&
      text !== state.controls.status.textContent
    ) {
      var next = text || "";
      if (
        next.indexOf("正在生成二维码") < 0 &&
        next.indexOf("正在验证并绑定") < 0 &&
        next.indexOf("已扫码") < 0 &&
        next.indexOf("等待扫码") < 0
      ) {
        return;
      }
    }
    state.controls.status.textContent = text || "";
  }

  var BINDING_STATUS_RETRY_DELAYS = [5000, 12000, 25000, 45000, 60000];
  var QR_POLL_RETRY_DELAYS = [8000, 15000, 30000, 45000, 60000];
  var QR_REFRESH_RETRY_DELAYS = [2000, 5000, 10000, 20000, 30000, 60000];
  var DEFAULT_QR_TTL_SECONDS = 600;
  var QR_POLL_INTERVAL_MS = 2500;

  function retryDelay(delays, failureCount) {
    var index = Math.max(0, Math.min(delays.length - 1, failureCount - 1));
    return delays[index];
  }

  function finiteSeconds(value) {
    var number = Number(value);
    return Number.isFinite(number) && number >= 0 ? number : null;
  }

  function formatQrRemaining(seconds) {
    var total = Math.max(0, Math.ceil(Number(seconds) || 0));
    var minutes = Math.floor(total / 60);
    var remainder = total % 60;
    return (
      String(minutes).padStart(2, "0") +
      ":" +
      String(remainder).padStart(2, "0")
    );
  }

  function clearQrExpiry(state, hide) {
    if (!state) return;
    if (state.qrCountdownTimer) window.clearTimeout(state.qrCountdownTimer);
    state.qrCountdownTimer = null;
    state.qrExpiresAt = 0;
    state.qrExpiresIn = 0;
    state.qrCountdownToken = null;
    state.qrCountdownCycle = 0;
    if (hide !== false && state.controls && state.controls.qrCountdown) {
      state.controls.qrCountdown.classList.add("ep115-hidden");
      state.controls.qrCountdown.classList.remove(
        "is-expiring",
        "is-refreshing"
      );
      state.controls.qrCountdown.textContent = "二维码有效期 --:--";
    }
  }

  function renderQrCountdown(state, remainingSeconds, refreshing) {
    if (!state || !state.controls || !state.controls.qrCountdown) return;
    var node = state.controls.qrCountdown;
    node.classList.remove("ep115-hidden");
    node.classList.toggle("is-expiring", !refreshing && remainingSeconds <= 60);
    node.classList.toggle("is-refreshing", !!refreshing);
    node.textContent = refreshing
      ? "二维码已失效，正在刷新…"
      : "二维码有效期 " + formatQrRemaining(remainingSeconds);
  }

  function qrCycleIsCurrent(state, token, cycle) {
    return !!(
      state &&
      safeText(state.token) === safeText(token) &&
      state.qrCycleId === cycle &&
      state.mode === "qr" &&
      !profileDialogUnavailable(state)
    );
  }

  function clearQrRefreshRetry(state, resetCount) {
    if (!state) return;
    if (state.qrRefreshTimer) window.clearTimeout(state.qrRefreshTimer);
    state.qrRefreshTimer = null;
    if (resetCount !== false) state.qrRefreshRetryCount = 0;
  }

  function cancelQrAutoRefresh(state) {
    if (!state) return;
    state.qrRefreshRequested = false;
    clearQrRefreshRetry(state, true);
  }

  function bindingOperationIsCurrent(state, operationId) {
    return !!(
      state &&
      state.bindingOperationId === operationId &&
      !state.closing
    );
  }

  function scheduleQrPoll(state, delay, token, cycle) {
    if (!qrCycleIsCurrent(state, token, cycle)) return;
    if (state.pollTimer) window.clearTimeout(state.pollTimer);
    state.pollTimer = window.setTimeout(function () {
      state.pollTimer = null;
      if (qrCycleIsCurrent(state, token, cycle)) pollQr(state);
    }, Math.max(0, Number(delay) || 0));
  }

  function scheduleQrRefreshRetry(state) {
    if (
      !state ||
      !state.qrRefreshRequested ||
      state.qrRefreshInFlight ||
      profileDialogUnavailable(state)
    ) {
      return;
    }
    if (state.qrRefreshTimer) return;
    var failures = (state.qrRefreshRetryCount || 0) + 1;
    state.qrRefreshRetryCount = failures;
    var delay = retryDelay(QR_REFRESH_RETRY_DELAYS, failures);
    setStatus(
      state,
      "二维码刷新暂时失败，" +
        Math.ceil(delay / 1000) +
        " 秒后自动重试…",
      { force: true }
    );
    state.qrRefreshTimer = window.setTimeout(function () {
      state.qrRefreshTimer = null;
      runQrRefresh(state);
    }, delay);
  }

  function armQrCountdown(state, payload, token, cycle) {
    if (!state) return;
    clearQrExpiry(state, false);
    // The CMS QR reservation can expire before the outer binding session.
    // Prefer its exact remaining lifetime when the endpoint provides it.
    var seconds = finiteSeconds(payload && payload.qr_expires_in);
    if (seconds === null) {
      seconds = finiteSeconds(payload && payload.expires_in);
    }
    if (seconds === null) {
      var sessionRemaining =
        state.sessionExpiresAt > 0
          ? Math.max(0, (state.sessionExpiresAt - Date.now()) / 1000)
          : null;
      seconds =
        sessionRemaining === null
          ? DEFAULT_QR_TTL_SECONDS
          : Math.min(DEFAULT_QR_TTL_SECONDS, sessionRemaining);
    }
    var expiresAt = Date.now() + seconds * 1000;
    state.qrExpiresAt = expiresAt;
    state.qrExpiresIn = seconds;
    state.qrCountdownToken = token;
    state.qrCountdownCycle = cycle;

    var tick = function () {
      if (
        state.qrCountdownToken !== token ||
        state.qrCountdownCycle !== cycle ||
        !qrCycleIsCurrent(state, token, cycle)
      ) {
        state.qrCountdownTimer = null;
        return;
      }
      var remainingMs = expiresAt - Date.now();
      var remainingSeconds = Math.max(0, Math.ceil(remainingMs / 1000));
      renderQrCountdown(state, remainingSeconds, false);
      if (remainingMs <= 0) {
        state.qrCountdownTimer = null;
        requestQrRefresh(state, token, cycle, "expired");
        return;
      }
      state.qrCountdownTimer = window.setTimeout(tick, 1000);
    };
    tick();
  }

  function clearBindingStatusRetry(state, resetCount) {
    if (!state) return;
    if (state.bindingStatusRetryTimer) {
      window.clearTimeout(state.bindingStatusRetryTimer);
    }
    state.bindingStatusRetryTimer = null;
    if (resetCount !== false) state.bindingStatusRetryCount = 0;
  }

  function invalidateBindingStatus(state) {
    if (!state) return;
    clearBindingStatusRetry(state, true);
    state.bindingStatusRequest = (state.bindingStatusRequest || 0) + 1;
  }

  function renderBindingStatus(state, status, data) {
    if (!state || !state.controls || !state.controls.bindingStatus) return;
    var area = state.controls.bindingStatus;
    var target = state.controls.target;
    var summary = state.controls.summary || null;
    var payload = data || {};
    var previousBound = !!state.bound;
    var embyName =
      safeText(payload.emby_name) ||
      (target ? safeText(target.textContent) : "") ||
      "当前用户";
    area.className = "ep115-binding-status ep115-summary-detail";
    area.textContent = "";
    if (summary && summary.classList) {
      summary.className = "ep115-summary";
    }
    if (target && status !== "loading") {
      // Keep a single identity line; avoid "绑定对象 / 当前 Emby" duplication.
      target.textContent = embyName;
    }
    if (status === "loading") {
      area.textContent = "正在读取绑定状态…";
      return;
    }
    if (status === "unavailable") {
      if (summary && summary.classList) summary.classList.add("is-unavailable");
      area.textContent =
        safeText(payload.message) || "绑定状态暂不可用，请稍后重试。";
      return;
    }
    if (status === "bound" && payload.bound) {
      var nickname = safeText(payload["115_user_name"]) || "未命名账号";
      var client = safeText(payload.client_label);
      var sid = safeText(payload.cid) || safeText(payload.sid);
      var accountStatus = safeText(payload.account_status) || "unknown";
      var accountOk = payload.account_ok;
      var isPlaceholder = !!payload.is_placeholder;
      var anomaly = payload.anomaly === true || accountOk === false || accountStatus === "invalid";
      var primary = "115：" + nickname + (client ? " · " + client : "");
      if (isPlaceholder) primary += " · 播放小号";
      if (anomaly) {
        primary += " · 状态异常";
        if (summary && summary.classList) summary.classList.add("is-anomaly");
        area.className = "ep115-binding-status ep115-summary-detail is-anomaly";
      } else {
        if (summary && summary.classList) summary.classList.add("is-bound");
        if (accountStatus === "ok") primary += " · 状态正常";
      }
      var metaParts = [];
      if (sid) metaParts.push("CID " + sid);
      else metaParts.push("无 CID");
      var msg = safeText(payload.account_message);
      if (msg) {
        // account_message is like "紫风COPY 可用，容量：1.39TB / 54.22TB".
        // Nickname is already shown; keep capacity only to avoid duplicates.
        var capacityMatch = msg.match(/容量[：:]\s*(.+)$/);
        if (capacityMatch && capacityMatch[1]) {
          metaParts.push("容量 " + capacityMatch[1].trim());
        } else {
          var cleaned = msg;
          if (nickname && cleaned.indexOf(nickname) === 0) {
            cleaned = cleaned.slice(nickname.length).replace(/^[，,\s]+/, "");
          }
          cleaned = cleaned.replace(/^可用[，,\s]*/, "").trim();
          if (cleaned && cleaned !== nickname) metaParts.push(cleaned);
        }
      }
      while (area.firstChild) area.removeChild(area.firstChild);
      var primaryLine = document.createElement("span");
      primaryLine.className = "ep115-summary-detail-line";
      primaryLine.textContent = primary;
      area.appendChild(primaryLine);
      if (metaParts.length) {
        var metaLine = document.createElement("span");
        metaLine.className = "ep115-summary-detail-meta";
        metaLine.textContent = metaParts.join(" · ");
        area.appendChild(metaLine);
      }
      state.bound = true;
      state.accountAnomaly = !!anomaly;
      if (state.controls.sidInput) {
        if (sid) setCidInputValue(state, sid, { persist: true });
        else if (!state.controls.sidInput.value) {
          var draft = readCidDraft(state);
          if (draft) setCidInputValue(state, draft, { persist: false });
        }
      }
      if (anomaly) {
        setStatus(
          state,
          "绑定的 115 账号异常/失效；请点下方重新登录或更新 Cookie。"
        );
      }
      syncBindingActionLabel(state);
      return;
    }
    state.bound = false;
    state.accountAnomaly = false;
    var gated = !!(data && (data.gated_user || payload.gated_user));
    area.textContent = gated ? "115：未绑定 · 无法播放" : "115：未绑定";
    if (previousBound && status === "unbound") {
      setStatus(
        state,
        gated
          ? "检测到 CMS 已删除/失效绑定，已同步为未绑定，Emby 将无法播放。"
          : "检测到 CMS 已删除绑定，已同步为未绑定。"
      );
    } else if (status === "unbound" && gated) {
      setStatus(state, "未绑定 115，无法播放；请先完成绑定。");
    }
    syncBindingActionLabel(state);
    // Keep local CID draft so user can re-bind quickly.
    if (state.controls.sidInput && !state.controls.sidInput.value) {
      var unboundDraft = readCidDraft(state);
      if (unboundDraft) setCidInputValue(state, unboundDraft, { persist: false });
    }
  }

  async function refreshBindingStatus(state, options) {
    if (!state || !state.statusUrl) return;
    var opts = options || {};
    var requestId = (state.bindingStatusRequest || 0) + 1;
    var statusUrl = state.statusUrl;
    var targetId = safeText(state.targetId);
    state.bindingStatusRequest = requestId;
    clearBindingStatusRetry(state, false);
    if (opts.retry) {
      renderBindingStatus(state, "unavailable", {
        message: "正在自动重新查询 115 绑定状态…"
      });
    } else {
      renderBindingStatus(state, "loading");
    }
    try {
      var payload = await requestJson(statusUrl);
      if (
        state.bindingStatusRequest !== requestId ||
        state.statusUrl !== statusUrl ||
        safeText(state.targetId) !== targetId
      ) {
        return;
      }
      var data = payload && payload.data;
      if (!data || typeof data !== "object") {
        throw requestError("绑定状态响应异常，系统将自动重试。", 502, true);
      }
      state.bindingStatusRetryCount = 0;
      renderBindingStatus(state, data.bound ? "bound" : "unbound", data);
      if (state.controls && state.controls.toggle) {
        var toggle = state.controls.toggle;
        if (data.bound && (data.anomaly || data.account_ok === false)) {
          toggle.setAttribute("data-ep115-state", "anomaly");
          toggle.title = "115 账号状态异常";
          // Keep label short for grid button.
          if (normalizedText(toggle).indexOf("异常") < 0) {
            // no hard rewrite of children structure; title is enough + optional badge class
          }
          toggle.classList.add("ep115-toggle-anomaly");
        } else {
          toggle.setAttribute("data-ep115-state", data.bound ? "bound" : "unbound");
          toggle.title = data.bound ? "115 已绑定" : "绑定115";
          toggle.classList.remove("ep115-toggle-anomaly");
        }
      }
    } catch (error) {
      if (
        state.bindingStatusRequest !== requestId ||
        state.statusUrl !== statusUrl ||
        safeText(state.targetId) !== targetId
      ) {
        return;
      }
      if (error && error.retryable) {
        var failures = (state.bindingStatusRetryCount || 0) + 1;
        state.bindingStatusRetryCount = failures;
        if (failures <= BINDING_STATUS_RETRY_DELAYS.length) {
          var delay = retryDelay(BINDING_STATUS_RETRY_DELAYS, failures);
          renderBindingStatus(state, "unavailable", {
            message:
              "状态查询短暂失败，" +
              Math.ceil(delay / 1000) +
              " 秒后自动重试…"
          });
          state.bindingStatusRetryTimer = window.setTimeout(function () {
            state.bindingStatusRetryTimer = null;
            if (
              state.statusUrl === statusUrl &&
              safeText(state.targetId) === targetId &&
              !profileDialogUnavailable(state)
            ) {
              refreshBindingStatus(state, { retry: true });
            }
          }, delay);
          return;
        }
      }
      renderBindingStatus(state, "unavailable", {
        message:
          error && error.retryable
            ? "绑定状态连续查询失败，请稍后重新打开此页面。"
            : "绑定状态暂不可用，请稍后重试。"
      });
    }
  }

  function stopPoll(state) {
    if (!state) return;
    if (state.pollTimer) window.clearTimeout(state.pollTimer);
    state.pollTimer = null;
    // Invalidate an in-flight request as well as its timer. The old response
    // must not mutate a newly refreshed QR session.
    state.qrPollRequestId = (state.qrPollRequestId || 0) + 1;
    state.qrCycleId = (state.qrCycleId || 0) + 1;
    state.polling = false;
    state.qrPollFailureCount = 0;
  }

  function clearSensitive(state) {
    if (!state || !state.controls) return;
    state.controls.cookieInput.value = "";
  }

  function cidDraftKey(state) {
    var targetId = state && state.targetId ? String(state.targetId) : "";
    var prefix = state && state.prefix ? String(state.prefix) : "ep115";
    return "ep115.cid.draft." + prefix + "." + (targetId || "self");
  }

  function readCidDraft(state) {
    try {
      if (!window.localStorage) return "";
      return String(window.localStorage.getItem(cidDraftKey(state)) || "").trim();
    } catch (_) {
      return "";
    }
  }

  function writeCidDraft(state, value) {
    try {
      if (!window.localStorage) return;
      var text = String(value || "").trim();
      var key = cidDraftKey(state);
      if (text) window.localStorage.setItem(key, text);
      else window.localStorage.removeItem(key);
    } catch (_) {}
  }

  function clearSid(state) {
    // Intentionally keep CID across modal close; only clear explicit cancel paths.
    if (!state || !state.controls || !state.controls.sidInput) return;
  }

  function currentSid(state) {
    if (!state || !state.controls || !state.controls.sidInput) return "";
    return String(state.controls.sidInput.value || "").trim();
  }

  function setCidInputValue(state, value, options) {
    if (!state || !state.controls || !state.controls.sidInput) return;
    var opts = options || {};
    var text = String(value || "").trim();
    state.controls.sidInput.value = text;
    if (opts.persist !== false) writeCidDraft(state, text);
  }

  async function persistCidNow(state, options) {
    if (!state || !state.controls || !state.controls.sidInput) return false;
    var opts = options || {};
    var cid = currentSid(state);
    writeCidDraft(state, cid);
    // Remote save only after CMS reports currently bound.
    // CMS unbind must not keep trying /cid writes.
    var shouldRemote = !!state.bound && (!!opts.forceRemote || !!opts.allowRemote);
    if (!shouldRemote) {
      if (opts.quiet) return true;
      setStatus(
        state,
        cid
          ? state.bound
            ? "CID 已本地保存。"
            : "CID 已本地保存；当前未绑定，完成绑定后会自动写入。"
          : "已清空本地 CID 草稿。"
      );
      return true;
    }
    if (state.cidSaving) return false;
    state.cidSaving = true;
    try {
      var body = { cid: cid || null };
      if (state.sessionBody) {
        var extra = state.sessionBody() || {};
        if (extra.emby_user_id) body.emby_user_id = extra.emby_user_id;
      }
      var result = await postJson(state.prefix + "/cid", body);
      var saved = safeText(result && (result.cid || result.sid)) || cid;
      setCidInputValue(state, saved, { persist: true });
      if (!opts.quiet) {
        setStatus(state, saved ? "CID 已保存。" : "CID 已清空。");
      }
      refreshBindingStatus(state);
      refreshUsersBindingOverviewAfterWrite();
      return true;
    } catch (error) {
      // Keep local draft even if remote save fails (e.g. not bound yet).
      if (!opts.quiet) {
        var msg = error && error.message ? error.message : "CID 保存失败";
        if (msg.indexOf("尚未绑定") >= 0) {
          setStatus(state, "CID 已本地保存；绑定成功后会自动写入。");
          return true;
        }
        setStatus(state, msg);
      }
      return false;
    } finally {
      state.cidSaving = false;
    }
  }

  function clearQr(state, options) {
    if (!state || !state.controls) return;
    var opts = options || {};
    clearQrExpiry(state);
    if (opts.keepImage) {
      if (
        state.controls.qrImage.getAttribute("src") &&
        state.controls.qrImage.classList
      ) {
        state.controls.qrImage.classList.remove("ep115-hidden");
      }
    } else {
      state.controls.qrImage.removeAttribute("src");
      state.controls.qrImage.classList.add("ep115-hidden");
    }
    state.qrCountdownToken = null;
    state.qrCountdownCycle = 0;
    state.qrPollFailureCount = 0;
  }

  function setBusy(state, busy) {
    if (!state || !state.controls) return;
    state.busy = !!busy;
    state.controls.action.disabled = !!busy;
    state.controls.cancel.disabled = !!busy;
    if (state.controls.close) state.controls.close.disabled = !!busy;
    state.controls.qrButton.disabled = !!busy;
    state.controls.cookieButton.disabled = !!busy;
    if (state.controls.sidInput) state.controls.sidInput.disabled = !!busy;
    [state.controls.qrClient, state.controls.cookieClient].forEach(function (select) {
      var api = select && select._ep115Picker;
      if (api && api.trigger) api.trigger.disabled = !!busy || !select.value;
    });
    if (busy) closeAllClientPickers();
  }

  function populateSelect(select, items, preferred) {
    while (select.firstChild) select.removeChild(select.firstChild);
    (Array.isArray(items) ? items : []).forEach(function (item) {
      var option = document.createElement("option");
      option.value = safeText(item && item.id);
      option.textContent = safeText(item && item.label);
      if (option.value && option.value === preferred) option.selected = true;
      select.appendChild(option);
    });
  }

  function parseClientMeta(label) {
    var full = safeText(label).trim() || "115 客户端";
    var parts = full.split("_").filter(Boolean);
    if (parts.length >= 2) {
      return {
        family: parts[0],
        platform: parts.slice(1).join(" · "),
        full: full
      };
    }
    return { family: "115", platform: full, full: full };
  }

  function familyTone(family) {
    var value = safeText(family);
    if (value.indexOf("管理") >= 0) return "admin";
    if (value === "115") return "classic";
    return "life";
  }

  function familyChipClass(family) {
    var tone = familyTone(family);
    if (tone === "admin") return "ep115-chip ep115-chip-admin";
    if (tone === "classic") return "ep115-chip ep115-chip-classic";
    return "ep115-chip ep115-chip-life";
  }

  function familyOrder(family) {
    var value = safeText(family);
    if (value.indexOf("生活") >= 0) return 0;
    if (value === "115") return 1;
    if (value.indexOf("管理") >= 0) return 2;
    return 3;
  }

  function closeAllClientPickers(exceptSelect) {
    var nodes = document.querySelectorAll("select[data-ep115-picker='1']");
    Array.prototype.forEach.call(nodes, function (node) {
      if (exceptSelect && node === exceptSelect) return;
      if (node._ep115Picker && typeof node._ep115Picker.close === "function") {
        node._ep115Picker.close();
      }
    });
  }

  function ensureClientPicker(select) {
    if (!select) return null;
    if (select.dataset.ep115Picker === "1") return select._ep115Picker || null;
    var field = select.parentElement;
    if (!field) return null;

    select.classList.add("ep115-hidden");
    select.setAttribute("tabindex", "-1");
    select.setAttribute("aria-hidden", "true");
    select.dataset.ep115Picker = "1";

    var picker = document.createElement("div");
    picker.className = "ep115-client-picker";

    var trigger = document.createElement("button");
    trigger.type = "button";
    trigger.className = "ep115-client-trigger";
    trigger.setAttribute("aria-haspopup", "listbox");
    trigger.setAttribute("aria-expanded", "false");
    if (select.id) trigger.id = select.id + "-trigger";

    var triggerMain = document.createElement("span");
    triggerMain.className = "ep115-client-trigger-main";
    var familyChip = document.createElement("span");
    familyChip.className = "ep115-chip ep115-chip-soft";
    familyChip.textContent = "客户端";
    var triggerCopy = document.createElement("span");
    triggerCopy.className = "ep115-client-trigger-copy";
    var triggerTitle = document.createElement("span");
    triggerTitle.className = "ep115-client-trigger-title";
    triggerTitle.textContent = "选择客户端";
    var triggerSub = document.createElement("span");
    triggerSub.className = "ep115-client-trigger-sub";
    triggerSub.textContent = "按产品线与端类型挑选";
    triggerCopy.appendChild(triggerTitle);
    triggerCopy.appendChild(triggerSub);
    triggerMain.appendChild(familyChip);
    triggerMain.appendChild(triggerCopy);
    var caret = document.createElement("span");
    caret.className = "ep115-client-trigger-caret";
    caret.setAttribute("aria-hidden", "true");
    caret.textContent = "▾";
    trigger.appendChild(triggerMain);
    trigger.appendChild(caret);

    var menu = document.createElement("div");
    menu.className = "ep115-client-menu";
    menu.setAttribute("role", "listbox");
    menu.hidden = true;

    picker.appendChild(trigger);
    // Keep the dropdown card outside overflow-clipped modal surfaces.
    document.body.appendChild(menu);
    field.appendChild(picker);

    var api = {
      select: select,
      picker: picker,
      trigger: trigger,
      menu: menu,
      familyChip: familyChip,
      triggerTitle: triggerTitle,
      triggerSub: triggerSub,
      rows: [],
      open: false,
      modeHint: "扫码",
      repositionBound: null
    };

    function clearReposition() {
      if (!api.repositionBound) return;
      window.removeEventListener("resize", api.repositionBound);
      window.removeEventListener("scroll", api.repositionBound, true);
      api.repositionBound = null;
    }

    function positionMenu() {
      if (!api.open) return;
      var rect = trigger.getBoundingClientRect();
      var viewportWidth = window.innerWidth || document.documentElement.clientWidth || 0;
      var viewportHeight = window.innerHeight || document.documentElement.clientHeight || 0;
      var gutter = 12;
      var width = Math.min(Math.max(rect.width, 280), Math.max(240, viewportWidth - gutter * 2));
      var left = Math.min(
        Math.max(gutter, rect.left),
        Math.max(gutter, viewportWidth - width - gutter)
      );
      menu.style.width = width + "px";
      menu.style.left = left + "px";
      menu.style.right = "auto";
      menu.style.visibility = "hidden";
      menu.style.display = "flex";
      var menuHeight = menu.offsetHeight || 0;
      var spaceBelow = viewportHeight - rect.bottom - gutter;
      var spaceAbove = rect.top - gutter;
      var placeAbove =
        spaceBelow < Math.min(220, menuHeight) && spaceAbove > spaceBelow;
      var top;
      if (placeAbove) {
        top = Math.max(gutter, rect.top - menuHeight - 8);
        menu.style.maxHeight = Math.min(300, Math.max(160, spaceAbove)) + "px";
      } else {
        top = Math.min(viewportHeight - gutter, rect.bottom + 8);
        menu.style.maxHeight = Math.min(300, Math.max(160, spaceBelow)) + "px";
      }
      // Re-measure after max-height changes.
      menuHeight = menu.offsetHeight || menuHeight;
      if (placeAbove) {
        top = Math.max(gutter, rect.top - menuHeight - 8);
      } else if (top + menuHeight > viewportHeight - gutter) {
        top = Math.max(gutter, viewportHeight - menuHeight - gutter);
      }
      menu.style.top = top + "px";
      menu.style.bottom = "auto";
      menu.style.visibility = "";
    }

    function closeMenu() {
      if (!api.open) return;
      api.open = false;
      menu.classList.remove("is-open");
      menu.hidden = true;
      menu.style.display = "none";
      trigger.setAttribute("aria-expanded", "false");
      clearReposition();
    }

    function openMenu() {
      if (api.open || trigger.disabled) return;
      closeAllClientPickers(select);
      api.open = true;
      menu.hidden = false;
      menu.classList.add("is-open");
      trigger.setAttribute("aria-expanded", "true");
      positionMenu();
      api.repositionBound = function () {
        positionMenu();
      };
      window.addEventListener("resize", api.repositionBound);
      window.addEventListener("scroll", api.repositionBound, true);
      var active = menu.querySelector(".ep115-client-option.is-active");
      if (active && typeof active.focus === "function") active.focus();
    }

    api.close = closeMenu;
    api.position = positionMenu;
    api.toggle = function () {
      if (api.open) closeMenu();
      else openMenu();
    };

    trigger.addEventListener("click", function (event) {
      event.preventDefault();
      event.stopPropagation();
      api.toggle();
    });
    trigger.addEventListener("keydown", function (event) {
      if (event.key === "ArrowDown" || event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        openMenu();
      } else if (event.key === "Escape") {
        closeMenu();
      }
    });
    menu.addEventListener("keydown", function (event) {
      var options = Array.prototype.slice.call(
        menu.querySelectorAll(".ep115-client-option")
      );
      if (!options.length) return;
      var currentIndex = options.indexOf(document.activeElement);
      if (event.key === "Escape") {
        event.preventDefault();
        closeMenu();
        trigger.focus();
        return;
      }
      if (event.key === "ArrowDown") {
        event.preventDefault();
        options[(Math.max(currentIndex, 0) + 1) % options.length].focus();
        return;
      }
      if (event.key === "ArrowUp") {
        event.preventDefault();
        options[(currentIndex <= 0 ? options.length : currentIndex) - 1].focus();
      }
    });
    menu.addEventListener("click", function (event) {
      event.stopPropagation();
    });

    if (!window.__ep115ClientPickerDocBound) {
      window.__ep115ClientPickerDocBound = true;
      document.addEventListener("click", function (event) {
        var nodes = document.querySelectorAll("select[data-ep115-picker='1']");
        Array.prototype.forEach.call(nodes, function (node) {
          var current = node._ep115Picker;
          if (!current || !current.open) return;
          if (current.picker.contains(event.target)) return;
          if (current.menu.contains(event.target)) return;
          current.close();
        });
      });
      document.addEventListener("keydown", function (event) {
        if (event.key !== "Escape") return;
        closeAllClientPickers();
      });
    }

    select._ep115Picker = api;
    return api;
  }

  function syncClientPicker(select) {
    var api = ensureClientPicker(select);
    if (!api) return;
    var selected = null;
    var index = 0;
    for (index = 0; index < api.rows.length; index += 1) {
      if (safeText(api.rows[index] && api.rows[index].id) === select.value) {
        selected = api.rows[index];
        break;
      }
    }
    if (!selected && api.rows.length) selected = api.rows[0];
    var meta = parseClientMeta(selected ? selected.label : "暂无可用客户端");
    api.familyChip.className = selected
      ? familyChipClass(meta.family)
      : "ep115-chip ep115-chip-soft";
    api.familyChip.textContent = selected ? meta.family : "客户端";
    api.triggerTitle.textContent = selected ? meta.platform : "暂无可用客户端";
    api.triggerSub.textContent = selected ? meta.full : "当前模式没有可选项";
    api.trigger.disabled = !selected;
    Array.prototype.forEach.call(
      api.menu.querySelectorAll(".ep115-client-option"),
      function (button) {
        var active = !!(selected && button.dataset.id === selected.id);
        button.classList.toggle("is-active", active);
        button.setAttribute("aria-selected", active ? "true" : "false");
      }
    );
  }

  function populateClientPicker(select, items, preferred, modeHint) {
    populateSelect(select, items, preferred);
    if (!select.value && select.options.length) select.selectedIndex = 0;
    var api = ensureClientPicker(select);
    if (!api) return;
    api.rows = Array.isArray(items) ? items.slice() : [];
    api.modeHint = modeHint || "扫码";
    while (api.menu.firstChild) api.menu.removeChild(api.menu.firstChild);
    api.close();

    var menuHead = document.createElement("div");
    menuHead.className = "ep115-client-menu-head";
    var menuTitle = document.createElement("div");
    menuTitle.className = "ep115-client-menu-title";
    menuTitle.textContent = "选择客户端";
    var menuMeta = document.createElement("div");
    menuMeta.className = "ep115-client-menu-meta";
    menuMeta.textContent = api.rows.length ? api.rows.length + " 个可选" : "暂无选项";
    menuHead.appendChild(menuTitle);
    menuHead.appendChild(menuMeta);
    api.menu.appendChild(menuHead);

    var menuBody = document.createElement("div");
    menuBody.className = "ep115-client-menu-body";
    api.menu.appendChild(menuBody);

    if (!api.rows.length) {
      var empty = document.createElement("div");
      empty.className = "ep115-client-empty";
      empty.textContent = "当前没有可用的 115 客户端";
      menuBody.appendChild(empty);
      syncClientPicker(select);
      return;
    }

    var groups = {};
    var familyList = [];
    api.rows.forEach(function (row) {
      var meta = parseClientMeta(row && row.label);
      if (!groups[meta.family]) {
        groups[meta.family] = [];
        familyList.push(meta.family);
      }
      groups[meta.family].push({ row: row, meta: meta });
    });
    familyList.sort(function (a, b) {
      var order = familyOrder(a) - familyOrder(b);
      if (order !== 0) return order;
      return String(a).localeCompare(String(b), "zh-CN");
    });

    familyList.forEach(function (family) {
      var entries = groups[family] || [];
      var group = document.createElement("section");
      group.className = "ep115-client-group";

      var head = document.createElement("div");
      head.className = "ep115-client-group-head";
      var title = document.createElement("div");
      title.className = "ep115-client-group-title";
      title.textContent = family;
      var count = document.createElement("div");
      count.className = "ep115-client-group-count";
      count.textContent = entries.length + " 个端";
      head.appendChild(title);
      head.appendChild(count);

      var options = document.createElement("div");
      options.className = "ep115-client-options";
      entries.forEach(function (entry) {
        var row = entry.row;
        var meta = entry.meta;
        var button = document.createElement("button");
        button.type = "button";
        button.className = "ep115-client-option";
        button.dataset.id = safeText(row && row.id);
        button.setAttribute("role", "option");
        button.setAttribute("aria-label", meta.full);

        var main = document.createElement("span");
        main.className = "ep115-client-option-main";
        var platform = document.createElement("span");
        platform.className = "ep115-client-option-platform";
        platform.textContent = meta.platform;
        var familyChip = document.createElement("span");
        familyChip.className = familyChipClass(meta.family);
        familyChip.textContent = meta.family;
        main.appendChild(platform);

        var metaRow = document.createElement("span");
        metaRow.className = "ep115-client-option-meta";
        var soft = document.createElement("span");
        soft.className = "ep115-chip ep115-chip-soft";
        soft.textContent = api.modeHint;
        var check = document.createElement("span");
        check.className = "ep115-client-option-check";
        check.setAttribute("aria-hidden", "true");
        check.textContent = "✓";
        metaRow.appendChild(familyChip);
        metaRow.appendChild(soft);
        metaRow.appendChild(check);

        button.appendChild(main);
        button.appendChild(metaRow);

        button.addEventListener("click", function () {
          var nextValue = safeText(row && row.id);
          if (select.value !== nextValue) {
            select.value = nextValue;
            if (typeof select.dispatchEvent === "function") {
              select.dispatchEvent(new Event("change", { bubbles: true }));
            }
          }
          syncClientPicker(select);
          api.close();
          api.trigger.focus();
        });
        options.appendChild(button);
      });

      group.appendChild(head);
      group.appendChild(options);
      menuBody.appendChild(group);
    });

    syncClientPicker(select);
  }

  function populateClients(state, payload) {
    var defaults = (payload && payload.defaults) || {};
    populateClientPicker(
      state.controls.qrClient,
      payload && payload.qr,
      safeText(defaults.qr),
      "扫码"
    );
    populateClientPicker(
      state.controls.cookieClient,
      payload && payload.cookie,
      safeText(defaults.cookie),
      "Cookie"
    );
  }

  async function loadClients(state) {
    setStatus(state, "正在加载客户端…");
    var payload = await requestJson(state.prefix + "/clients", { method: "GET" });
    populateClients(state, payload);
    setStatus(state, "");
  }

  async function abandonQr(state) {
    stopPoll(state);
    if (!state || !state.token) return true;
    var token = state.token;
    try {
      await postJson(state.prefix + "/qr/abandon", { token: token });
      state.token = null;
      clearQr(state);
      return true;
    } catch (error) {
      // The backend may already have expired and discarded the session. Treat
      // that terminal response as released so a fresh QR session can be made.
      if (error && Number(error.status) === 410) {
        state.token = null;
        clearQr(state);
        return true;
      }
      setStatus(state, error.message);
      return false;
    }
  }

  async function cancelBinding(state, quiet, options) {
    var opts = options || {};
    // A user-initiated cancel/mode switch must also stop a pending automatic
    // refresh. The refresh worker opts out while it replaces a QR.
    if (!opts.keepAutoRefresh) cancelQrAutoRefresh(state);
    stopPoll(state);
    if (!state || !state.token) {
      clearSensitive(state);
      if (!opts.preserveQr) clearQr(state);
      if (!quiet) setStatus(state, "");
      return true;
    }
    var token = state.token;
    try {
      await postJson(state.prefix + "/cancel", { token: token });
      state.token = null;
      clearSensitive(state);
      if (!opts.preserveQr) clearQr(state);
      if (!quiet) setStatus(state, "");
      return true;
    } catch (error) {
      // A timed-out session is already cancelled server-side. Do not block
      // the next QR generation on a second cancel request.
      if (error && Number(error.status) === 410) {
        state.token = null;
        clearSensitive(state);
        if (!opts.preserveQr) clearQr(state);
        if (!quiet) setStatus(state, "");
        return true;
      }
      if (!quiet) setStatus(state, error.message);
      return false;
    }
  }

  async function switchMode(state, mode) {
    if (!state || state.mode === mode || state.busy || state.closing) return;
    closeAllClientPickers();
    cancelQrAutoRefresh(state);
    state.bindingOperationId = (state.bindingOperationId || 0) + 1;
    setBusy(state, true);
    var released = await abandonQr(state);
    if (released) {
      state.mode = mode;
      clearSensitive(state);
      clearQr(state);
      state.controls.qrPanel.classList.toggle("ep115-hidden", mode !== "qr");
      state.controls.cookiePanel.classList.toggle(
        "ep115-hidden",
        mode !== "cookie"
      );
      state.controls.qrButton.classList.toggle("is-active", mode === "qr");
      state.controls.cookieButton.classList.toggle(
        "is-active",
        mode === "cookie"
      );
      state.controls.qrButton.setAttribute(
        "aria-pressed",
        mode === "qr" ? "true" : "false"
      );
      state.controls.cookieButton.setAttribute(
        "aria-pressed",
        mode === "cookie" ? "true" : "false"
      );
      syncBindingActionLabel(state);
      setStatus(state, "");
    }
    setBusy(state, false);
  }

  async function createSession(state) {
    var payload = await postJson(state.prefix + "/session", state.sessionBody());
    var token = safeText(payload && payload.token);
    if (!token) throw new Error("绑定服务未创建有效会话，请稍后重试。");
    state.token = token;
    var expiresIn = finiteSeconds(payload && payload.expires_in);
    state.sessionExpiresAt =
      Date.now() +
      (expiresIn === null ? DEFAULT_QR_TTL_SECONDS : expiresIn) * 1000;
    return payload;
  }

  function profileDialogUnavailable(state) {
    return !!(
      state &&
      state.controls &&
      state.controls.dialog &&
      (!state.isOpen || state.closing)
    );
  }

  function requestQrRefresh(state, token, cycle, reason) {
    if (
      !state ||
      !qrCycleIsCurrent(state, token, cycle) ||
      state.qrRefreshRequested ||
      state.qrRefreshInFlight
    ) {
      return;
    }
    state.qrRefreshRequested = true;
    state.qrRefreshRetryCount = 0;
    stopPoll(state);
    // Keep the previous image mounted while a replacement request is in
    // flight. This avoids a blank panel during a short CMS/network outage.
    clearQr(state, { keepImage: true });
    renderQrCountdown(state, 0, true);
    setStatus(
      state,
      reason === "expired"
        ? "二维码已失效，正在自动刷新…"
        : "正在自动刷新二维码…",
      { force: true }
    );
    runQrRefresh(state);
  }

  async function runQrRefresh(state) {
    if (
      !state ||
      !state.qrRefreshRequested ||
      state.qrRefreshInFlight ||
      profileDialogUnavailable(state)
    ) {
      return;
    }
    state.qrRefreshInFlight = true;
    try {
      var success = await startBinding(state, { autoRefresh: true });
      if (success) {
        state.qrRefreshRequested = false;
        clearQrRefreshRetry(state, true);
        return;
      }
    } catch (_) {
      // startBinding normally converts failures to a false result. Keep this
      // guard so an unexpected client-side exception still gets retried.
    } finally {
      state.qrRefreshInFlight = false;
    }
    if (state.qrRefreshRequested && !profileDialogUnavailable(state)) {
      scheduleQrRefreshRetry(state);
    }
  }

  async function pollQr(state) {
    if (
      !state ||
      state.polling ||
      !state.token ||
      state.mode !== "qr" ||
      profileDialogUnavailable(state)
    ) {
      return;
    }
    var token = state.token;
    var cycle = state.qrCycleId;
    var requestId = (state.qrPollRequestId || 0) + 1;
    state.qrPollRequestId = requestId;
    state.polling = true;
    try {
      var payload = await postJson(state.prefix + "/qr/status", {
        token: token,
        cid: currentSid(state) || null, sid: currentSid(state) || null
      });
      if (
        state.qrPollRequestId !== requestId ||
        !qrCycleIsCurrent(state, token, cycle)
      ) {
        return;
      }
      state.qrPollFailureCount = 0;
      if (payload && (payload.status === "bound" || payload.status === "activated")) {
        state.token = null;
        clearQr(state);
        setStatus(
          state,
          payload.status === "activated" ? "绑定成功，账号已激活。" : "绑定成功。"
        );
        refreshBindingStatus(state);
        refreshUsersBindingOverviewAfterWrite();
        return;
      }
      if (payload && payload.status === "expired") {
        requestQrRefresh(state, token, cycle, "expired");
        return;
      }
      setStatus(
        state,
        payload && payload.scanned
          ? "已扫码，请在 115 中确认…"
          : "等待扫码…"
      );
      scheduleQrPoll(state, QR_POLL_INTERVAL_MS, token, cycle);
    } catch (error) {
      if (
        state.qrPollRequestId === requestId &&
        error &&
        error.retryable &&
        qrCycleIsCurrent(state, token, cycle)
      ) {
        var failures = (state.qrPollFailureCount || 0) + 1;
        state.qrPollFailureCount = failures;
        var delay = retryDelay(QR_POLL_RETRY_DELAYS, failures);
        setStatus(
          state,
          "扫码状态查询短暂失败，" +
            Math.ceil(delay / 1000) +
            " 秒后自动重试；当前二维码仍然有效。"
        );
        scheduleQrPoll(state, delay, token, cycle);
        return;
      }
      if (
        state.qrPollRequestId !== requestId ||
        !qrCycleIsCurrent(state, token, cycle)
      ) {
        return;
      }
      if (error && Number(error.status) === 410) {
        requestQrRefresh(state, token, cycle, "expired");
        return;
      }
      setStatus(state, error && error.message ? error.message : "扫码状态查询失败");
      // Keep the QR visible for non-terminal status failures as well. A
      // manually initiated cancel/mode switch is the only path that abandons
      // the session; transient CMS failures must never strand a scannable QR.
      if (error && error.retryable) {
        state.qrPollFailureCount = (state.qrPollFailureCount || 0) + 1;
        scheduleQrPoll(
          state,
          retryDelay(QR_POLL_RETRY_DELAYS, state.qrPollFailureCount),
          token,
          cycle
        );
      }
    } finally {
      if (state.qrPollRequestId === requestId) state.polling = false;
    }
  }


  function bindingActionLabel(state) {
    if (!state) return "生成二维码";
    if (state.mode === "cookie") {
      return state.bound || state.accountAnomaly ? "重新验证 Cookie" : "验证并绑定";
    }
    return state.bound || state.accountAnomaly ? "重新登录" : "生成二维码";
  }

  function syncBindingActionLabel(state) {
    if (!state || !state.controls || !state.controls.action) return;
    state.controls.action.textContent = bindingActionLabel(state);
  }

  async function startBinding(state, options) {
    var opts = options || {};
    if (!state || state.busy || state.closing) return false;
    if (!opts.autoRefresh) cancelQrAutoRefresh(state);
    var operationId = (state.bindingOperationId || 0) + 1;
    state.bindingOperationId = operationId;
    var clientId =
      state.mode === "qr"
        ? state.controls.qrClient.value
        : state.controls.cookieClient.value;
    if (!clientId) {
      setStatus(state, "当前没有可用的 115 客户端。");
      return false;
    }

    var cookie = "";
    if (state.mode === "cookie") {
      cookie = state.controls.cookieInput.value;
      if (!cookie.trim()) {
        setStatus(state, "请填写 Cookie。");
        return false;
      }
    }
    var sid = currentSid(state);

    setBusy(state, true);
    var relogin = !!(state.bound || state.accountAnomaly);
    setStatus(
      state,
      state.mode === "qr"
        ? (opts.autoRefresh
            ? "正在刷新二维码…"
            : (relogin ? "正在生成重新登录二维码…" : "正在生成二维码…"))
        : (relogin ? "正在重新验证 Cookie…" : "正在验证并绑定…"),
      { force: true }
    );
    var previousCancellationFailed = false;
    var succeeded = false;
    var operationToken = null;
    try {
      var cancelled = await cancelBinding(state, true, {
        preserveQr: !!opts.autoRefresh,
        keepAutoRefresh: !!opts.autoRefresh,
      });
      if (!cancelled) {
        previousCancellationFailed = true;
        throw new Error("无法结束绑定会话，请稍后重试。");
      }
      if (!bindingOperationIsCurrent(state, operationId)) return false;
      await createSession(state);
      operationToken = state.token;
      if (!bindingOperationIsCurrent(state, operationId)) {
        if (state.token) {
          await cancelBinding(state, true, {
            preserveQr: !!opts.autoRefresh,
            keepAutoRefresh: !!opts.autoRefresh,
          });
        }
        return false;
      }
      if (state.mode === "qr") {
        state.qrPollFailureCount = 0;
        var qr = await postJson(state.prefix + "/qr/start", {
          token: state.token,
          client_id: clientId,
          cid: sid || null,
          sid: sid || null
        });
        if (!qr || !safeText(qr.qr_image)) {
          throw new Error("CMS 未返回可显示的二维码。");
        }
        if (!bindingOperationIsCurrent(state, operationId)) {
          if (state.token) {
            await cancelBinding(state, true, {
              preserveQr: !!opts.autoRefresh,
              keepAutoRefresh: !!opts.autoRefresh,
            });
          }
          return false;
        }
        state.qrCycleId = (state.qrCycleId || 0) + 1;
        var cycle = state.qrCycleId;
        state.controls.qrImage.src = qr.qr_image;
        state.controls.qrImage.classList.remove("ep115-hidden");
        armQrCountdown(state, qr, state.token, cycle);
        setStatus(
          state,
          relogin
            ? (sid
                ? "请用所选客户端扫码重新登录（将更新当前 115 账号并提交 CID）。"
                : "请用所选客户端扫码重新登录；建议填写 CID，否则无法转存播放。")
            : (sid
                ? "请使用所选 115 客户端扫码（将提交 CID）。"
                : "请先扫码；必须填写 CID，否则无法转存播放。")
        );
        pollQr(state);
        succeeded = true;
      } else {
        clearSensitive(state);
        await postJson(state.prefix + "/cookie", {
          token: state.token,
          client_id: clientId,
          cookie: cookie,
          cid: sid || null,
          sid: sid || null
        });
        if (!bindingOperationIsCurrent(state, operationId)) {
          state.token = null;
          clearQr(state);
          return false;
        }
        cookie = "";
        state.token = null;
        setStatus(state, relogin ? "重新登录成功。" : "绑定成功。");
        refreshBindingStatus(state);
        refreshUsersBindingOverviewAfterWrite();
        succeeded = true;
      }
    } catch (error) {
      cookie = "";
      clearSensitive(state);
      if (bindingOperationIsCurrent(state, operationId)) {
        setStatus(
          state,
          error && error.message ? error.message : "绑定操作失败，请稍后重试。",
          { force: true }
        );
      }
      if (
        !previousCancellationFailed &&
        (bindingOperationIsCurrent(state, operationId) ||
          (!state.closing && (!operationToken || state.token === operationToken)))
      ) {
        await cancelBinding(state, true, {
          preserveQr: !!opts.autoRefresh,
          keepAutoRefresh: !!opts.autoRefresh,
        });
      }
    } finally {
      setBusy(state, false);
    }
    return succeeded;
  }

  function wireControls(state, options) {
    var cancelHandler = options && options.cancelHandler;
    if (typeof cancelHandler !== "function") {
      cancelHandler = function () {
        return cancelBinding(state, false);
      };
    }
    state.controls.qrButton.addEventListener("click", function () {
      switchMode(state, "qr");
    });
    state.controls.cookieButton.addEventListener("click", function () {
      switchMode(state, "cookie");
    });
    state.controls.action.addEventListener("click", function () {
      startBinding(state);
    });
    state.controls.cancel.addEventListener("click", function () {
      cancelHandler();
    });
    if (state.controls.sidInput && !state.controls.sidInput.__ep115CidBound) {
      state.controls.sidInput.__ep115CidBound = true;
      var saveTimer = null;
      var queueSave = function (preferRemote) {
        if (saveTimer) window.clearTimeout(saveTimer);
        saveTimer = window.setTimeout(function () {
          // Only hit CMS when currently bound; otherwise local draft only.
          persistCidNow(state, {
            quiet: true,
            forceRemote: !!(preferRemote && state.bound)
          });
        }, preferRemote ? 120 : 280);
      };
      state.controls.sidInput.addEventListener("input", function () {
        writeCidDraft(state, state.controls.sidInput.value);
        queueSave(false);
      });
      state.controls.sidInput.addEventListener("change", function () {
        queueSave(true);
      });
      state.controls.sidInput.addEventListener("blur", function () {
        queueSave(true);
      });
    }
  }

  function normalizedText(node) {
    return safeText(node && node.textContent).replace(/\s+/g, "").trim();
  }

  function profileButtonLabels(node) {
    return Array.prototype.slice
      .call((node && node.children) || [])
      .filter(function (child) {
        return child && child.tagName === "BUTTON";
      })
      .map(function (button) {
        return normalizedText(button);
      });
  }

  function profileGridHasActions(node, labels) {
    if (!node || !node.classList || !node.classList.contains("grid")) return false;
    var present = profileButtonLabels(node);
    return labels.every(function (label) {
      return present.indexOf(label) >= 0;
    });
  }

  function profileFindGridByLabels(labels, root) {
    var scope = root || document;
    var groups = Array.prototype.slice.call(scope.querySelectorAll(".grid"));
    for (var index = 0; index < groups.length; index += 1) {
      if (profileGridHasActions(groups[index], labels)) return groups[index];
    }
    // Fallback: climb from a labeled button when class markers differ.
    var buttons = Array.prototype.slice.call(scope.querySelectorAll("button"));
    for (var buttonIndex = 0; buttonIndex < buttons.length; buttonIndex += 1) {
      var button = buttons[buttonIndex];
      if (normalizedText(button) !== labels[0]) continue;
      var parent = button.parentElement;
      while (parent && parent !== scope && parent !== document.body) {
        if (profileGridHasActions(parent, labels)) return parent;
        var buttonChildren = Array.prototype.slice
          .call(parent.children || [])
          .filter(function (child) {
            return child.tagName === "BUTTON";
          });
        if (
          buttonChildren.length >= labels.length &&
          labels.every(function (label) {
            return buttonChildren.some(function (child) {
              return normalizedText(child) === label;
            });
          })
        ) {
          return parent;
        }
        parent = parent.parentElement;
      }
    }
    return null;
  }

  function profileQuickActionGroup() {
    // Prefer the current .profile-action-grid container first.
    var actionGrid = document.querySelector(".profile-action-grid");
    if (actionGrid) return actionGrid;
    var direct = profileFindGridByLabels(["媒体库设置", "续费账号"]) || profileFindGridByLabels(["媒体库设置", "娱乐功能"]);
    if (direct) return direct;

    var candidates = Array.prototype.slice.call(
      document.querySelectorAll("[x-show], [x-if]")
    );
    for (var index = 0; index < candidates.length; index += 1) {
      var panel = candidates[index];
      var value =
        panel.getAttribute("x-show") ||
        panel.getAttribute("x-if") ||
        "";
      if (value.indexOf("profile") < 0 && value.indexOf("currentTab") < 0) {
        continue;
      }
      var nested = profileFindGridByLabels(["媒体库设置", "娱乐功能"], panel);
      if (nested) return nested;
      nested = profileFindGridByLabels(["我的心愿", "娱乐功能"], panel);
      if (nested) return nested;
    }

    // Last resort: any profile-looking action cluster.
    return (
      profileFindGridByLabels(["我的心愿", "媒体库设置"]) ||
      profileFindGridByLabels(["我的心愿", "娱乐功能"]) ||
      profileFindGridByLabels(["我的心愿", "我的报错", "追剧更新"])
    );
  }

  function profileActionButton(group, label) {
    if (!group) return null;
    return Array.prototype.slice.call(group.children).filter(function (child) {
      return child.tagName === "BUTTON";
    }).find(
      function (button) {
        return normalizedText(button) === label;
      }
    ) || null;
  }

  function profileFocusableElements(state) {
    return Array.prototype.slice.call(
      state.controls.root.querySelectorAll(
        "button:not([disabled]),textarea:not([disabled]),[href],[tabindex]:not([tabindex='-1'])"
      )
    ).filter(function (element) {
      var current = element;
      while (current && current !== state.controls.root) {
        if (current.classList.contains("ep115-hidden")) return false;
        current = current.parentElement;
      }
      return true;
    });
  }

  function handleProfileDialogKeydown(state, event) {
    if (!state || state.controls.dialog.classList.contains("ep115-hidden")) return;
    if (event.key === "Escape") {
      event.preventDefault();
      closeProfileBinding(state);
      return;
    }
    if (event.key !== "Tab") return;
    var focusable = profileFocusableElements(state);
    if (!focusable.length) {
      event.preventDefault();
      state.controls.root.focus();
      return;
    }
    var first = focusable[0];
    var last = focusable[focusable.length - 1];
    if (event.shiftKey && document.activeElement === first) {
      event.preventDefault();
      last.focus();
    } else if (!event.shiftKey && document.activeElement === last) {
      event.preventDefault();
      first.focus();
    }
  }

  function profileDialogIsVisible(state) {
    return !!(
      state &&
      state.controls &&
      state.controls.dialog &&
      !state.controls.dialog.classList.contains("ep115-hidden")
    );
  }

  function openProfileBinding(state) {
    if (!state || !state.controls || !state.controls.dialog) return;
    // Recover from a stuck close: dialog already hidden but isOpen left true.
    if (state.closing) {
      state.closing = false;
      state.closePromise = null;
      setProfileClosingControls(state, false);
    }
    if (state.isOpen && profileDialogIsVisible(state)) return;
    state.previousFocus = document.activeElement;
    state.previousBodyOverflow = document.body.style.overflow;
    state.previousDocumentOverflow = document.documentElement.style.overflow;
    state.isOpen = true;
    state.busy = false;
    state.controls.dialog.classList.remove("ep115-hidden");
    state.controls.dialog.setAttribute("aria-hidden", "false");
    if (state.controls.toggle) {
      state.controls.toggle.disabled = false;
      state.controls.toggle.removeAttribute("disabled");
      state.controls.toggle.setAttribute("aria-expanded", "true");
    }
    if (state.controls.action) state.controls.action.disabled = false;
    if (state.controls.cancel) state.controls.cancel.disabled = false;
    if (state.controls.close) state.controls.close.disabled = false;
    document.body.style.overflow = "hidden";
    document.documentElement.style.overflow = "hidden";
    try {
      if (state.controls.close && state.controls.close.focus) state.controls.close.focus();
    } catch (_) {}
    if (state.controls.sidInput && !state.controls.sidInput.value) {
      var draft = readCidDraft(state);
      if (draft) setCidInputValue(state, draft, { persist: false });
    }
    syncBindingActionLabel(state);
    refreshBindingStatus(state);
    if (state.clientsLoaded || state.clientsLoading) return;
    state.clientsLoading = true;
    loadClients(state).then(function () {
      state.clientsLoaded = true;
      if (!state.busy && !state.closing && state.controls.action) {
        state.controls.action.disabled = false;
      }
    }).catch(function (error) {
      setStatus(state, error.message);
      if (state.controls.action) state.controls.action.disabled = true;
    }).then(function () {
      state.clientsLoading = false;
    });
  }

  function setProfileClosingControls(state, disabled) {
    if (!state || !state.controls) return;
    var controls = [
      state.controls.close,
      state.controls.cancel,
      state.controls.action,
      state.controls.qrButton,
      state.controls.cookieButton,
      state.controls.toggle
    ].filter(Boolean);
    if (disabled) {
      state.profileDisabledControls = controls.map(function (control) {
        return { control: control, disabled: control.disabled };
      });
      controls.forEach(function (control) {
        control.disabled = true;
      });
      return;
    }
    (state.profileDisabledControls || []).forEach(function (entry) {
      entry.control.disabled = entry.disabled;
    });
    state.profileDisabledControls = null;
  }

  async function closeProfileBinding(state) {
    if (!state) return true;
    // If UI already closed, force-reset flags so the next open works.
    if (!state.isOpen && !profileDialogIsVisible(state)) {
      state.closing = false;
      state.closePromise = null;
      state.busy = false;
      return true;
    }
    if (state.closePromise) return state.closePromise;
    // Never hard-block close forever because busy stuck true.
    if (state.busy) {
      state.busy = false;
      setBusy(state, false);
    }
    closeAllClientPickers();
    cancelQrAutoRefresh(state);
    state.bindingOperationId = (state.bindingOperationId || 0) + 1;
    invalidateBindingStatus(state);
    state.closePromise = (async function () {
      state.closing = true;
      setProfileClosingControls(state, true);
      var closed = false;
      try {
        stopPoll(state);
        // Best-effort cancel; never leave the dialog stuck closed+isOpen.
        var cancelled = true;
        try {
          cancelled = await cancelBinding(state, true);
        } catch (_) {
          cancelled = false;
        }
        if (!cancelled) {
          clearSensitive(state);
          clearQr(state);
          state.token = null;
        }
        clearSensitive(state);
        // CID is draft-persisted; keep it when closing the card.
        clearQr(state);
        state.token = null;
        setStatus(state, "");
        if (state.controls && state.controls.dialog) {
          state.controls.dialog.classList.add("ep115-hidden");
          state.controls.dialog.setAttribute("aria-hidden", "true");
        }
        if (state.controls && state.controls.toggle) {
          state.controls.toggle.setAttribute("aria-expanded", "false");
          state.controls.toggle.disabled = false;
          state.controls.toggle.removeAttribute("disabled");
        }
        document.body.style.overflow = state.previousBodyOverflow || "";
        document.documentElement.style.overflow = state.previousDocumentOverflow || "";
        state.isOpen = false;
        closed = true;
        var previousFocus = state.previousFocus;
        state.previousFocus = null;
        try {
          if (previousFocus && document.contains(previousFocus)) {
            previousFocus.focus();
          } else if (
            state.controls &&
            state.controls.toggle &&
            document.contains(state.controls.toggle)
          ) {
            state.controls.toggle.focus();
          }
        } catch (_) {}
        return true;
      } finally {
        // Always clear transient flags even if DOM ops throw.
        state.closing = false;
        state.closePromise = null;
        state.busy = false;
        if (!closed) {
          // If we failed mid-close after hiding, still allow reopen.
          if (state.controls && state.controls.dialog) {
            var hidden = state.controls.dialog.classList.contains("ep115-hidden");
            if (hidden) state.isOpen = false;
          }
        }
        setProfileClosingControls(state, false);
        if (state.controls && state.controls.toggle) {
          state.controls.toggle.disabled = false;
          state.controls.toggle.removeAttribute("disabled");
        }
      }
    }());
    return state.closePromise;
  }

  function prepareProfileToggleButton(button, sourceButton) {
    if (!button) {
      // Prefer a fresh node; do not clone neighbors or we inherit their @click.
      button = document.createElement("button");
      if (sourceButton && sourceButton.className) {
        button.className = sourceButton.className;
      }
    }
    button.type = "button";
    button.id = "ep115-profile-toggle";
    button.removeAttribute("disabled");
    button.disabled = false;
    button.hidden = false;
    button.style.display = "";
    button.style.pointerEvents = "auto";
    button.style.cursor = "pointer";
    button.setAttribute("aria-controls", PROFILE_ROOT_ID);
    button.setAttribute("aria-haspopup", "dialog");
    button.setAttribute("aria-label", "绑定115");
    button.setAttribute("data-ep115-open", "1");
    // Same event model as 媒体库设置 / 娱乐功能: Alpine @click.
    button.setAttribute(
      "@click",
      "window.__ep115Open115Binding && window.__ep115Open115Binding($event)"
    );
    button.setAttribute(
      "onclick",
      "window.__ep115Open115Binding && window.__ep115Open115Binding(event); return false;"
    );
    // Native property fallback if Alpine has not hydrated yet.
    button.onclick = function (event) {
      return ep115Open115Binding(event || window.event);
    };
    if (!button.className || button.className.indexOf("rounded-xl") < 0) {
      button.className =
        "py-2.5 rounded-xl bg-purple-50 text-purple-600 hover:bg-purple-100 dark:bg-purple-500/10 dark:text-purple-400 dark:hover:bg-purple-500/20 text-xs font-bold transition flex flex-col items-center justify-center border border-purple-200 dark:border-purple-500/20 relative z-20";
    } else if ((" " + button.className + " ").indexOf(" relative ") < 0) {
      button.className = (button.className + " relative z-20").replace(/\s+/g, " ").trim();
    }
    if (normalizedText(button) !== "绑定115") {
      while (button.firstChild) button.removeChild(button.firstChild);
      var icon = document.createElement("i");
      icon.className = "fa-solid fa-link text-lg mb-1";
      icon.setAttribute("aria-hidden", "true");
      button.appendChild(icon);
      button.appendChild(document.createTextNode("绑定115"));
    }
    if (!button.getAttribute("aria-expanded")) {
      button.setAttribute("aria-expanded", "false");
    }
    return button;
  }

  function makeProfileBindingButton(sourceButton) {
    return prepareProfileToggleButton(null, sourceButton);
  }

  function ensureProfileBindingState() {
    if (profileState && profileState.controls && profileState.controls.dialog) {
      if (profileState.controls.dialog.parentNode !== document.body) {
        document.body.appendChild(profileState.controls.dialog);
      }
      return profileState;
    }
    ensureStyles();
    var controls = makeBindingControls("ep115-profile", "当前用户");
    decorateProfileControls(controls);
    controls.root.id = PROFILE_ROOT_ID;
    controls.root.setAttribute("role", "dialog");
    controls.root.setAttribute("aria-modal", "true");
    controls.root.setAttribute("tabindex", "-1");
    var title = controls.root.querySelector(".ep115-title");
    if (title) {
      title.id = PROFILE_ROOT_ID + "-title";
      controls.root.setAttribute("aria-labelledby", title.id);
    }
    var close = document.createElement("button");
    close.type = "button";
    close.className = "ep115-close";
    close.setAttribute("aria-label", "关闭 115 账号绑定");
    close.textContent = "×";
    var head = controls.root.querySelector(".ep115-head");
    if (head) head.appendChild(close);
    var dialog = document.createElement("div");
    dialog.id = PROFILE_DIALOG_ID;
    dialog.className = "ep115-profile-modal ep115-hidden";
    dialog.setAttribute("aria-hidden", "true");
    dialog.appendChild(controls.root);
    controls.close = close;
    controls.dialog = dialog;
    document.body.appendChild(dialog);

    var state = (profileState = {
      prefix: "/api/user/115-binding",
      statusUrl: "/api/user/115-binding/status",
      controls: controls,
      mode: "qr",
      busy: false,
      token: null,
      pollTimer: null,
      polling: false,
      clientsLoaded: false,
      clientsLoading: false,
      isOpen: false,
      closing: false,
      closePromise: null,
      previousFocus: null,
      previousBodyOverflow: "",
      previousDocumentOverflow: "",
      bindingStatusRequest: 0,
      bindingStatusRetryTimer: null,
      bindingStatusRetryCount: 0,
      qrPollFailureCount: 0,
      qrCycleId: 0,
      qrPollRequestId: 0,
      qrExpiresAt: 0,
      qrExpiresIn: 0,
      qrCountdownToken: null,
      qrCountdownCycle: 0,
      qrCountdownTimer: null,
      qrRefreshRequested: false,
      qrRefreshInFlight: false,
      qrRefreshTimer: null,
      qrRefreshRetryCount: 0,
      sessionExpiresAt: 0,
      bindingOperationId: 0,
      sessionBody: function () {
        return {};
      }
    });

    close.addEventListener("click", function () {
      closeProfileBinding(state);
    });
    dialog.addEventListener("click", function (event) {
      if (event.target === dialog) closeProfileBinding(state);
    });
    dialog.addEventListener("keydown", function (event) {
      handleProfileDialogKeydown(state, event);
    });
    wireControls(state, {
      cancelHandler: function () {
        return closeProfileBinding(state);
      }
    });
    return state;
  }

  function toggleProfileBinding(event) {
    if (event) {
      try {
        event.preventDefault();
        event.stopPropagation();
        if (event.stopImmediatePropagation) event.stopImmediatePropagation();
      } catch (_) {}
    }
    try {
      // Create modal/state even if the action grid is not found yet.
      var state = ensureProfileBindingState();
      // Best-effort mount the visible entry into the profile grid.
      try { installProfile(); } catch (__installErr) {}
      state = profileState || state;
      if (!state) return false;
      // Unstick transient flags left by a failed previous close/open.
      if (state.closing && !state.closePromise) state.closing = false;
      if (state.busy && !profileDialogIsVisible(state)) {
        state.busy = false;
        setBusy(state, false);
      }
      var visible = profileDialogIsVisible(state);
      if (visible || (state.isOpen && visible)) {
        closeProfileBinding(state);
      } else {
        // Hidden dialog must always be openable, even if isOpen was stuck true.
        state.isOpen = false;
        openProfileBinding(state);
      }
    } catch (err) {
      try {
        window.alert("打开 115 绑定失败，请刷新后重试");
      } catch (_) {}
    }
    return false;
  }

  // Real implementation used by the early global aliases.
  window.__ep115ToggleProfileBindingImpl = toggleProfileBinding;
  window.__ep115Open115Binding = function (event) {
    return toggleProfileBinding(event);
  };
  window.__ep115ToggleProfileBinding = window.__ep115Open115Binding;

  function ensureProfileGridColumns(group) {
    if (!group || !group.classList) return;
    var className = group.className || "";
    if (/(^|\s)grid-cols-\d+(\s|$)/.test(className)) {
      group.className = className.replace(
        /(^|\s)grid-cols-\d+(?=\s|$)/g,
        " grid-cols-3"
      ).replace(/\s+/g, " ").trim();
    } else {
      group.classList.add("grid-cols-3");
    }
    // Keep spacing consistent with neighboring action rows.
    if (!/(^|\s)gap-2(\s|$)/.test(group.className || "")) {
      group.classList.add("gap-2");
    }
  }

  function profileFallbackMountParent() {
    // Prefer the profile card that already hosts the always-on action grids.
    var library = null;
    var buttons = Array.prototype.slice.call(document.querySelectorAll("button"));
    for (var i = 0; i < buttons.length; i += 1) {
      var label = normalizedText(buttons[i]);
      if (label === "媒体库设置" || label === "娱乐功能" || label === "我的心愿") {
        library = buttons[i];
        break;
      }
    }
    if (library && library.parentElement && library.parentElement.parentElement) {
      return library.parentElement.parentElement;
    }
    var panels = Array.prototype.slice.call(
      document.querySelectorAll("[x-show], [x-if]")
    );
    for (var p = 0; p < panels.length; p += 1) {
      var value =
        panels[p].getAttribute("x-show") || panels[p].getAttribute("x-if") || "";
      if (value.indexOf("currentTab") >= 0 && value.indexOf("profile") >= 0) {
        return panels[p];
      }
    }
    return null;
  }

  function ensureProfileActionGroup() {
    var group = profileQuickActionGroup();
    if (group) return group;
    var parent = profileFallbackMountParent();
    if (!parent) return null;
    var existing = document.getElementById("ep115-profile-actions");
    if (existing && parent.contains(existing)) return existing;
    group = document.createElement("div");
    group.id = "ep115-profile-actions";
    group.className = "w-full mt-2 grid grid-cols-3 gap-2 z-10";
    parent.appendChild(group);
    return group;
  }

  function installProfile() {
    if (!isProfilePage()) return;
    var state = ensureProfileBindingState();
    var group = ensureProfileActionGroup();
    var libraryButton = group ? profileActionButton(group, "媒体库设置") : null;
    var entertainmentButton = group ? profileActionButton(group, "娱乐功能") : null;
    var wishButton = group ? profileActionButton(group, "我的心愿") : null;
    var styleSource = libraryButton || entertainmentButton || wishButton || null;
    if (group) ensureProfileGridColumns(group);

    var toggle =
      document.getElementById("ep115-profile-toggle") ||
      (state.controls && state.controls.toggle) ||
      null;
    if (!toggle || !document.body.contains(toggle)) {
      toggle = makeProfileBindingButton(styleSource);
    } else {
      // Only repair attributes/handlers; avoid destroying a working node.
      toggle = prepareProfileToggleButton(toggle, styleSource);
    }
    state.controls.toggle = toggle;

    if (!group) return;

    // Keep order: 媒体库设置 -> 绑定115 -> 娱乐功能
    var desiredNext = entertainmentButton || null;
    var desiredParent = group;
    if (
      toggle.parentNode !== desiredParent ||
      (desiredNext && toggle.nextElementSibling !== desiredNext) ||
      (!desiredNext &&
        toggle.parentNode === desiredParent &&
        toggle !== desiredParent.lastElementChild &&
        !libraryButton)
    ) {
      if (desiredNext && desiredNext.parentNode === desiredParent) {
        desiredParent.insertBefore(toggle, desiredNext);
      } else if (libraryButton && libraryButton.parentNode === desiredParent) {
        if (libraryButton.nextSibling) {
          desiredParent.insertBefore(toggle, libraryButton.nextSibling);
        } else {
          desiredParent.appendChild(toggle);
        }
      } else {
        desiredParent.appendChild(toggle);
      }
    }
  }

  function tabButtons() {
    return Array.prototype.slice.call(
      document.querySelectorAll("#edit-user-modal [id^='tab-btn-']")
    );
  }

  function tabPanels() {
    return Array.prototype.slice.call(
      document.querySelectorAll("#edit-user-modal [id^='edit-tab-']")
    );
  }

  function selectedUserId() {
    var field = document.querySelector(
      "#edit-user-modal #edit-userid, #edit-userid"
    );
    return field ? safeText(field.value) : "";
  }

  function selectedUserName() {
    var field = document.querySelector(
      "#edit-user-modal #edit-username, #edit-username"
    );
    return field ? safeText(field.value) : "";
  }

  function setAdminTabVisible() {
    var panel = document.getElementById(ADMIN_PANEL_ID);
    var button = document.getElementById(ADMIN_TAB_ID);
    tabPanels().forEach(function (candidate) {
      candidate.style.display = candidate === panel ? "block" : "none";
    });
    tabButtons().forEach(function (candidate) {
      candidate.className =
        candidate === button
          ? "pb-3 text-[13px] font-bold text-brand-500 border-b-2 border-brand-500 transition-all"
          : "pb-3 text-[13px] font-medium text-gray-500 border-b-2 border-transparent hover:text-gray-700 dark:text-gray-300 transition-all";
    });
  }

  async function refreshAdmin(state) {
    if (!state || !isUsersPage()) return;
    var refreshId = (state.adminRefreshRequest || 0) + 1;
    state.adminRefreshRequest = refreshId;
    cancelQrAutoRefresh(state);
    state.bindingOperationId = (state.bindingOperationId || 0) + 1;
    invalidateBindingStatus(state);
    await cancelBinding(state, true);
    if (state.adminRefreshRequest !== refreshId) return;
    var userId = selectedUserId();
    var userName = selectedUserName();
    state.targetId = userId;
    state.statusUrl = userId
      ? state.prefix + "/status/" + encodeURIComponent(userId)
      : "";
    state.controls.target.textContent = userName || userId || "未选择用户";
    if (!userId) {
      invalidateBindingStatus(state);
      state.controls.action.disabled = true;
      renderBindingStatus(state, "unavailable");
      setStatus(state, "请先选择一个已注册的 Emby 用户。");
      return;
    }
    state.controls.action.disabled = false;
    refreshBindingStatus(state);
    try {
      await loadClients(state);
    } catch (error) {
      setStatus(state, error.message);
      state.controls.action.disabled = true;
    }
  }

  function installAdminTab() {
    if (!isUsersPage()) return;
    var modal = document.getElementById("edit-user-modal");
    if (!modal || document.getElementById(ADMIN_TAB_ID)) return;
    var basicButton = document.getElementById("tab-btn-basic");
    var basicPanel = document.getElementById("edit-tab-basic");
    if (!basicButton || !basicPanel || !basicButton.parentNode) return;

    var tabButton = basicButton.cloneNode(false);
    tabButton.id = ADMIN_TAB_ID;
    tabButton.type = "button";
    tabButton.textContent = "115绑定";
    tabButton.removeAttribute("onclick");
    // Always start inactive; cloning basicButton would otherwise keep the
    // selected blue underline even when another tab is active.
    tabButton.className =
      "pb-3 text-[13px] font-medium text-gray-500 border-b-2 border-transparent hover:text-gray-700 dark:text-gray-300 transition-all";
    basicButton.parentNode.appendChild(tabButton);

    var panel = document.createElement("div");
    panel.id = ADMIN_PANEL_ID;
    panel.className = "ep115-admin-panel";
    panel.style.display = "none";
    var controls = makeBindingControls("ep115-admin", "");
    panel.appendChild(controls.root);
    basicPanel.parentNode.appendChild(panel);

    var state = (adminState = {
      prefix: "/api/manage/115-binding",
      statusUrl: "",
      controls: controls,
      mode: "qr",
      busy: false,
      token: null,
      pollTimer: null,
      polling: false,
      targetId: "",
      bindingStatusRequest: 0,
      bindingStatusRetryTimer: null,
      bindingStatusRetryCount: 0,
      qrPollFailureCount: 0,
      qrCycleId: 0,
      qrPollRequestId: 0,
      qrExpiresAt: 0,
      qrExpiresIn: 0,
      qrCountdownToken: null,
      qrCountdownCycle: 0,
      qrCountdownTimer: null,
      qrRefreshRequested: false,
      qrRefreshInFlight: false,
      qrRefreshTimer: null,
      qrRefreshRetryCount: 0,
      sessionExpiresAt: 0,
      bindingOperationId: 0,
      adminRefreshRequest: 0,
      sessionBody: function () {
        return { emby_user_id: state.targetId };
      }
    });
    wireControls(state);
    tabButton.addEventListener("click", function () {
      setAdminTabVisible();
      refreshAdmin(state);
    });
  }

  function wrapVendorFunctions() {
    if (
      typeof window.switchEditTab === "function" &&
      !window.switchEditTab.__ep115Wrapped
    ) {
      var originalSwitch = window.switchEditTab;
      var wrappedSwitch = function (tabName) {
        if (tabName === "115-binding" && adminState) {
          setAdminTabVisible();
          refreshAdmin(adminState);
          return;
        }
        if (adminState) invalidateBindingStatus(adminState);
        var panel = document.getElementById(ADMIN_PANEL_ID);
        if (panel) panel.style.display = "none";
        return originalSwitch.apply(this, arguments);
      };
      wrappedSwitch.__ep115Wrapped = true;
      window.switchEditTab = wrappedSwitch;
    }

    if (
      typeof window.openEditUserModal === "function" &&
      !window.openEditUserModal.__ep115Wrapped
    ) {
      var originalOpen = window.openEditUserModal;
      var wrappedOpen = function () {
        var result = originalOpen.apply(this, arguments);
        window.setTimeout(function () {
          if (adminState) refreshAdmin(adminState);
        }, 0);
        return result;
      };
      wrappedOpen.__ep115Wrapped = true;
      window.openEditUserModal = wrappedOpen;
    }

    if (
      typeof window.closeEditUserModal === "function" &&
      !window.closeEditUserModal.__ep115Wrapped
    ) {
      var originalClose = window.closeEditUserModal;
      var wrappedClose = function () {
        if (adminState) {
          invalidateBindingStatus(adminState);
          cancelBinding(adminState, true);
        }
        return originalClose.apply(this, arguments);
      };
      wrappedClose.__ep115Wrapped = true;
      window.closeEditUserModal = wrappedClose;
    }
  }


  var usersBindingState = {
    map: {},
    loading: false,
    loaded: false,
    error: "",
    refreshError: "",
    requestId: 0,
    updatedAt: 0
  };
  var USERS_BINDING_OVERVIEW_URL = "/api/manage/115-binding/overview";
  var USERS_AUX_REFRESH_TTL_MS = 30000;

  function usersBindingOverviewReady() {
    return !!(
      usersBindingState.loaded &&
      !usersBindingState.error
    );
  }

  function isUsersBindingUnbound(userId) {
    if (!usersBindingOverviewReady()) return false;
    var id = safeText(userId);
    if (!id) return false;
    var row = usersBindingState.map[id] || null;
    return !row || row.bound !== true;
  }

  function usersBindingOverviewUnboundCount() {
    if (!usersBindingOverviewReady()) return null;
    var count = 0;
    Object.keys(usersBindingState.map).forEach(function (id) {
      var row = usersBindingState.map[id];
      if (!row || row.bound !== true) count += 1;
    });
    return count;
  }

  function notifyUsersBindingOverviewChanged() {
    try {
      if (
        typeof window.renderUsers === "function" &&
        (typeof window.__epUsersShouldRenderForBindingOverview !== "function" ||
          window.__epUsersShouldRenderForBindingOverview())
      ) {
        window.renderUsers();
      }
    } catch (_) {}
    try {
      var event;
      if (typeof window.CustomEvent === "function") {
        event = new CustomEvent("ep115-binding-overview-updated");
      } else {
        event = document.createEvent("Event");
        event.initEvent("ep115-binding-overview-updated", false, false);
      }
      window.dispatchEvent(event);
    } catch (_) {}
  }

  // The users_manage template consumes these read-only helpers. Keeping the
  // overview state private prevents a failed or pending lookup from being
  // mistaken for every user being unbound.
  window.__ep115BindingOverviewReady = usersBindingOverviewReady;
  window.__ep115BindingOverviewError = function () {
    return safeText(usersBindingState.error || usersBindingState.refreshError);
  };
  window.__ep115BindingOverviewUnboundCount = usersBindingOverviewUnboundCount;
  window.__ep115IsUnboundUser = isUsersBindingUnbound;

  var usersGateState = {
    map: {},
    loading: false,
    loaded: false,
    error: "",
    requestId: 0,
    updatedAt: 0
  };

  var GATE_PENDING_BADGE_STYLE =
    "bg-purple-50 text-purple-600 dark:bg-purple-500/10 dark:text-purple-400";
  var GATE_FAILED_BADGE_STYLE =
    "bg-orange-50 text-orange-500 dark:bg-orange-500/10 dark:text-orange-400";

  function gateBadgeFor(record) {
    if (!record || typeof record !== "object") return null;
    var state = safeText(record.state);
    if (state === "activated") {
      // `last_error` is durable state and may outlive a transient CMS
      // response. Never let it replace the authoritative Emby status badge.
      return null;
    }
    if (state === "disabled_pending_bind") {
      return {
        className: GATE_PENDING_BADGE_STYLE,
        text: "🛡 115 待绑定",
        title: "完成 115 绑定前账号保持禁用"
      };
    }
    if (state === "cms_bound_pending_activation") {
      return {
        className: GATE_PENDING_BADGE_STYLE,
        text: "🛡 115 待激活",
        title: "完成 115 激活前账号保持禁用"
      };
    }
    if (state === "activation_failed") {
      return {
        className: GATE_FAILED_BADGE_STYLE,
        text: "🛡 115 激活失败",
        title: "115 激活失败，已自动禁用播放；请重新完成激活"
      };
    }
    return null;
  }

  var STATUS_BADGE_LABELS = [
    "⏰ 已过期",
    "⏸ 已禁用",
    "🔒 已封禁",
    "已过期",
    "将到期",
    "活跃"
  ];

  function findStatusBadge(root) {
    if (!root || !root.querySelectorAll) return null;
    var marked = root.querySelector("[data-user-status-badge]");
    if (marked) return marked;
    // Compatibility for rows rendered by an older cached template.
    var spans = root.querySelectorAll("span.px-2.py-1");
    for (var i = 0; i < spans.length; i++) {
      var text = (spans[i].textContent || "").trim();
      if (STATUS_BADGE_LABELS.indexOf(text) >= 0) return spans[i];
    }
    return null;
  }

  function applyUsersStatusBadges() {
    if (!isUsersPage()) return;
    var map = usersGateState.map;
    var applyTo = function (container) {
      if (!container) return;
      Array.prototype.forEach.call(container.children, function (node) {
        var uid = extractUserIdFromNode(node);
        if (!uid) return;
        var record = map[uid] || null;
        var badge = gateBadgeFor(record);
        var target = findStatusBadge(node);
        if (!target) return;
        var signature = uid + "|" + (badge ? badge.text : "keep");
        if (target.getAttribute("data-ep115-status-sig") === signature) return;
        target.setAttribute("data-ep115-status-sig", signature);
        var category = target.getAttribute("data-status-category") || "";
        if (!badge) {
          // Restore a status badge that an older gate-state response changed
          // while the page stayed open.
          if (category.indexOf("gate_") === 0) {
            var originalClass = target.getAttribute("data-ep115-original-class");
            var originalText = target.getAttribute("data-ep115-original-text");
            var originalTitle = target.getAttribute("data-ep115-original-title");
            var originalCategory = target.getAttribute("data-ep115-original-category");
            if (originalClass) target.className = originalClass;
            if (originalText !== null) target.textContent = originalText || "";
            if (originalTitle !== null) {
              if (originalTitle) target.title = originalTitle;
              else target.removeAttribute("title");
            }
            if (originalCategory !== null) {
              target.setAttribute("data-status-category", originalCategory || "");
            }
            target.setAttribute("data-user-status-badge", "");
          }
          return;
        }
        // Correct both fallbacks, but never override an explicit admin ban.
        // The marker keeps this resilient to class/style changes in users.html.
        var currentText = (target.textContent || "").trim();
        var isGateFallback =
          category === "disabled" ||
          category === "expired_disabled" ||
          category.indexOf("gate_") === 0 ||
          (!category && (currentText === "⏰ 已过期" || currentText === "⏸ 已禁用"));
        if (!isGateFallback) return;
        if (!target.hasAttribute("data-ep115-original-class")) {
          target.setAttribute("data-ep115-original-class", target.className || "");
          target.setAttribute("data-ep115-original-text", target.textContent || "");
          target.setAttribute(
            "data-ep115-original-title",
            target.getAttribute("title") || ""
          );
          target.setAttribute(
            "data-ep115-original-category",
            category
          );
        }
        target.className =
          "px-2 py-1 rounded " + badge.className + " text-[11px] font-bold";
        target.title = badge.title;
        target.textContent = badge.text;
        target.setAttribute("data-user-status-badge", "");
        target.setAttribute("data-status-category", "gate_" + safeText(record.state));
      });
    };
    applyTo(document.getElementById("user-list-body-desktop"));
    applyTo(document.getElementById("user-list-body-mobile"));
    var tbody = document.querySelector("table tbody");
    if (tbody && tbody.id !== "user-list-body-desktop") applyTo(tbody);
  }

  function shortSid(value) {
    var text = safeText(value).trim();
    if (!text) return "";
    if (text.length <= 12) return text;
    return text.slice(0, 4) + "\u2026" + text.slice(-4);
  }

  function clearNode(node) {
    while (node && node.firstChild) node.removeChild(node.firstChild);
  }

  function bindingSignature(userId) {
    var id = safeText(userId);
    if (usersBindingState.loading && !usersBindingState.loaded) return id + "|loading";
    if (usersBindingState.error && !usersBindingState.loaded) return id + "|error";
    var row = usersBindingState.map[id] || null;
    if (!row || !row.bound) return id + "|unbound";
    return (
      id +
      "|bound|" +
      safeText(row["115_user_name"]) +
      "|" +
      safeText(row.sid) +
      "|" +
      ((row.has_cid || row.has_sid) ? "1" : "0")
    );
  }

  function renderBindingInto(node, userId) {
    if (!node) return;
    var signature = bindingSignature(userId);
    if (node.getAttribute("data-ep115-bind-sig") === signature) return;
    node.setAttribute("data-ep115-bind-sig", signature);
    clearNode(node);
    var stack = document.createElement("div");
    stack.className = "ep115-bind-stack";
    var pill = document.createElement("span");
    pill.className = "ep115-bind-pill";
    var uid = safeText(userId);
    var row = uid ? (usersBindingState.map[uid] || null) : null;
    if (!uid) {
      pill.className += " is-unbound";
      pill.textContent = "无ID";
      stack.appendChild(pill);
      node.appendChild(stack);
      return;
    }
    if (usersBindingState.loading && !usersBindingState.loaded) {
      pill.className += " is-loading";
      pill.textContent = "读取中";
      stack.appendChild(pill);
      node.appendChild(stack);
      return;
    }
    if (usersBindingState.error && !usersBindingState.loaded) {
      pill.className += " is-error";
      pill.textContent = "读取失败";
      stack.appendChild(pill);
      node.appendChild(stack);
      return;
    }
    if (!row || !row.bound) {
      pill.className += " is-unbound";
      pill.textContent = "未绑定";
      stack.appendChild(pill);
      node.appendChild(stack);
      return;
    }
    pill.className += " is-bound";
    pill.textContent = "115 · " + (safeText(row["115_user_name"]) || "已绑定");
    stack.appendChild(pill);
    var sid = safeText(row.cid) || safeText(row.sid);
    var sidNode = document.createElement("span");
    sidNode.className = "ep115-bind-sid" + (sid ? "" : " is-missing");
    if (sid) {
      sidNode.title = "CID: " + sid;
      sidNode.textContent = "CID " + shortSid(sid);
    } else {
      sidNode.textContent = "无 CID";
    }
    stack.appendChild(sidNode);
    node.appendChild(stack);
  }


  function extractUserIdFromNode(root) {
    if (!root) return "";
    var checkbox = root.querySelector(
      'input.user-checkbox[value], input[type="checkbox"][value]'
    );
    if (checkbox && checkbox.value) return safeText(checkbox.value);
    // configure button: openEditUserModal('ID')
    var cfg = root.querySelector("button[onclick*='openEditUserModal'], [onclick*='openEditUserModal']");
    if (cfg) {
      var oc = String(cfg.getAttribute("onclick") || "");
      var m = oc.match(/openEditUserModal\(['"]([^'"]+)['"]\)/);
      if (m && m[1]) return safeText(m[1]);
    }
    // avatar image /api/user/image/{id}
    var img = root.querySelector('img[src*="/api/user/image/"]');
    if (img) {
      var src = String(img.getAttribute("src") || "");
      var m2 = src.match(/\/api\/user\/image\/([^?&#]+)/);
      if (m2 && m2[1]) return safeText(decodeURIComponent(m2[1]));
    }
    // data attributes
    var el = root.querySelector("[data-user-id], [data-id], [data-uid]");
    if (el) {
      var v = el.getAttribute("data-user-id") || el.getAttribute("data-id") || el.getAttribute("data-uid");
      if (v) return safeText(v);
    }
    return "";
  }

  function applyUsersBindingColumn() {
    if (!isUsersPage() || window.__ep115BindColApplying) return;
    window.__ep115BindColApplying = true;
    try {
      var table = document.querySelector("table");
      if (!table) return;
      var headRow = table.querySelector("thead tr");
      var body =
        document.getElementById("user-list-body-desktop") ||
        table.querySelector("tbody");
      if (!headRow || !body) return;

      var headers = Array.prototype.slice.call(headRow.children);
      var bindHead = headRow.querySelector(".ep115-bind-col-head");
      if (!bindHead) {
        bindHead = document.createElement("th");
        bindHead.className = "px-6 py-4 ep115-bind-col-head";
        bindHead.textContent = "115绑定";
        var actionHead =
          headers.find(function (th) {
            return /操作/.test((th.textContent || "").replace(/\s+/g, ""));
          }) || headRow.lastElementChild;
        headRow.insertBefore(bindHead, actionHead || null);
      }
      var columnCount = headRow.children.length;

      Array.prototype.forEach.call(body.querySelectorAll("tr"), function (tr) {
        var existing = tr.querySelector(".ep115-bind-cell");
        var userId = extractUserIdFromNode(tr);
        if (!userId) {
          var cfgBtn = tr.querySelector("button[onclick*='openEditUserModal']");
          var oc = cfgBtn ? String(cfgBtn.getAttribute("onclick") || "") : "";
          var m = oc.match(/openEditUserModal\('([^']+)'\)/);
          if (m && m[1]) userId = safeText(m[1]);
        }
        var cells = Array.prototype.slice.call(tr.children);
        if (!cells.length) return;
        if (cells.length === 1 && cells[0].hasAttribute("colspan")) {
          var span = parseInt(cells[0].getAttribute("colspan") || "0", 10);
          if (span > 0 && span !== columnCount) {
            cells[0].setAttribute("colspan", String(columnCount));
          }
          return;
        }
        if (!existing) {
          var actionCell =
            cells.find(function (td) {
              return (
                td.querySelector("button") &&
                /配置|注销/.test(td.textContent || "")
              );
            }) || tr.lastElementChild;
          existing = document.createElement("td");
          existing.className = "px-6 py-4 whitespace-nowrap ep115-bind-cell";
          tr.insertBefore(existing, actionCell || null);
        }
        renderBindingInto(existing, userId);
      });

      var mobile = document.getElementById("user-list-body-mobile");
      if (mobile) {
        Array.prototype.forEach.call(mobile.children, function (card) {
          var line = card.querySelector(".ep115-bind-mobile");
          var userId = extractUserIdFromNode(card);
          if (!line) {
            var host =
              card.querySelector(".flex-1") || card.querySelector("div") || card;
            line = document.createElement("div");
            line.className = "ep115-bind-mobile mt-2";
            host.appendChild(line);
          }
          renderBindingInto(line, userId);
        });
      }
      applyUsersStatusBadges();
    } finally {
      window.__ep115BindColApplying = false;
    }
  }

  function refreshUsersBindingCells() {
    applyUsersBindingColumn();
  }

  function bindingOverviewRows(payload) {
    if (payload && Array.isArray(payload.data)) return payload.data;
    if (Array.isArray(payload)) return payload;
    if (payload && Array.isArray(payload.rows)) return payload.rows;
    return null;
  }

  function applyUsersBindingOverviewPayload(payload, options) {
    var rows = bindingOverviewRows(payload);
    if (!rows) return false;
    var opts = options || {};
    var map = {};
    rows.forEach(function (row) {
      if (!row || typeof row !== "object") return;
      var id = safeText(
        row.emby_id || row.embyId || row.user_id || row.Id || row.id
      );
      if (!id) return;
      map[id] = row;
    });
    usersBindingState.map = map;
    usersBindingState.loaded = true;
    usersBindingState.error = "";
    usersBindingState.refreshError = "";
    usersBindingState.updatedAt = opts.cached ? 0 : Date.now();
    return true;
  }

  function hydrateUsersBindingOverviewCache() {
    if (!isUsersPage() || usersBindingState.loaded) return false;
    try {
      if (typeof ApiCache === "undefined" || !ApiCache.getSync) return false;
      var cached = ApiCache.getSync(USERS_BINDING_OVERVIEW_URL);
      if (!applyUsersBindingOverviewPayload(cached, { cached: true })) {
        return false;
      }
      applyUsersBindingColumn();
      notifyUsersBindingOverviewChanged();
      return true;
    } catch (_) {
      return false;
    }
  }

  function usersAuxDataIsFresh(state) {
    return !!(
      state &&
      state.loaded &&
      state.updatedAt &&
      Date.now() - state.updatedAt < USERS_AUX_REFRESH_TTL_MS
    );
  }

  function refreshUsersBindingOverviewAfterWrite() {
    if (!isUsersPage()) return;
    usersBindingState.updatedAt = 0;
    usersBindingState.refreshError = "";
    try {
      if (typeof ApiCache !== "undefined" && ApiCache.invalidate) {
        ApiCache.invalidate(USERS_BINDING_OVERVIEW_URL);
      }
    } catch (_) {}
    window.setTimeout(function () {
      loadUsersBindingOverview({ force: true });
    }, 0);
  }

  async function fetchUsersBindingOverview() {
    if (typeof ApiCache !== "undefined" && ApiCache.fetch) {
      if (ApiCache.invalidate) {
        ApiCache.invalidate(USERS_BINDING_OVERVIEW_URL);
      }
      var response = await ApiCache.fetch(USERS_BINDING_OVERVIEW_URL, {
        method: "GET",
        credentials: "same-origin",
        headers: { Accept: "application/json" }
      });
      if (!response.ok) {
        throw requestError(fixedError(response), response.status, response.status >= 500);
      }
      return response.json();
    }
    return requestJson(USERS_BINDING_OVERVIEW_URL, { method: "GET" });
  }

  async function loadUsersBindingOverview(options) {
    if (!isUsersPage()) return;
    var opts = options || {};
    if (usersBindingState.loading) return;
    if (!opts.force && usersAuxDataIsFresh(usersBindingState)) return;
    hydrateUsersBindingOverviewCache();
    var requestId = usersBindingState.requestId + 1;
    usersBindingState.requestId = requestId;
    usersBindingState.loading = true;
    usersBindingState.error = "";
    usersBindingState.refreshError = "";
    applyUsersBindingColumn();
    notifyUsersBindingOverviewChanged();
    try {
      var payload = await fetchUsersBindingOverview();
      if (usersBindingState.requestId !== requestId) return;
      if (!applyUsersBindingOverviewPayload(payload)) {
        throw new Error("115 绑定概览响应异常");
      }
      usersBindingState.loading = false;
      applyUsersBindingColumn();
      refreshUsersBindingCells();
      notifyUsersBindingOverviewChanged();
    } catch (error) {
      if (usersBindingState.requestId !== requestId) return;
      usersBindingState.loading = false;
      var message = error && error.message ? error.message : "读取失败";
      if (usersBindingState.loaded) {
        // Keep the last safe snapshot visible while CMS recovers.
        usersBindingState.refreshError = message;
      } else {
        usersBindingState.error = message;
      }
      applyUsersBindingColumn();
      refreshUsersBindingCells();
      notifyUsersBindingOverviewChanged();
    }
  }

  async function loadUsersGateStates(options) {
    if (!isUsersPage()) return;
    var opts = options || {};
    if (usersGateState.loading) return;
    if (!opts.force && usersAuxDataIsFresh(usersGateState)) return;
    var requestId = usersGateState.requestId + 1;
    usersGateState.requestId = requestId;
    usersGateState.loading = true;
    usersGateState.error = "";
    try {
      var payload = await requestJson("/api/manage/115-binding/gate-states", {
        method: "GET"
      });
      if (usersGateState.requestId !== requestId) return;
      var rows = [];
      if (payload && Array.isArray(payload.data)) rows = payload.data;
      else if (Array.isArray(payload)) rows = payload;
      var map = {};
      rows.forEach(function (row) {
        if (!row || typeof row !== "object") return;
        var id = safeText(row.emby_id || row.embyId);
        if (!id) return;
        map[id] = row;
      });
      usersGateState.map = map;
      usersGateState.loaded = true;
      usersGateState.loading = false;
      usersGateState.updatedAt = Date.now();
    } catch (error) {
      if (usersGateState.requestId !== requestId) return;
      usersGateState.loading = false;
      usersGateState.error = error && error.message ? error.message : "读取失败";
    }
    applyUsersStatusBadges();
  }

  function installUsersManageBindingColumn() {
    if (!isUsersPage()) return;
    ensureStyles();
    hydrateUsersBindingOverviewCache();
    applyUsersBindingColumn();
    if (!usersBindingState.loading) {
      loadUsersBindingOverview();
    }
    if (!usersGateState.loaded && !usersGateState.loading) {
      loadUsersGateStates();
    }
    if (!window.__ep115UsersBindColObs && window.MutationObserver) {
      window.__ep115UsersBindColObs = true;
      var scheduled = false;
      new MutationObserver(function () {
        if (!isUsersPage() || window.__ep115BindColApplying || scheduled) return;
        // Only react when the users table is missing our column cells.
        var body = document.getElementById("user-list-body-desktop");
        var needs =
          !document.querySelector(".ep115-bind-col-head") ||
          (body &&
            body.querySelector("tr") &&
            !body.querySelector(".ep115-bind-cell"));
        if (!needs) return;
        scheduled = true;
        window.setTimeout(function () {
          scheduled = false;
          applyUsersBindingColumn();
        }, 50);
      }).observe(document.documentElement, { childList: true, subtree: true });
    }
    // Refresh after the exact user-list request, but do not duplicate the
    // overview/gate requests already completed during initial page load.
    if (!window.__ep115UsersBindFetchWrapped && typeof window.fetch === "function") {
      window.__ep115UsersBindFetchWrapped = true;
      var originalFetch = window.fetch;
      window.fetch = function () {
        var args = arguments;
        return originalFetch.apply(this, args).then(function (response) {
          try {
            var input = args[0];
            var url = typeof input === "string" ? input : (input && input.url) || "";
            var parsedPath = "";
            var forceAuxRefresh = false;
            try {
              var parsedUrl = new URL(url, window.location.origin);
              parsedPath = parsedUrl.pathname;
              forceAuxRefresh = parsedUrl.searchParams.get("refresh") === "true";
            } catch (_) {
              parsedPath = String(url || "").split("?", 1)[0];
              forceAuxRefresh = String(url || "").indexOf("refresh=true") >= 0;
            }
            if (
              isUsersPage() &&
              parsedPath === "/api/manage/users"
            ) {
              window.setTimeout(function () {
                loadUsersBindingOverview({ force: forceAuxRefresh });
                loadUsersGateStates({ force: forceAuxRefresh });
              }, 80);
            }
          } catch (_) {}
          return response;
        });
      };
    }
  }

  function install() {
    ensureStyles();
    installProfile();
    installAdminTab();
    installUsersManageBindingColumn();
    wrapVendorFunctions();
    if (!installed && window.MutationObserver) {
      installed = true;
      var scheduled = false;
      new MutationObserver(function () {
        if (scheduled) return;
        scheduled = true;
        window.setTimeout(function () {
          scheduled = false;
          installProfile();
          installAdminTab();
          installUsersManageBindingColumn();
          wrapVendorFunctions();
        }, 30);
      }).observe(document.documentElement, {
        childList: true,
        subtree: true,
        attributes: true,
        attributeFilter: ["class", "style", "x-show", "hidden", "aria-hidden"]
      });
    }
    // Keep trying until the profile action mount exists. Login shells and
    // Alpine tab switches can delay the grid far beyond first paint.
    if (!window.__ep115ProfileRetry && isProfilePage()) {
      window.__ep115ProfileRetry = true;
      var attempts = 0;
      var timer = window.setInterval(function () {
        attempts += 1;
        installProfile();
        var toggle = document.getElementById("ep115-profile-toggle");
        if ((toggle && document.body.contains(toggle)) || attempts >= 120) {
          // Do not stop forever on success: tab switches can recreate DOM.
          if (toggle && document.body.contains(toggle) && attempts >= 8) {
            // Slow down after a successful mount, but keep a light heartbeat.
            window.clearInterval(timer);
            window.setInterval(function () {
              if (!isProfilePage()) return;
              var live = document.getElementById("ep115-profile-toggle");
              if (!live || !document.body.contains(live)) installProfile();
            }, 2000);
          }
        }
      }, 500);
    }
    if (!window.__ep115ProfileFocusHooks) {
      window.__ep115ProfileFocusHooks = true;
      window.addEventListener("focus", install);
      document.addEventListener("visibilitychange", function () {
        if (!document.hidden) install();
      });
      // Bottom-tab "我的" is usually an in-app state change, not a navigation.
      function delegatedToggle(event) {
        var target = event && event.target;
        var toggle =
          target && target.closest
            ? target.closest("#ep115-profile-toggle, [data-ep115-open='1']")
            : null;
        if (!toggle) {
          window.setTimeout(install, 50);
          return;
        }
        // Fallback only: Alpine @click is preferred. If Alpine already handled
        // the event, this still safely no-ops when the dialog is opening.
        ep115Open115Binding(event);
      }
      document.addEventListener("click", delegatedToggle, true);
    }
  }

  if (isProfilePage() || isUsersPage()) {
    install();
    if (document.readyState === "loading") {
      document.addEventListener("DOMContentLoaded", install, { once: true });
    }
    window.addEventListener("load", install, { once: true });
    // hash/query tab switches on the same path
    window.addEventListener("popstate", install);
    window.addEventListener("hashchange", install);
  }
}());
