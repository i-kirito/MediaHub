/* EmbyPulse local beta: one explicit builder for LAN web navigation. */
(function (root) {
    'use strict';
    let base = '', serverId = '';
    const text = value => value == null ? '' : String(value).trim();
    function normalizeBase(value) {
        if (typeof value !== 'string' || !value.trim()) return '';
        try {
            const url = new URL(value.trim());
            if (!['http:', 'https:'].includes(url.protocol) || !url.hostname || url.username || url.password) return '';
            url.pathname = url.pathname.replace(/\/+$/, '').replace(/\/web(?:\/index\.html)?$/i, '').replace(/\/+$/, '');
            url.search = ''; url.hash = '';
            return url.href.replace(/\/+$/, '');
        } catch (_) { return ''; }
    }
    function configure(value, id) {
        base = normalizeBase(value);
        serverId = text(id);
    }
    function build(route, key, id, sid) {
        if (!base || !text(id)) return '#';
        const params = new URLSearchParams({[key]: text(id)});
        const resolvedServer = text(sid) || serverId;
        if (resolvedServer) params.set('serverId', resolvedServer);
        return base + '/web/index.html#!/' + route + '?' + params.toString();
    }
    function item(id, sid) { return build('item', 'id', id, sid); }
    function library(id, sid) { return build('videos', 'parentId', id, sid); }
    function fromUrl(value, fallbackId) {
        if (!base) return '#';
        try {
            const original = new URL(text(value), base + '/');
            if (!['http:', 'https:'].includes(original.protocol) || original.username || original.password) return '#';
            const match = original.hash.match(/^#!?\/(item|videos)\?(.+)$/);
            if (match) {
                const p = new URLSearchParams(match[2]);
                return match[1] === 'videos'
                    ? library(p.get('parentId'), p.get('serverId'))
                    : item(p.get('id'), p.get('serverId'));
            }
        } catch (_) { /* An explicit item ID is the only safe fallback. */ }
        return fallbackId ? item(fallbackId) : '#';
    }
    function open(url) {
        if (url === '#') return false;
        root.open(url, '_blank', 'noopener,noreferrer');
        return true;
    }
    root.EmbyLinks = Object.freeze({
        configure, normalizeBase, item, library, fromUrl,
        openItem: (id, sid) => open(item(id, sid)),
        openLibrary: (id, sid) => open(library(id, sid)),
        get base() { return base; },
        get serverId() { return serverId; }
    });
})(window);
