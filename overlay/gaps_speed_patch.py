"""Reduce repeated payload work on the missing-items page.

The vendor page already caches and lazily renders its cards, but its status
pollers repeatedly download the complete gap snapshot. This patch adds a
small permission-protected metadata endpoint and updates the page to fetch
the large snapshot only when its revision changes.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from fastapi import Depends

logger = logging.getLogger(__name__)

_MARKER = "ep-gaps-speed-v259"
_META_PATH = "/api/gaps/scan/meta"


def _results_revision(status: dict[str, Any]) -> str:
    """Build a stable revision from scan state without hashing full JSON."""

    summary = status.get("summary") if isinstance(status.get("summary"), dict) else {}
    results = status.get("results")
    results_count = status.get("results_count")
    if results_count is None and isinstance(results, list):
        results_count = len(results)
    fields = (
        summary.get("cache_revision") or status.get("cache_revision") or "",
        bool(summary.get("partial")),
        status.get("created_at") or "",
        status.get("finished_at") or "",
        status.get("started_at") or "",
        status.get("is_scanning") or False,
        status.get("progress") or 0,
        status.get("processed") or 0,
        status.get("total") or 0,
        results_count if results_count is not None else "",
        summary.get("gap_count") or 0,
        status.get("error") or "",
    )
    return "|".join(str(value) for value in fields)


def _meta_payload(status: dict[str, Any], auto_fill: dict[str, Any], enabled: bool) -> dict[str, Any]:
    """Keep fields needed for progress indicators, never card results."""

    summary = status.get("summary") if isinstance(status.get("summary"), dict) else {}
    results = status.get("results")
    results_count = len(results) if isinstance(results, list) else 0
    payload = {
        "is_scanning": bool(status.get("is_scanning")),
        "progress": status.get("progress") or 0,
        "total": status.get("total") or 0,
        "processed": status.get("processed") or 0,
        "current_item": status.get("current_item") or "",
        "error": status.get("error") or "",
        "started_at": status.get("started_at") or "",
        "finished_at": status.get("finished_at") or "",
        "created_at": status.get("created_at") or "",
        "summary": dict(summary),
        "results_count": results_count,
        "results_revision": _results_revision({**status, "results_count": results_count}),
        "auto_fill": dict(auto_fill),
        "auto_fill_enabled": bool(enabled),
    }
    # The page loads auto-fill jobs through its existing dedicated endpoint.
    return payload


async def _gap_scan_meta():
    from overlay.refiner_engine.routers import gaps

    await gaps._hydrate_cache_if_needed()
    status = dict(gaps._scan_status)
    return gaps._success(
        _meta_payload(
            status,
            gaps._auto_fill_status,
            await gaps.get_gap_auto_fill_enabled(),
        )
    )


def _replace_method(text: str, start: str, end: str, replacement: str) -> str:
    begin = text.find(start)
    if begin < 0:
        raise ValueError(f"missing template marker: {start}")
    finish = text.find(end, begin + len(start))
    if finish < 0:
        raise ValueError(f"missing template end marker: {end}")
    return text[:begin] + replacement + text[finish:]


def _patch_template(path: Path) -> bool:
    text = path.read_text(encoding="utf-8")
    if _MARKER in text:
        return True

    old_init = """            this.checkStatus();
            this.startSilentPolling();
            this.triggerVerify();
"""
    new_init = """            this.checkStatus();
            this.startSilentPolling();
"""
    if old_init not in text:
        raise ValueError("gaps init block was not found")
    text = text.replace(old_init, new_init, 1)

    old_visibility = """                if (!document.hidden && !this.isScanning) {
                    this.triggerVerify();
                    this.checkStatusSilent();
                }
"""
    new_visibility = """                if (!document.hidden && !this.isScanning) {
                    this.checkStatusSilent();
                }
"""
    if old_visibility not in text:
        raise ValueError("gaps visibility block was not found")
    text = text.replace(old_visibility, new_visibility, 1)

    old_revision = """        _lastResultsFingerprint: '',
        _silentStatusInFlight: false,
"""
    new_revision = """        _lastResultsFingerprint: '',
        _lastResultsRevision: '',
        _silentStatusInFlight: false,
"""
    if old_revision not in text:
        raise ValueError("gaps revision state block was not found")
    text = text.replace(old_revision, new_revision, 1)

    helper = """        async _fetchGapProgress() {
            try {
                const res = await fetch('/api/gaps/scan/progress?_t=' + Date.now(), { cache: 'no-store' });
                if (!res.ok) return null;
                const data = await res.json();
                return data.status === 'success' ? data : null;
            } catch (e) {
                return null;
            }
        },

        async _fetchGapMeta() {
            try {
                const res = await fetch('/api/gaps/scan/meta?_t=' + Date.now(), { cache: 'no-store' });
                if (!res.ok) return null;
                const data = await res.json();
                return data.status === 'success' ? data : null;
            } catch (e) {
                return null;
            }
        },

        _gapRevision(state) {
            if (!state || typeof state !== 'object') return '';
            if (state.results_revision) return String(state.results_revision);
            const summary = state.summary && typeof state.summary === 'object' ? state.summary : {};
            const resultCount = state.results_count != null
                ? state.results_count
                : (Array.isArray(state.results) ? state.results.length : '');
            return [
                state.created_at || '', state.finished_at || '', state.started_at || '',
                !!state.is_scanning, state.progress || 0, state.processed || 0,
                state.total || 0, resultCount, summary.gap_count || 0, state.error || ''
            ].join('|');
        },

"""
    marker = "        async checkStatusSilent() {\n"
    if marker not in text:
        raise ValueError("gaps silent polling method was not found")
    text = text.replace(marker, helper + marker, 1)

    text = _replace_method(
        text,
        "        async checkStatusSilent() {\n",
        "        async openConfigModal() {\n",
        """        async checkStatusSilent() {
            if (this._silentStatusInFlight || this.isScanning || this.movieBatch.active) return;
            this._silentStatusInFlight = true;
            try {
                const metaResponse = await this._fetchGapMeta();
                if (!metaResponse) return;
                const meta = metaResponse.data || {};
                const revision = this._gapRevision(meta);
                if (!this._lastResultsRevision || revision !== this._lastResultsRevision || !this.gapData.length) {
                    const fullResponse = await this._fetchGapProgress();
                    if (fullResponse) {
                        const state = fullResponse.data || {};
                        this._lastResultsRevision = this._gapRevision(state);
                        const fingerprint = this._resultFingerprint(state.results || []);
                        if (fingerprint !== this._lastResultsFingerprint || !this.gapData.length) {
                            this._lastResultsFingerprint = fingerprint;
                            this.applyProgressState(state);
                        } else {
                            this.applyProgressState({ ...state, results: undefined });
                        }
                    }
                } else {
                    this.applyProgressState(meta);
                }
            } finally {
                this._silentStatusInFlight = false;
            }
        },

""",
    )

    text = _replace_method(
        text,
        "        async checkStatus() {\n",
        "        async startScan() {\n",
        """        async checkStatus() {
            const response = await this._fetchGapProgress();
            if (!response) return;
            const state = response.data || {};
            this._lastResultsRevision = this._gapRevision(state);
            if (state.is_scanning) {
                const incomingResults = Array.isArray(state.results) ? state.results : [];
                this.applyProgressState(
                    incomingResults.length || !this.gapData.length
                        ? state
                        : { ...state, results: undefined }
                );
                this.startPolling();
            } else if (Array.isArray(state.results)) {
                const fingerprint = this._resultFingerprint(state.results || []);
                if (fingerprint === this._lastResultsFingerprint) {
                    this.applyProgressState({ ...state, results: undefined });
                    return;
                }
                this._lastResultsFingerprint = fingerprint;
                this.applyProgressState(state);
            }
        },

""",
    )

    text = _replace_method(
        text,
        "        startPolling() {\n",
        "        resolveEmbyBase() {\n",
        """        startPolling() {
            this.isScanning = true;
            if (this.pollInterval) clearInterval(this.pollInterval);
            this.pollInterval = setInterval(async () => {
                if (document.hidden) return;
                try {
                    const metaResponse = await this._fetchGapMeta();
                    if (!metaResponse) return;
                    const meta = metaResponse.data || {};
                    const revision = this._gapRevision(meta);
                    let state = meta;
                    if (!this._lastResultsRevision || revision !== this._lastResultsRevision || !this.gapData.length) {
                        const fullResponse = await this._fetchGapProgress();
                        if (fullResponse) {
                            state = fullResponse.data || {};
                            this._lastResultsRevision = this._gapRevision(state);
                        }
                    }
                    const hasResults = Array.isArray(state.results);
                    const fingerprint = hasResults ? this._resultFingerprint(state.results || []) : this._lastResultsFingerprint;
                    const resultsChanged = hasResults && fingerprint !== this._lastResultsFingerprint;
                    if (resultsChanged) this._lastResultsFingerprint = fingerprint;
                    const hasIncomingResults = hasResults && state.results.length > 0;

                    if (!state.is_scanning) {
                        clearInterval(this.pollInterval);
                        this.pollInterval = null;
                        if (state.error) this.showToast('error', '扫描出错', state.error);
                        this.applyProgressState(
                            resultsChanged || !this.gapData.length ? state : { ...state, results: undefined }
                        );
                    } else if ((resultsChanged && (hasIncomingResults || !this.gapData.length)) || !this.gapData.length) {
                        this.applyProgressState(state);
                    } else {
                        this.applyProgressState({ ...state, results: undefined });
                    }
                } catch (e) {}
            }, 1000);
        },

""",
    )

    text = "<!-- ep-gaps-speed-v259: metadata polling avoids repeated full snapshots. -->\n" + text
    path.write_text(text, encoding="utf-8")
    return True


def install_gaps_speed_patch(app: Any) -> bool:
    """Register the metadata endpoint and patch the vendor gaps template."""

    if getattr(app.state, "ep_gaps_speed_v259", False):
        return True
    try:
        from .subaccount_read_permissions import require_gaps_read

        app.add_api_route(
            _META_PATH,
            _gap_scan_meta,
            methods=["GET"],
            dependencies=[Depends(require_gaps_read)],
            tags=["缺集管理"],
        )
        template = Path(__file__).resolve().parents[1] / "templates" / "gaps.html"
        _patch_template(template)
        app.state.ep_gaps_speed_v259 = True
        logger.info("[GAPS-SPEED] metadata polling installed path=%s", _META_PATH)
        return True
    except Exception:
        logger.exception("[GAPS-SPEED] installation failed")
        return False


__all__ = ["install_gaps_speed_patch", "_meta_payload", "_results_revision"]

