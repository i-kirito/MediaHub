import threading
import time

import psutil

_lock = threading.Lock()
_data = None
_sampler = None


def _sample_once(interval=1.0):
    global _data
    cpu = psutil.cpu_percent(interval=interval)
    snapshot = {
        "cpu": round(float(cpu), 1),
        "memory": round(float(psutil.virtual_memory().percent), 1),
        "disk": round(float(psutil.disk_usage("/").percent), 1),
    }
    with _lock:
        _data = snapshot


def _sampler_loop():
    psutil.cpu_percent(interval=None)
    while True:
        try:
            _sample_once(1.0)
        except Exception:
            time.sleep(2.0)


def api_system_monitor(request, user=None):
    with _lock:
        snapshot = dict(_data) if _data else {"cpu": 0.0, "memory": 0.0, "disk": 0.0}
    return {"status": "success", "data": snapshot}


def install_system_monitor_patch(app, stats):
    global _sampler
    if _sampler is None or not _sampler.is_alive():
        _sampler = threading.Thread(target=_sampler_loop, name="ep-system-monitor-sampler", daemon=True)
        _sampler.start()
    old = stats.api_system_monitor
    patched = 0
    for route in list(getattr(app, "routes", []) or []):
        if getattr(route, "endpoint", None) is old:
            route.endpoint = api_system_monitor
            dependant = getattr(route, "dependant", None)
            if dependant is not None:
                dependant.call = api_system_monitor
            patched += 1
    stats.api_system_monitor = api_system_monitor
    print(f"[EP-SYSMON] instant sampler installed routes={patched}", flush=True)
    return patched > 0
