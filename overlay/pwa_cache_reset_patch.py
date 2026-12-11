"""Retire legacy service workers that can keep an old portal shell cached forever."""
from __future__ import annotations

from fastapi import FastAPI
from fastapi.responses import Response
from fastapi.routing import APIRoute

RESET_SERVICE_WORKER = r"""
const RESET_VERSION = 'v564-20261125';

async function clearCaches() {
  const keys = await caches.keys();
  await Promise.all(keys.map((key) => caches.delete(key)));
}

self.addEventListener('install', (event) => {
  self.skipWaiting();
  event.waitUntil(clearCaches());
});

self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    await clearCaches();
    try {
      await self.registration.unregister();
    } catch (_) {}
    const clients = await self.clients.matchAll({
      type: 'window',
      includeUncontrolled: true,
    });
    await Promise.allSettled(clients.map((client) => client.navigate(client.url)));
  })());
});
""".strip()


def install(app: FastAPI) -> bool:
    if getattr(app.state, "pwa_cache_reset_v564", False):
        return False

    app.router.routes = [
        route
        for route in app.router.routes
        if not isinstance(route, APIRoute) or route.path != "/sw.js"
    ]

    async def reset_service_worker() -> Response:
        return Response(
            RESET_SERVICE_WORKER,
            media_type="application/javascript",
            headers={
                "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
                "Pragma": "no-cache",
                "Expires": "0",
                "Service-Worker-Allowed": "/",
                "X-Content-Type-Options": "nosniff",
            },
        )

    app.add_api_route(
        "/sw.js",
        reset_service_worker,
        methods=["GET"],
        include_in_schema=False,
        name="reset_legacy_service_worker",
    )
    app.state.pwa_cache_reset_v564 = True
    return True
