"""Minimal CloudDrive2 gRPC-Web presence probe.

The runtime image deliberately does not import grpcio or protobuf. CD2 exposes
the same unary FindFileByPath RPC over gRPC-Web, so this module encodes the
two-string request and reads only the response framing/status. It is used as
an authoritative current-presence check for MoviePilot's organized destination.
"""

from __future__ import annotations

import httpx

from overlay.refiner_engine.config import settings


def _encode_varint(value: int) -> bytes:
    out = bytearray()
    value = int(value)
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _encode_string_field(field_number: int, value: str) -> bytes:
    data = str(value).encode("utf-8")
    return _encode_varint((int(field_number) << 3) | 2) + _encode_varint(len(data)) + data


def _grpc_web_frame(payload: bytes) -> bytes:
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


def _find_file_request(path: str) -> bytes:
    # clouddrive.proto:
    # message FindFileByPathRequest { string parentPath = 1; string path = 2; }
    return _encode_string_field(2, path)


def _grpc_frames(content: bytes) -> tuple[list[bytes], dict[str, str]]:
    data_frames: list[bytes] = []
    trailers: dict[str, str] = {}
    index = 0
    while index + 5 <= len(content):
        flag = content[index]
        length = int.from_bytes(content[index + 1:index + 5], "big")
        index += 5
        end = index + length
        if end > len(content):
            return [], {"framing-error": "true"}
        frame = content[index:end]
        index = end
        if flag & 0x80:
            text = frame.decode("utf-8", errors="ignore")
            for line in text.replace("\r\n", "\n").split("\n"):
                if ":" not in line:
                    continue
                key, value = line.split(":", 1)
                trailers[key.strip().lower()] = value.strip()
        elif frame:
            data_frames.append(frame)
    if index != len(content):
        return [], {"framing-error": "true"}
    return data_frames, trailers


def _grpc_status(response: httpx.Response, trailers: dict[str, str]) -> str:
    if trailers.get("framing-error"):
        return "unknown"
    value = response.headers.get("grpc-status")
    if value is not None:
        return value.strip()
    return trailers.get("grpc-status", "").strip()


class CloudDrivePresenceClient:
    """Read-only current existence checks against CloudDrive2."""

    def __init__(self, url: str = "", token: str = ""):
        self.url = (url or settings.clouddrive_url or "").strip().rstrip("/")
        self.token = (token or settings.clouddrive_token or "").strip()
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(10.0, connect=4.0),
            verify=False,
        )

    @property
    def is_configured(self) -> bool:
        return bool(self.url and self.token)

    async def force_expire_dir_cache(self) -> bool:
        if not self.is_configured:
            return False
        endpoint = f"{self.url}/clouddrive.CloudDriveFileSrv/ForceExpireDirCache"
        try:
            response = await self._client.post(
                endpoint,
                content=_grpc_web_frame(b""),
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/grpc-web+proto",
                    "x-grpc-web": "1",
                },
            )
        except httpx.TransportError:
            return False
        if response.status_code >= 400:
            return False
        _, trailers = _grpc_frames(response.content or b"")
        status = _grpc_status(response, trailers)
        return status == "0"

    async def find_file_by_path(self, path: str) -> bool | None:
        """Return true only when CD2 returns a successful non-empty file reply.

        NOT_FOUND (grpc-status=5) is false. Transport errors, malformed
        replies and unknown status return None, never fabricated absence.
        """

        path = str(path or "").strip()
        if not self.is_configured or not path:
            return None
        endpoint = f"{self.url}/clouddrive.CloudDriveFileSrv/FindFileByPath"
        try:
            response = await self._client.post(
                endpoint,
                content=_grpc_web_frame(_find_file_request(path)),
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/grpc-web+proto",
                    "x-grpc-web": "1",
                },
            )
        except httpx.TransportError:
            return None
        if response.status_code >= 400:
            return None
        data_frames, trailers = _grpc_frames(response.content or b"")
        status = _grpc_status(response, trailers)
        if status == "5":
            return False
        if status != "0" or not data_frames:
            return None
        return True

    async def close(self) -> None:
        await self._client.aclose()
