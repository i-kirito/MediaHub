"""Align numeric ranking badges in generated viewing-report posters.

The bytecode-only report renderer centers the ranking glyph horizontally but
uses the font's default baseline with fixed offsets.  A font's ascent/descent
differs between glyphs, so the first three ranks can look uneven inside their
circles.  Keep the vendor renderer and poster layout intact, and correct only
the numeric rank text while it is being drawn.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from functools import wraps
from typing import Any


logger = logging.getLogger(__name__)
_INSTALL_LOCK = threading.RLock()
_DRAW_LOCK = threading.RLock()
_PATCH_MARKER = "_ep_poster_rank_alignment_patch"


def _font_from_call(args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
    """Return the Pillow font regardless of positional/keyword invocation."""

    if "font" in kwargs:
        return kwargs["font"]
    # ImageDraw.text(self, xy, text, font=None, fill=None, ...)
    return args[0] if args else None


def _font_size(font: Any) -> int:
    return int(getattr(font, "size", 0) or 0)


def _rank_mode(text: Any, font: Any, kwargs: dict[str, Any]) -> str | None:
    """Return the vendor layout whose numeric rank needs correction."""

    if not isinstance(text, str) or not text.isdigit() or len(text) > 2:
        return None
    if _font_size(font) == 48:
        return "film_strip"
    # The grid/hero layouts use the default dark rank text and an 18px font;
    # keep other small numeric labels untouched.
    if _font_size(font) == 18 and kwargs.get("fill") == (0, 0, 0):
        return "circle"
    return None


def _aligned_text_method(original: Callable[..., Any]) -> Callable[..., Any]:
    @wraps(original)
    def draw_text(self: Any, xy: Any, text: Any, *args: Any, **kwargs: Any) -> Any:
        font = _font_from_call(args, kwargs)
        mode = _rank_mode(text, font, kwargs)
        if mode:
            try:
                bbox = self.textbbox((0, 0), text, font=font)
                width = bbox[2] - bbox[0]
                height = bbox[3] - bbox[1]
                if mode == "film_strip":
                    # The vendor position is already centered by bbox
                    # width/height, but omits bbox bearings and subtracts
                    # five pixels from Y.
                    xy = (xy[0] - bbox[0], xy[1] + 5 - bbox[1])
                else:
                    # Grid/hero draw a 24px-radius circle and place the
                    # glyph at center-5, center-8.  Re-center using the real
                    # glyph bounds instead of the default baseline.
                    xy = (
                        xy[0] + 5 - width // 2 - bbox[0],
                        xy[1] + 8 - height // 2 - bbox[1],
                    )
            except Exception:
                logger.debug("rank glyph alignment skipped", exc_info=True)
        return original(self, xy, text, *args, **kwargs)

    setattr(draw_text, _PATCH_MARKER, True)
    setattr(draw_text, "_ep_original", original)
    return draw_text


def install_report_poster_rank_alignment() -> bool:
    """Install the rank-glyph correction once during application startup."""

    with _INSTALL_LOCK:
        try:
            from PIL import ImageDraw
            from app.services.report_service import ReportGenerator
        except Exception:
            logger.exception("report poster rank patch import failed")
            return False

        installed = False
        for method_name in (
            "_draw_film_strip_layout",
            "_draw_card_grid_layout",
            "_draw_hero_poster_layout",
        ):
            current = getattr(ReportGenerator, method_name, None)
            if current is None:
                logger.warning("report poster rank target unavailable: %s", method_name)
                continue
            if getattr(current, _PATCH_MARKER, False):
                installed = True
                continue

            @wraps(current)
            def aligned_layout(self: Any, *args: Any, _original=current, **kwargs: Any) -> Any:
                # Pillow's draw class is shared by all poster requests.  Hold
                # a short lock so concurrent requests cannot observe a
                # half-patched method; poster generation itself is unchanged.
                original_text = ImageDraw.ImageDraw.text
                with _DRAW_LOCK:
                    ImageDraw.ImageDraw.text = _aligned_text_method(original_text)
                    try:
                        return _original(self, *args, **kwargs)
                    finally:
                        ImageDraw.ImageDraw.text = original_text

            setattr(aligned_layout, _PATCH_MARKER, True)
            setattr(aligned_layout, "_ep_original", current)
            setattr(ReportGenerator, method_name, aligned_layout)
            installed = True
        return installed


__all__ = ["install_report_poster_rank_alignment"]
