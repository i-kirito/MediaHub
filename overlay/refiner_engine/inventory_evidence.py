"""Current inventory evidence shared by gap scans, refresh and import badges.

Only positive, non-virtual inventory can remove a gap. A failed/incomplete
request raises; it never becomes an authoritative empty inventory.
"""
from __future__ import annotations

import asyncio
import copy
import re
from typing import Any

SETTINGS_KEY = "__official_gap_series_settings__"
PEERS_PREFIX = "__gap_peer_inventory__:"
OBSERVATIONS_PREFIX = "__gap_current_inventory__:"


class VerificationError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def record_issue(observation: dict, stage: str, error: Exception, season: int = 0):
    message = str(error) if isinstance(error, VerificationError) else "接口读取未完成"
    observation.setdefault("issues", []).append({
        "stage": stage, "code": getattr(error, "code", type(error).__name__),
        "season": season, "message": message,
    })


def pending_series(cache: dict, ignored=()) -> list[dict]:
    fields = ("series_id", "series_name", "tmdb_id", "library_id", "library_name",
              "metadata_uncertain", "inventory_uncertain", "issues", "checked_at", "retry_count")
    rows = []
    for key, observation in cache.items():
        if (not key.startswith(OBSERVATIONS_PREFIX) or not isinstance(observation, dict)
                or not (observation.get("metadata_uncertain") or observation.get("inventory_uncertain"))):
            continue
        series_id = str(observation.get("series_id") or key[len(OBSERVATIONS_PREFIX):])
        if series_id in ignored:
            continue
        rows.append({**{field: copy.deepcopy(observation[field]) for field in fields if field in observation},
                     "series_id": series_id})
    return sorted(rows, key=lambda row: (str(row.get("library_name") or ""),
                                         str(row.get("series_name") or ""), row["series_id"]))


def unverified(card: dict, reason: str, present: dict | None = None) -> dict:
    result = copy.deepcopy(card)
    result["inventory_uncertain"] = True
    result["verification_message"] = reason
    if present is not None:
        result["inventory_present"] = present
        result = reconcile_positive_coverage(result)
    else:
        result.pop("inventory_present", None)
    return result


async def resolve_current_series(emby, card: dict, fields: str) -> dict | None:
    ids = list(dict.fromkeys(str(value) for value in [
        card.get("series_id"), *(card.get("merged_series_ids") or [])] if value))
    uncertain = False
    for item_id in ids:
        series = await emby.get_item(item_id, fields=fields)
        if series:
            return series
        if await emby.item_exists(item_id) is not False:
            uncertain = True
    if uncertain:
        raise RuntimeError("无法确认 Emby 剧集库存，本次保留待核实记录")
    return None


def number(value: Any, default: int = -1) -> int:
    try:
        if isinstance(value, bool):
            return default
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def provider_id(item: dict, provider: str = "tmdb") -> str:
    ids = item.get("ProviderIds") or {}
    if not isinstance(ids, dict):
        return ""
    names = {provider.lower(), provider.lower() + "id"}
    for key, value in ids.items():
        if str(key).lower() in names:
            text = str(value or "").strip()
            if text and text != "0":
                return text
    return ""


def real_media(item: dict) -> bool:
    if not isinstance(item, dict):
        return False
    if any(item.get(key) is True or str(item.get(key)).lower() == "true"
           for key in ("IsMissing", "MissingEpisode", "IsVirtualItem")):
        return False
    if str(item.get("LocationType") or "").lower() == "virtual":
        return False
    return bool(item.get("Path") or any(
        isinstance(source, dict) and source.get("Path")
        for source in (item.get("MediaSources") or [])))


def expanded_episodes(episodes: list[dict]) -> list[dict]:
    """Expand an Emby combined file into logical episode slots, bounded safely."""
    expanded = []
    for episode in episodes:
        first = number(episode.get("IndexNumber"))
        end = number(episode.get("IndexNumberEnd"), first)
        if first <= 0 or end < first or end - first > 1000:
            expanded.append(dict(episode))
            continue
        for value in range(first, end + 1):
            expanded.append({**episode, "IndexNumber": value})
    return expanded


def present_episodes(episodes: list[dict]) -> dict[str, list[int]]:
    present: dict[str, set[int]] = {}
    for episode in expanded_episodes(episodes):
        season = number(episode.get("ParentIndexNumber"))
        value = number(episode.get("IndexNumber"))
        if season >= 0 and value > 0 and real_media(episode):
            present.setdefault(str(season), set()).add(value)
    return {season: sorted(values) for season, values in present.items()}


def numbering(series: dict, settings: dict) -> str:
    setting = settings.get(str(series.get("Id") or "")) or {}
    if (setting.get("episode_source") == "episode_group"
            and setting.get("episode_group_id")
            and str(setting.get("tmdb_id") or "") == provider_id(series)):
        return "group:" + str(setting["episode_group_id"])
    return "aired"


def same_series(a: dict, b: dict, settings: dict) -> bool:
    left, right = provider_id(a), provider_id(b)
    if left and right:
        if left != right:
            return False
    else:
        left, right = provider_id(a, "imdb"), provider_id(b, "imdb")
        if not left or not right or left != right:
            return False
        # A missing TMDB id must not bridge two conflicting providers.
        if bool(provider_id(a)) != bool(provider_id(b)):
            return False
    imdb_a, imdb_b = provider_id(a, "imdb"), provider_id(b, "imdb")
    if imdb_a and imdb_b and imdb_a != imdb_b:
        return False
    return numbering(a, settings) == numbering(b, settings)


async def merge_peer_inventory(emby, series, library, episodes, seasons, cache,
                               ignored, fetch_all_items, fields):
    """Same library + strong provider identity + same episode numbering only."""
    own_id = str(series.get("Id") or "")
    merged_ids = [own_id]
    lib_id = str(library.get("ItemId") or "")
    if not lib_id or not (provider_id(series) or provider_id(series, "imdb")):
        return episodes, seasons, merged_ids
    key = PEERS_PREFIX + lib_id
    # The full scan preloads this index; one-series refresh loads it once.
    if key not in cache:
        cache[key] = await fetch_all_items(
            emby, lib_id, "Series", "ProviderIds,Name,Path,ProductionYear,ParentId", limit=300)
    settings = cache.get(SETTINGS_KEY) or {}
    combined = list(episodes)
    combined_seasons = set(seasons)
    index_key = key + ":providers"
    if index_key not in cache:
        index = {}
        for peer in cache[key]:
            provider = ("tmdb", provider_id(peer)) if provider_id(peer) else ("imdb", provider_id(peer, "imdb"))
            if provider[1]:
                index.setdefault(provider, []).append(peer)
        cache[index_key] = index
    provider = ("tmdb", provider_id(series)) if provider_id(series) else ("imdb", provider_id(series, "imdb"))
    for peer in cache[index_key].get(provider, []):
        peer_id = str(peer.get("Id") or "")
        if (not peer_id or peer_id == own_id or peer_id in ignored
                or not same_series(series, peer, settings)):
            continue
        peer_episodes = await fetch_all_items(emby, peer_id, "Episode", fields, limit=300)
        combined.extend(peer_episodes)
        combined_seasons.update(number(ep.get("ParentIndexNumber")) for ep in peer_episodes
                                if number(ep.get("ParentIndexNumber")) > 0)
        merged_ids.append(peer_id)
    return combined, combined_seasons, merged_ids


def reconcile_positive_coverage(card: dict) -> dict:
    """Subtract only observed episodes, not another copy's inferred absences."""
    result = dict(card)
    evidence = card.get("inventory_present") or {}
    kept = []
    for gap in card.get("gaps") or []:
        season = str(number(gap.get("season"), 0))
        available = {number(value) for value in evidence.get(season, [])}
        ep = number(gap.get("episode"), 0)
        if ep > 0 and ep in available:
            continue
        if gap.get("season_missing") and available:
            expected = {number(value) for value in (gap.get("expected_episodes") or [])}
            for value in sorted(expected - available):
                if value > 0:
                    kept.append({**gap, "episode": value, "season_missing": False,
                                 "id": f"{card.get('series_id')}:S{int(season):02d}E{value:02d}",
                                 "title": f"S{int(season):02d}E{value:02d}"})
            continue
        kept.append(gap)
    result["gaps"] = kept
    result["gap_count"] = len(kept)
    if str(result.get("media_kind") or "") == "movie":
        result["missing_movies"] = [dict(gap) for gap in kept]
    return result


def merge_positive_coverage(keeper: dict, duplicate: dict) -> dict:
    if (str(keeper.get("media_kind") or "tv") != "tv"
            or not keeper.get("tmdb_id")
            or str(keeper.get("tmdb_id")) != str(duplicate.get("tmdb_id"))
            or keeper.get("inventory_numbering", "aired") != duplicate.get("inventory_numbering", "aired")):
        return keeper
    if (keeper.get("imdb_id") and duplicate.get("imdb_id")
            and str(keeper["imdb_id"]) != str(duplicate["imdb_id"])):
        return keeper
    evidence: dict[str, set[int]] = {}
    for card in (keeper, duplicate):
        for season, values in (card.get("inventory_present") or {}).items():
            evidence.setdefault(str(season), set()).update(number(value) for value in values)
    keeper["inventory_present"] = {s: sorted(e for e in values if e > 0) for s, values in evidence.items()}
    return reconcile_positive_coverage(keeper)


async def prune_present_movie_gaps(emby, cards, libraries, fetch_all_items):
    """Recheck all movie targets once against all enabled movie libraries."""
    if not any(str(card.get("media_kind") or "") == "movie" for card in cards):
        return cards, True
    if not libraries:
        return cards, False
    present = set()
    healthy = True
    semaphore = asyncio.Semaphore(2)
    async def read_library(lib):
        async with semaphore:
            return await fetch_all_items(
                emby, str(lib["ItemId"]), "Movie",
                "ProviderIds,Path,MediaSources,LocationType,IsMissing,IsVirtualItem", limit=300)
    pages = await asyncio.gather(*(read_library(lib) for lib in libraries), return_exceptions=True)
    for rows in pages:
        if isinstance(rows, BaseException):
            healthy = False
            continue
        present.update(provider_id(item) for item in rows if real_media(item) and provider_id(item))
    results = []
    for card in cards:
        if str(card.get("media_kind") or "") != "movie":
            results.append(card)
            continue
        copy_card = dict(card)
        original = card.get("gaps") or []
        gaps = [dict(gap) for gap in original
                if str(gap.get("movie_tmdb_id") or gap.get("tmdb_id") or "") not in present]
        if not gaps:
            continue
        copy_card["gaps"] = gaps
        copy_card["missing_movies"] = [dict(gap) for gap in gaps]
        copy_card["gap_count"] = len(gaps)
        copy_card["present_movie_count"] = number(card.get("present_movie_count"), 0) + len(original) - len(gaps)
        if not healthy:
            copy_card["inventory_uncertain"] = True
        else:
            copy_card.pop("inventory_uncertain", None)
        results.append(copy_card)
    return results, healthy
