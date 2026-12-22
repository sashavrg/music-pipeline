#!/usr/bin/env python3
"""
reconcile_import.py — scheduled consumer side of the pipeline.

The rebuild automated the PRODUCER side (wishlist/recover/... queue downloads
through the slskd ledger) but reconcile — the sole library writer — only ever
ran by hand. This wraps it for unattended use:

    1. poll the slskd in-flight ledger (slskdq.poll) so rows reach terminal
       state on their own — without this, queued/downloading rows outlive their
       transfers forever and only a manual `slskdq --poll` settles them;
    2. compute the BUSY set (slskdq.busy_local_dirs): inbox folders slskd is
       still downloading into. These are shielded from the sweep — slskd moves
       files in one at a time from its incomplete dir, so a slow transfer's
       folder looks mtime-settled between files and would be sliced into park
       fragments (that happened: 2026-07-02, one album parked 4×). If the
       transfers API is unreachable the busy set is UNKNOWN, and this run's
       sweep is skipped entirely — unknown is not empty;
    2b. route audiobooks OUT of the inbox to AUDIOBOOKS_LIBRARY_ROOT (see
       audiobook.py) before the gate sees them. This used to live in
       promote_ready.py and was lost when that was retired (2026-07-02), so
       for months every audiobook was imported into the MUSIC library. A
       folder whose routing fails is skipped this run rather than handed to
       the music gate half-moved;
    3. run `reconcile --inbox --execute --min-age-min N --skip-dir ...` so
       settled downloads in INBOX_DIR flow into the beets library through the
       one gate (NEW / UPGRADE / DUPLICATE-discard / PARK-for-review — never a
       silent dup, never a hard delete);
    4. if anything actually landed in the library (NEW or UPGRADE), trigger a
       Plex Music-section refresh so it shows up without waiting for Plex's own
       scan;
    5. surface parks (things that need human eyes) as a notification WITHOUT
       failing the systemd unit — a park is the gate working, not an error.

DRY-RUN-by-default still lives in reconcile.py; this entrypoint always runs
--execute (that's its whole job) and is meant to be driven by a timer.
"""
from __future__ import annotations

import json
import sqlite3
import time
import urllib.request
from pathlib import Path

from . import audiobook
from . import config as cfg
from . import db as pipeline_db
from . import identity
from . import reconcile
from . import recover
from . import slskdq
from . import wishlist_fulfillment

LOG_FILE = str(cfg.LOG_DIR / "reconcile-import.log")

_log_fh = None


def setup_logging():
    global _log_fh
    _log_fh = cfg.open_log_file(LOG_FILE)


def log(msg: str, level: str = "INFO"):
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"{ts} [{level}] {msg}"
    print(line, flush=True)
    if _log_fh:
        _log_fh.write(line + "\n")
        _log_fh.flush()


PLEX_REFRESH_ATTEMPTS = 4
PLEX_REFRESH_BACKOFF  = (5, 15, 30)   # seconds between attempts 1→2, 2→3, 3→4


def _plex_refresh() -> bool:
    """Trigger a full Plex Music-section scan. Reuses the config/section lookup
    already proven in beets_quality_upgrade. Returns True on a 2xx response.

    Retried with backoff: an import lands ~1GB of FLAC and Plex is usually
    mid-scan (FSEvent partial scan) plus analysing loudness when we call. Under
    that load PMS can briefly stop serving HTTP entirely and answer 401 to a
    perfectly valid token — that happened 2026-08-15 16:12:54 on the Light as a
    Feather import, the refresh was skipped, and Plex was left to notice the
    album on its own. It did, but only after publishing a 5-of-6-track album for
    44s. One retry would have closed that window, so don't give up on attempt 1.
    """
    try:
        from . import beets_quality_upgrade as bq
    except Exception as e:  # pragma: no cover - import guard
        log(f"[PLEX] could not import plex helpers: {e}", "WARN")
        return False

    pc = bq._plex_config()
    token = pc.get("token")
    if not token:
        log("[PLEX] no token in beets config — skipping refresh", "WARN")
        return False
    host, port, library = pc["host"], pc["port"], pc["library"]

    last = "unknown"
    for attempt in range(1, PLEX_REFRESH_ATTEMPTS + 1):
        try:
            section_id = bq._plex_section_id(host, port, token, library)
            if section_id is None:
                # Transient too: the section lookup is the call that 401s when
                # PMS is wedged, so treat it as retryable rather than terminal.
                raise RuntimeError(f"could not resolve section '{library}'")
            url = (f"http://{host}:{port}/library/sections/{section_id}"
                   f"/refresh?X-Plex-Token={token}")
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=10) as resp:
                status = resp.status
            if 200 <= status < 300:
                note = "" if attempt == 1 else f" (attempt {attempt})"
                log(f"[PLEX] refreshed section {section_id} ('{library}') — "
                    f"HTTP {status}{note}")
                return True
            last = f"HTTP {status}"
        except Exception as e:
            last = str(e)

        if attempt < PLEX_REFRESH_ATTEMPTS:
            delay = PLEX_REFRESH_BACKOFF[attempt - 1]
            log(f"[PLEX] refresh attempt {attempt}/{PLEX_REFRESH_ATTEMPTS} failed "
                f"({last}) — retrying in {delay}s", "WARN")
            time.sleep(delay)

    log(f"[PLEX] refresh failed after {PLEX_REFRESH_ATTEMPTS} attempts "
        f"({last}) — Plex may show this import incomplete until its own scan "
        f"catches up", "WARN")
    return False


def _ledger_poll() -> int:
    """Advance live slskd-ledger rows to terminal state (slskdq.poll). Best
    effort by design: in-library-at-admit is authoritative, so a missed poll
    can't cause a dup — an slskd API hiccup here must never fail the import
    run. Returns the number of transitions (0 on error)."""
    try:
        from . import slskdq
        changes = slskdq.poll(execute=True)
    except Exception as e:
        log(f"[LEDGER] poll failed (non-fatal): {e}", "WARN")
        return 0
    for rowid, identity_key, old, new in changes:
        log(f"[LEDGER] #{rowid} {old} -> {new}  {identity_key}")
    if not changes:
        log("[LEDGER] poll: no transitions")
    return len(changes)


def _busy_dirs():
    """Inbox folder names slskd may still be writing into (see module doc §2).
    Returns a set of lowercased basenames, or None when the transfers API is
    unreachable — the caller must then skip the sweep, not treat it as empty."""
    try:
        from . import slskdq
        return slskdq.busy_local_dirs()
    except Exception as e:
        log(f"[BUSY] could not determine active downloads: {e}", "WARN")
        return None


def _prune_empty_dirs(inbox: Path, min_age_min: int, busy=()) -> int:
    """Remove inbox subdirectories that contain NO files at all and have been
    settled at least min_age_min. A successful import moves an album's files out
    (beets move:yes) and leaves the now-empty source dir behind; without this it
    would re-PARK as 'no-audio-files' on every run (notification noise). Only
    truly empty trees are removed, so this can never lose audio. Dirs in `busy`
    (active downloads) are left alone — slskd may be about to move the first
    file in."""
    if not inbox.is_dir():
        return 0
    cutoff = time.time() - min_age_min * 60
    removed = 0
    for child in sorted(inbox.iterdir()):
        if not child.is_dir() or child.name.startswith((".", "_")):
            continue
        if child.name.lower() in busy:
            continue
        files = [p for p in child.rglob("*") if p.is_file()]
        if files:
            continue
        try:
            if child.stat().st_mtime > cutoff:
                continue  # too fresh — may be a dir slskd just created
        except OSError:
            continue
        try:
            import shutil
            shutil.rmtree(child)
            log(f"[CLEANUP] removed empty inbox dir: {child.name}")
            removed += 1
        except OSError as e:
            log(f"[CLEANUP] could not remove {child.name}: {e}", "WARN")
    return removed


def _audio_files(folder: Path) -> list[Path]:
    """Real audio under folder: skips macOS ._ sidecars and 0-byte files."""
    out = []
    for p in sorted(folder.rglob("*")):
        try:
            if (p.is_file() and p.suffix.lower() in identity.AUDIO_EXTS
                    and not p.name.startswith("._") and p.stat().st_size > 0):
                out.append(p)
        except OSError:
            continue
    return out


def _route_audiobooks(inbox: Path, min_age_min: int, busy=()) -> tuple[list[dict], set[str]]:
    """Move settled audiobook folders out of the inbox (module doc §2b).

    Same candidate rules as the gate: not busy, not _/.-prefixed, settled for
    min_age_min. Holds the reconcile writer lock so a manual reconcile can't
    grab a folder mid-move. Returns (routed, failed): `failed` are folder
    names the caller must --skip-dir so the music gate never imports a
    partially moved audiobook."""
    routed: list[dict] = []
    failed: set[str] = set()
    if not inbox.is_dir():
        return routed, failed
    try:
        with reconcile.writer_lock(execute=True):
            for folder_s in reconcile._list_candidate_dirs(str(inbox), busy):
                folder = Path(folder_s)
                if not reconcile._settled(folder_s, min_age_min):
                    continue
                files = _audio_files(folder)
                if not files:
                    continue
                try:
                    is_ab, why = audiobook.looks_like_audiobook(files)
                except Exception as e:
                    log(f"[AUDIOBOOK] detector failed on {folder.name}: {e} — "
                        f"leaving it to the music gate", "WARN")
                    continue
                if not is_ab:
                    continue
                try:
                    target = audiobook.route_audiobook(folder, files)
                except Exception as e:
                    log(f"[AUDIOBOOK] routing {folder.name} failed: {e} — "
                        f"skipped this run", "ERROR")
                    failed.add(folder.name.lower())
                    continue
                log(f"[AUDIOBOOK] {folder.name} -> {target} | {why}")
                routed.append({"folder": folder.name, "target": str(target), "reason": why})
                pipeline_db.push_notification(
                    "audiobook_routed", folder.name, target=str(target), reason=why,
                )
    except SystemExit:
        # writer lock held by a manual reconcile — try again next timer fire
        log("[AUDIOBOOK] reconcile lock busy — audiobook routing skipped this run", "WARN")
    return routed, failed


def _hold_wrong_albums(inbox: Path, run_id: str, min_age_min: int, busy=()) -> tuple[list[dict], set[str]]:
    """Park finished downloads whose folder is not the album that was requested,
    so a wrong pick waits for review instead of entering the library.

    Returns (held, failed): `failed` are folder names that should have been held
    but could not be moved; the caller must --skip-dir them."""
    held: list[dict] = []
    failed: set[str] = set()
    wanted: dict[str, list] = {}
    for row in pipeline_db.ledger_recent(1000):
        if row["source"] in ("telegram", "wishlist") and row["remote_dir"]:
            wanted.setdefault(slskdq._dirkey(row["remote_dir"]), []).append(row)
    if not inbox.is_dir():
        return held, failed
    try:
        with reconcile.writer_lock(execute=True):
            for folder_s in reconcile._list_candidate_dirs(str(inbox), busy):
                folder = Path(folder_s)
                rows = wanted.get(folder.name.lower())
                if not rows or not reconcile._settled(folder_s, min_age_min):
                    continue
                # Different requests can land in folders of the same name; hold
                # it only when it is wrong for every one of them.
                reasons = [recover.other_release(r["remote_dir"], r["artist"], r["album"]) for r in rows]
                if not all(reasons):
                    continue
                row, why = rows[0], reasons[0]
                dst = Path(str(cfg.SCRATCH_ROOT)) / "_parked" / run_id / folder.name
                try:
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    if dst.exists():
                        raise FileExistsError(str(dst))
                    folder.rename(dst)
                except OSError as e:
                    log(f"[WRONG-ALBUM] could not hold {folder.name}: {e} — skipped this run", "ERROR")
                    failed.add(folder.name.lower())
                    continue
                log(f"[WRONG-ALBUM] held '{folder.name}' for request '{row['artist']} - {row['album']}': {why}")
                held.append({"folder": folder.name, "artist": row["artist"], "album": row["album"],
                             "reason": f"not the album you asked for: {why}"})
    except SystemExit:
        # A manual reconcile holds the lock and may release it before the import
        # step, so leave requested folders alone until they can be checked.
        log("[WRONG-ALBUM] reconcile lock busy — requested folders wait for the next run", "WARN")
        failed.update(wanted)
    return held, failed


def _read_summary(run_id: str) -> dict:
    plan = Path(str(cfg.LOG_DIR)) / "reconcile" / run_id / "plan.json"
    try:
        return json.loads(plan.read_text(encoding="utf-8")).get("summary", {})
    except Exception as e:
        log(f"[WARN] could not read plan summary for {run_id}: {e}", "WARN")
        return {}


def _journal_records(run_id: str) -> list[dict]:
    path = Path(str(cfg.LOG_DIR)) / "reconcile" / run_id / "journal.jsonl"
    try:
        return [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]
    except (OSError, ValueError):
        return []


def _apply_outcomes(summ: dict, records: list[dict]) -> tuple[int, int]:
    """(landed, parked) counts of what happened, not what was planned. The gate
    parks every UPGRADE and any NEW that beets refuses, but the plan's counts were
    reported as imports, so 30 parked albums were announced as upgraded."""
    if records:
        return (sum(1 for r in records if r.get("op") == "NEW" and (
                    r.get("state") == "DONE"
                    or str(r.get("reason", "")).startswith("multi-album"))),
                sum(1 for r in records if r.get("op") == "PARK"))
    return int(summ.get("NEW", 0)), int(summ.get("PARK", 0)) + int(summ.get("UPGRADE", 0))


_UPGRADE_NOTE = "better copy of an album you already have; your copy was left alone"


def _plan_candidates(run_id: str) -> list[dict]:
    plan = Path(str(cfg.LOG_DIR)) / "reconcile" / run_id / "plan.json"
    if not plan.exists():
        # _read_summary already warned about the same missing file — the album
        # detail is a nice-to-have on top of the counts, so stay quiet here.
        return []
    try:
        data = json.loads(plan.read_text(encoding="utf-8"))
    except Exception as e:
        log(f"[WARN] could not read plan candidates for {run_id}: {e}", "WARN")
        return []
    return data.get("candidates", []) or []


def _read_parked(run_id: str) -> list[dict]:
    """Folder + reason for every album this run PARKED instead of importing.

    Without this a park-only run notified as a bare count, which on 2026-10-01
    read as a successful import of a 4-of-18-track Madoka OST fragment."""
    out: list[dict] = []
    late = {r.get("folder"): r.get("reason") for r in _journal_records(run_id)
            if r.get("op") == "PARK"}
    for entry in _plan_candidates(run_id):
        cand = entry.get("candidate", {}) or {}
        route = entry.get("route")
        if route == "UPGRADE":
            reason = _UPGRADE_NOTE
        elif route == "PARK":
            reason = entry.get("route_reason") or ""
        elif cand.get("path") in late:      # planned NEW, parked at import time
            reason = late[cand["path"]] or ""
        else:
            continue
        out.append({
            "folder": Path(str(cand.get("path", ""))).name,
            "reason": reason,
            "tracks": cand.get("n_audio_files"),
        })
    return out


def _read_landed(run_id: str) -> list[dict]:
    """Per-album detail for the albums this run actually put in the library.

    Reports both the inbox folder name (what was asked for) and the album tag
    beets filed it under. Those diverge on `asis` imports, where the uploader's
    tags win because autotag found no confident MB match — e.g. Maiden Voyage
    arriving tagged as the 'Blue Note 75' box set. Surfacing both means a
    mis-file is visible in the notification instead of being found weeks later.
    """
    out: list[dict] = []
    parked = {r.get("folder") for r in _journal_records(run_id) if r.get("op") == "PARK"}
    for entry in _plan_candidates(run_id):
        cand = entry.get("candidate", {}) or {}
        if entry.get("route") != "NEW" or cand.get("path") in parked:
            continue
        folder = Path(str(cand.get("path", ""))).name
        artist = (cand.get("scanned_albumartist") or "").strip()
        album  = (cand.get("scanned_album") or "").strip()
        out.append({
            "route":  entry.get("route"),
            "folder": folder,
            "artist": artist,
            "album":  album,
            "year":   cand.get("scanned_year"),
            "tracks": cand.get("n_audio_files"),
        })
    return out


def main(argv=None) -> int:
    setup_logging()
    min_age = cfg.RECONCILE_IMPORT_MIN_AGE_MIN
    run_id = "import-" + time.strftime("%Y%m%d-%H%M%S")

    log("===== reconcile-import start =====")
    log(f"inbox={cfg.INBOX_DIR} min_age_min={min_age} run_id={run_id}")

    _ledger_poll()

    busy = _busy_dirs()
    if busy is None:
        log("[BUSY] slskd transfers unknown — skipping this run's sweep "
            "(unknown ≠ empty; next timer fire retries)", "WARN")
        log("===== reconcile-import done (skipped) =====")
        return 0
    if busy:
        log(f"[BUSY] shielding {len(busy)} active download dir(s): {sorted(busy)}")

    pruned = _prune_empty_dirs(Path(str(cfg.INBOX_DIR)), min_age, busy)
    if pruned:
        log(f"[CLEANUP] pruned {pruned} empty inbox dir(s)")

    routed, route_failed = _route_audiobooks(Path(str(cfg.INBOX_DIR)), min_age, busy)
    if routed:
        log(f"[AUDIOBOOK] routed {len(routed)} audiobook(s) out of the music pipeline")

    wrong, hold_failed = _hold_wrong_albums(Path(str(cfg.INBOX_DIR)), run_id, min_age, busy)

    argv = ["--inbox", "--execute", "--min-age-min", str(min_age), "--run-id", run_id]
    for name in sorted(set(busy) | route_failed | hold_failed):
        # one token: folder names come from remote peers, and a name starting
        # with "-" passed as a separate token would be parsed as an option
        argv.append(f"--skip-dir={name}")
    try:
        rc = reconcile.main(argv)
    except Exception as e:
        # A real failure (locked DB, precondition, crash) — let the unit fail so
        # it's visible. Parks are NOT routed here; they come back as rc==4 below.
        log(f"[ERROR] reconcile raised: {e}", "ERROR")
        return 1

    summ = _read_summary(run_id)
    new, park = _apply_outcomes(summ, _journal_records(run_id))
    park += len(wrong)
    dup = int(summ.get("DUPLICATE", 0))
    log(f"[SUMMARY] NEW={new} DUPLICATE={dup} PARK={park} (reconcile rc={rc})")

    plex_ok = None
    if new:
        plex_ok = _plex_refresh()
        try:
            for row in wishlist_fulfillment.sync_exact_music():
                log(f"[WISHLIST] fulfilled #{row['id']} {row['artist']} - {row['album']}")
        except (OSError, sqlite3.Error) as exc:
            log(f"[WISHLIST] sync failed; daily check will retry: {exc}", "WARN")
    else:
        log("[PLEX] no library changes — refresh skipped")

    # Surface anything imported or needing review, but never fail the unit on a
    # park (a park is the gate doing its job, not an outage).
    if new or park:
        pipeline_db.push_notification(
            "reconcile_import", run_id,
            new=new, upgrade=0, duplicate=dup, park=park, run_id=run_id,
            albums=_read_landed(run_id), parked=_read_parked(run_id) + wrong,
            plex_ok=plex_ok,
        )

    log("===== reconcile-import done =====")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
