#!/usr/bin/env python3
"""
slskd-wishlist-check.py — Daily search for pending wishlist items.

For each pending wishlist entry:
  1. Check transfer and park outcomes before applying retry cooldowns.
  2. Skip if searched within 24h (search cooldown).
  3. Search slskd and queue the best matching result.
  4. Record attempt/queue timestamps; push notification on success.
"""

import argparse
import sys
import time
from pathlib import Path, PureWindowsPath

from . import config as cfg
from . import db as pipeline_db
from . import parks, recover
from . import slskdq
from . import wishlist_fulfillment

LOG_FILE     = cfg.WISHLIST_CHECK_LOG
SEARCH_COOLDOWN_H = 24
QUEUED_COOLDOWN_H = 336   # 14 days
MAX_PENDING_DL    = cfg.FILL_MAX_PENDING_DL

_log_fh = None


def _wildcard_query(artist: str, album: str) -> str:
    """Leading-wildcard the artist's longest word ('gorillaz' -> '*orillaz').
    Some very popular names return 0 responses as exact terms but match fully
    with the wildcard. '' when there is nothing worth wildcarding."""
    words = artist.split()
    if not words:
        return ''
    i = max(range(len(words)), key=lambda k: len(words[k]))
    if len(words[i]) < 4:
        return ''
    words[i] = '*' + words[i][1:]
    q = f"{' '.join(words)} {album}"
    return q[:60].rsplit(' ', 1)[0] if len(q) > 60 else q


def setup_logging():
    global _log_fh
    _log_fh = cfg.open_log_file(LOG_FILE)


def log(msg: str, level: str = 'INFO'):
    ts = time.strftime('%Y-%m-%d %H:%M:%S')
    line = f'{ts} [{level}] {msg}'
    print(line, flush=True)
    if _log_fh:
        _log_fh.write(line + '\n')
        _log_fh.flush()



def _parked_attempts():
    indexed = {}
    for park in parks.collect_parks():
        try:
            run_at = time.mktime(time.strptime(park["run_id"], "import-%Y%m%d-%H%M%S"))
        except ValueError:
            continue
        indexed.setdefault(park["name"].casefold(), []).append((run_at, park["reason"]))
    return indexed


def _retry_policy(item, attempt, parked, now):
    last_queued = item["last_queued"] or 0
    if attempt and attempt["queued_at"] >= max(last_queued, item["added_at"]):
        state = attempt["state"]
        if state in pipeline_db.LEDGER_LIVE_STATES:
            return "wait", state

        if (item.get("kind") or "music") == "music" and recover.other_release(
                attempt["remote_dir"] or "", item["artist"], item["album"]):
            return "incomplete", "last download was a different album"   # look elsewhere

        folder = PureWindowsPath(attempt["remote_dir"] or "").name.casefold()
        reasons = [reason for run_at, reason in parked.get(folder, ())
                   if run_at >= attempt["queued_at"]]
        if reasons:
            for reason in reasons:
                if not reason.startswith("PARK: orphan-fragment (incomplete"):
                    return "review", reason or "parked; reason unavailable"
            return "incomplete", reasons[0]
        if state in {"failed", "expired", "cancelled"}:
            return "retry", state

    if last_queued and now - last_queued < QUEUED_COOLDOWN_H * 3600:
        return "wait", "awaiting import or transfer outcome"
    return "search", ""


def _pick_folder(responses, artist, album, profile, attempt, action):
    options = dict(artist=artist, album=album, profile=profile)
    if action in {"retry", "incomplete"}:
        peer = (attempt["username"] or "").casefold()
        others = [r for r in responses if r.get("username", "").casefold() != peer]
        best = recover.find_best_folder(others, **options)
        if best is not None:
            return best
        if action == "incomplete":
            old_dir = PureWindowsPath(attempt["remote_dir"] or "")
            responses = [
                {**r, "files": [f for f in r.get("files", [])
                                if PureWindowsPath(f.get("filename", "")).parent != old_dir]}
                if r.get("username", "").casefold() == peer else r
                for r in responses
            ]
    return recover.find_best_folder(responses, **options)


def _pick_usable(responses, artist, album, profile, attempt, action, wid):
    """Best folder that really is the requested release, expanded to its full
    listing. Folders that turn out to be dumps are dropped and the next tried."""
    for _ in range(5):
        best = _pick_folder(responses, artist, album, profile, attempt, action)
        if best is None:
            return None
        best = recover.expand_folder(best)
        problem = recover.folder_problem(best, artist, album, profile)
        if not problem:
            return best
        log(f'[NOT-THE-ALBUM] #{wid} {best.username}:{best.directory} — {problem}')
        bad = PureWindowsPath(best.directory)
        responses = [
            {**r, "files": [f for f in r.get("files", [])
                            if PureWindowsPath(f.get("filename", "")).parent != bad]}
            if r.get("username") == best.username else r
            for r in responses
        ]
    return None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--status", action="store_true",
                        help="Show retry decisions without searching or queueing.")
    args = parser.parse_args(argv)
    if not args.status:
        setup_logging()
        pipeline_db.init_db()
        log('===== slskd-wishlist-check start =====')
        for row in wishlist_fulfillment.sync_exact_music():
            log(f"[FULFILLED] #{row['id']} {row['artist']} - {row['album']}")

    pending = pipeline_db.get_wishlist_pending()
    items = [row for row in pending if row["added_by"] in pipeline_db.USER_ORIGINS]
    if len(items) != len(pending):
        log(f"[NOT-REQUESTED] ignoring {len(pending) - len(items)} row(s) no person added")

    if not items:
        log('Wishlist is empty — nothing to do')
        return 0

    log(f'Found {len(items)} pending wishlist item(s)')

    attempts = pipeline_db.wishlist_ledger_attempts()
    parked = _parked_attempts()
    now = time.time()
    searched = queued_count = skipped_cooldown = no_results = errors = 0

    for item in items:
        wid          = item['id']
        artist       = item['artist']
        album        = item['album']
        last_attempt = item['last_attempt'] or 0
        kind         = item.get('kind') or 'music'
        profile      = recover.AUDIOBOOK if kind == 'audiobook' else recover.MUSIC

        attempt = attempts.get((artist, album))
        action, reason = _retry_policy(item, attempt, parked, now)
        n_downloads = pipeline_db.wishlist_download_count(artist, album, item['added_at'])
        if action not in {"wait", "review"} and n_downloads >= cfg.WISHLIST_MAX_DOWNLOADS:
            action, reason = "gave-up", f"downloaded {n_downloads} times without a usable copy"
        search_cooling = last_attempt and now - last_attempt < SEARCH_COOLDOWN_H * 3600
        if args.status:
            label = "cooldown" if search_cooling and action not in {"wait", "review", "gave-up"} else action
            print(f'[{label.upper()}] #{wid} {artist} - {album} | {reason}')
            continue
        if action == "gave-up" and not (item['note'] or '').startswith('gave-up'):
            pipeline_db.set_wishlist_note(wid, f'gave-up: {reason}')
            pipeline_db.push_notification('wishlist_gave_up', album, artist=artist,
                                          wid=wid, reason=reason)
        if action in {"wait", "review", "gave-up"}:
            log(f'[{action.upper()}] #{wid} "{artist} - {album}" | {reason}')
            skipped_cooldown += 1
            continue

        if search_cooling:
            elapsed_h = (now - last_attempt) / 3600
            log(f'[COOLDOWN] #{wid} "{artist} - {album}" last tried {elapsed_h:.0f}h ago')
            skipped_cooldown += 1
            continue

        pending = recover.pending_download_count()
        if pending >= MAX_PENDING_DL:
            log(f'[BUSY] queue has {pending} pending, skipping #{wid}')
            continue

        # Don't spend a search on a request the gate would hold anyway.
        held = slskdq.review_reason(artist, album) if kind == 'music' else None
        if held:
            log(f'[REVIEW] #{wid} "{artist} - {album}" | {held}')
            skipped_cooldown += 1
            continue

        query = f'{artist} {album}' if artist else album
        if len(query) > 60:
            query = query[:60].rsplit(' ', 1)[0]

        if action in {"retry", "incomplete"}:
            log(f'[RETRY] #{wid} "{artist} - {album}" | {reason}')
        log(f'[SEARCH] #{wid} "{artist} - {album}" | query="{query}"')
        searched += 1

        try:
            responses = recover.slskd_search(query)
        except Exception as e:
            log(f'[ERROR] search failed for #{wid}: {e}', 'ERROR')
            errors += 1
            pipeline_db.update_wishlist_attempt(wid, now)
            continue

        if not responses:
            wc_query = _wildcard_query(artist, album)
            if wc_query:
                log(f'[WILDCARD] #{wid} query="{wc_query}"')
                try:
                    responses = recover.slskd_search(wc_query)
                except Exception as e:
                    log(f'[ERROR] wildcard search failed for #{wid}: {e}', 'ERROR')
                    responses = None

        if not responses:
            prefix = recover.title_prefix_album(album)
            if prefix:
                pq = f'{artist} {prefix}' if artist else prefix
                pq = pq[:60].rsplit(' ', 1)[0] if len(pq) > 60 else pq
                log(f'[TITLE-PREFIX] #{wid} query="{pq}"')
                try:
                    responses = recover.slskd_search(pq)
                except Exception as e:
                    log(f'[ERROR] title-prefix search failed for #{wid}: {e}', 'ERROR')
                    responses = None

        if not responses:
            log(f'[NO-RESULTS] #{wid} "{artist} - {album}"')
            no_results += 1
            pipeline_db.update_wishlist_attempt(wid, now)
            continue

        best = _pick_usable(responses, artist, album, profile, attempt, action, wid)
        if best is None:
            log(f'[NO-QUALITY] #{wid} "{artist} - {album}" — no results passed quality filters ({profile.name})')
            no_results += 1
            pipeline_db.update_wishlist_attempt(wid, now)
            continue

        # Phase-6 gate: route through the slskd in-flight ledger. The post
        # callable performs the actual POST only when the gate admits; a refusal
        # (already owned / in flight / cooling / capacity) is not an error.
        queued_at = time.time()
        d = slskdq.enqueue(artist, album, source='wishlist',
                           post=lambda: recover.queue_download(best),
                           username=best.username, remote_dir=best.directory,
                           file_count=best.file_count, max_files=profile.max_files)
        if d.admitted:
            speed_mb = best.upload_speed / 1_000_000
            queued_count += 1
            log(
                f'[QUEUED] #{wid} "{artist} - {album}" | '
                f'user={best.username} fmt={best.fmt} files={best.file_count} '
                f'score={best.score} {speed_mb:.1f}MB/s'
            )
            pipeline_db.update_wishlist_attempt(wid, queued_at, last_queued=queued_at)
            pipeline_db.push_notification(
                'wishlist_queued', album,
                artist=artist, wid=wid,
                user=best.username, fmt=best.fmt.upper(),
                files=best.file_count, score=best.score,
                speed_mb=round(speed_mb, 1),
            )
        elif d.state == slskdq.POST_FAILED:
            errors += 1
            log(f'[QUEUE-FAIL] #{wid} "{artist} - {album}"', 'WARN')
            pipeline_db.update_wishlist_attempt(wid, now)
        else:
            log(f'[LEDGER] skip #{wid} "{artist} - {album}" — {d.reason}')
            pipeline_db.update_wishlist_attempt(wid, now)

        time.sleep(12)

    log(
        f'[SUMMARY] total={len(items)} searched={searched} queued={queued_count} '
        f'no_results={no_results} cooldown={skipped_cooldown} errors={errors}'
    )
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
