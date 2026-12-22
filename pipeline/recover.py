#!/usr/bin/env python3
"""
slskd-recover.py — Batch re-download lost albums via slskd REST API.

Reads LOST_ALBUMS.md, checks the beets library, searches slskd for each
missing album, scores results by quality and upload speed, and queues the
best match. Runs continuously with rate limiting. Resumes after interruption.

Usage:
  slskd-recover.py [--dry-run] [--reset] [--stats] [--report]

  --dry-run   Search and score but don't queue any downloads
  --reset     Clear progress file and start from scratch
  --stats     Print progress summary and exit
  --report    Write not_found/no_quality albums to /var/log/slskd-recover-missing.md and exit
"""

import json
import os
import re
import sqlite3
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, replace
from pathlib import PureWindowsPath
from typing import Optional

from . import config as cfg
from . import db as pipeline_db
from . import slskdq

# ── Configuration ─────────────────────────────────────────────────────────────

SLSKD_URL        = cfg.SLSKD_URL
LOST_ALBUMS_FILE = cfg.LOST_ALBUMS_FILE
BEETS_DB         = cfg.BEETS_DB
LOG_FILE         = str(cfg.RECOVER_LOG)
PROGRESS_FILE    = str(cfg.RECOVER_PROGRESS_FILE)

MIN_UPLOAD_SPEED = cfg.MIN_UPLOAD_SPEED   # bytes/s  — 2 MB/s floor
MAX_PENDING_DL   = cfg.MAX_PENDING_DL     # pause queueing above this many active transfers
SEARCH_DELAY     = cfg.SEARCH_DELAY       # seconds between searches (be a good citizen)
POLL_INTERVAL    = cfg.POLL_INTERVAL      # seconds between result-poll attempts
SEARCH_TIMEOUT   = cfg.SEARCH_TIMEOUT     # seconds before giving up on a search
QUEUE_POLL_WAIT  = cfg.QUEUE_POLL_WAIT    # seconds to wait when download queue is full

# Format priority scores. Anything scoring <= 0 is rejected outright.
# MP3 score is conditional on bitrate check (size/length).
FORMAT_SCORES = {
    "flac":  500,
    "wav":   450,
    "aiff":  450,
    "aif":   450,
    "ape":   420,
    "wv":    420,
    "alac":  420,
    "opus":  300,
    "mp3":   200,
    # everything else → not in dict → rejected
}

LOSSLESS_MIN_SCORE = 400   # formats at or above this are lossless
MP3_MIN_KBPS       = 310   # reject MP3 below this average bitrate

# Bit-depth and sample-rate bonuses applied to lossless files
DEPTH_BONUS = {16: 0, 24: 30, 32: 30}
RATE_BONUS  = {44100: 0, 48000: 10, 88200: 20, 96000: 25, 192000: 25}


# ── Quality profiles ─────────────────────────────────────────────────────────
# Different content types tolerate different thresholds. Music is the default
# (lossless-preferring, 310 kbps MP3 floor); audiobooks are commonly 32-96 kbps
# mp3/m4a/m4b from slow peers, so the floor needs to drop dramatically.

@dataclass(frozen=True)
class QualityProfile:
    name:             str
    min_upload_speed: int             # bytes/s
    mp3_min_kbps:     int
    format_scores:    dict[str, int]  # full ext → base-score override
    max_files:        int = 200       # more than this in one folder is not a release


MUSIC = QualityProfile(
    name='music',
    min_upload_speed=MIN_UPLOAD_SPEED,
    mp3_min_kbps=MP3_MIN_KBPS,
    format_scores=FORMAT_SCORES,
)

AUDIOBOOK = QualityProfile(
    name='audiobook',
    min_upload_speed=500_000,   # 0.5 MB/s — many audiobook peers are slow
    max_files=1000,             # chapter-split books run to hundreds of files
    mp3_min_kbps=24,            # 32/48/64 kbps mono is normal
    format_scores={
        # Same lossless tiers as MUSIC so a rare FLAC rip still wins, but
        # add m4a/m4b/aac at mp3-equivalent base score — these are the
        # dominant audiobook container formats.
        'flac': 500, 'wav': 450, 'aiff': 450, 'aif': 450,
        'ape': 420, 'wv': 420, 'alac': 420,
        'opus': 300,
        'mp3': 200, 'm4a': 200, 'm4b': 200, 'aac': 200,
    },
)


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class FolderResult:
    username:     str
    directory:    str
    files:        list    # raw file dicts from slskd API
    fmt:          str     # dominant format extension
    score:        int     # composite quality+speed score
    upload_speed: int     # bytes/s
    file_count:   int
    search_hits:  int = 0  # files that matched the search, when expanded past them


# ── Logging ───────────────────────────────────────────────────────────────────

_log_fh = None

def log(msg: str, level: str = "INFO"):
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"{timestamp} [{level}] {msg}"
    print(line, flush=True)
    if _log_fh:
        _log_fh.write(line + "\n")
        _log_fh.flush()

def setup_logging():
    global _log_fh
    _log_fh = cfg.open_log_file(LOG_FILE)


# ── HTTP helpers ──────────────────────────────────────────────────────────────

def api_get(path: str):
    req = urllib.request.Request(SLSKD_URL + path, headers=pipeline_db.slskd_headers())
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())

def api_post(path: str, body, timeout: float = 10):
    data = json.dumps(body).encode()
    req = urllib.request.Request(
        SLSKD_URL + path, data=data, method="POST",
        headers=pipeline_db.slskd_headers({"Content-Type": "application/json"}),
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read()
            return json.loads(text) if text else None
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code} on POST {path}: {e.read().decode(errors='replace')}") from e

def api_delete(path: str):
    req = urllib.request.Request(
        SLSKD_URL + path, method="DELETE", headers=pipeline_db.slskd_headers(),
    )
    try:
        urllib.request.urlopen(req, timeout=10).close()
    except Exception:
        pass


# ── LOST_ALBUMS.md parser ─────────────────────────────────────────────────────

# Quality/format tags to strip from folder-name headers
_FORMAT_TAG_RE = re.compile(
    r'\s*[-–]\s*(WEB|FLAC|MP3|320|Lossless|Hi[- ]?Res|24[- ]?bit|CD|SACD|Vinyl'
    r'|Remaster(?:ed)?|Expanded|Bonus|Limited|Deluxe)\S*$',
    re.IGNORECASE,
)
_BRACKET_TAG_RE = re.compile(
    r'\s*[\[\(](WEB|FLAC|MP3|320|Lossless|Hi[- ]?Res|24[- ]?bit|CD|SACD|Vinyl'
    r'|Remaster(?:ed)?|Expanded|Bonus|Limited|Deluxe)[^\]\)]*[\]\)]$',
    re.IGNORECASE,
)

def _clean_header(s: str) -> str:
    """Strip trailing format/quality noise from a folder-name header."""
    s = _FORMAT_TAG_RE.sub("", s).strip()
    s = _BRACKET_TAG_RE.sub("", s).strip()
    return s

def _split_artist_album(header: str) -> tuple[str, str]:
    """
    Try to split 'Artist - Album' into (artist, album).
    Returns ('', header) when artist can't be determined.
    """
    header = _clean_header(header)
    if " - " in header:
        artist, album = header.split(" - ", 1)
        artist, album = artist.strip(), album.strip()
        # Bare year prefix → treat whole string as album
        if re.fullmatch(r"\d{4}", artist):
            return ("", header)
        return (artist, album)
    return ("", header)

def parse_lost_albums(filepath: str) -> list[tuple[str, str]]:
    """
    Parse LOST_ALBUMS.md → deduplicated list of (artist, album) tuples.
    artist is '' for entries where it could not be determined.
    """
    albums: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    current_artist: Optional[str] = None
    in_section = False

    if not os.path.isfile(filepath):
        return albums

    with open(filepath, encoding="utf-8") as fh:
        for line in fh:
            line = line.rstrip()

            if line.startswith("## Albums by Artist"):
                in_section = True
                continue
            if not in_section:
                continue

            # Header line: **Name** (N album(s))
            m = re.match(r"^\*\*(.+?)\*\*\s*\(\d+ albums?\)", line)
            if m:
                current_artist = m.group(1).strip()
                continue

            # Album entry: "  - Name"
            m = re.match(r"^  - (.+)$", line)
            if m and current_artist is not None:
                entry = m.group(1).strip()
                if entry == "(root folder - no album structure)":
                    artist, album = _split_artist_album(current_artist)
                else:
                    artist = current_artist
                    album  = _clean_header(entry)

                artist = artist.strip()
                album  = album.strip()
                if not album:
                    continue

                key = (artist.lower(), album.lower())
                if key not in seen:
                    seen.add(key)
                    albums.append((artist, album))

    return albums


# ── Beets library check via SQLite ────────────────────────────────────────────

def _beets_paths(artist: str, album: str) -> list[str]:
    """Query beets library.db for tracks matching artist+album."""
    try:
        conn = sqlite3.connect(BEETS_DB, timeout=10)
        conds, params = [], []
        if artist:
            conds.append("(LOWER(albumartist) LIKE ? OR LOWER(artist) LIKE ?)")
            params += [f"%{artist.lower()}%", f"%{artist.lower()}%"]
        if album:
            conds.append("LOWER(album) LIKE ?")
            params.append(f"%{album.lower()}%")
        where = " AND ".join(conds) if conds else "1=1"
        rows = conn.execute(f"SELECT path FROM items WHERE {where}", params).fetchall()
        conn.close()
        result = []
        for (p,) in rows:
            if isinstance(p, bytes):
                p = p.decode("utf-8", errors="replace")
            result.append(p)
        return result
    except Exception:
        return []

LIBRARY_ROOT = str(cfg.LIBRARY_ROOT)
AUDIO_EXTS   = {".flac", ".mp3", ".opus", ".wav", ".aiff", ".aif", ".ape", ".wv", ".m4a", ".ogg"}

def _fs_track_count(artist: str, album: str) -> int:
    """
    Scan the library filesystem for a matching Artist/Album folder.
    Uses fuzzy substring matching on directory names so minor naming
    differences don't cause false misses.
    Returns the number of audio files found, or 0 if no folder matched.
    """
    if not os.path.isdir(LIBRARY_ROOT):
        return 0

    artist_l = artist.lower().strip() if artist else ""
    album_l  = album.lower().strip()

    for artist_dir in os.scandir(LIBRARY_ROOT):
        if not artist_dir.is_dir():
            continue
        # Artist match: either no artist known, or dirname contains artist name
        if artist_l and artist_l not in artist_dir.name.lower():
            continue
        for album_dir in os.scandir(artist_dir.path):
            if not album_dir.is_dir():
                continue
            # Album match: dirname contains album name (ignoring year/extra tags)
            dir_clean = re.sub(r"\s*[\(\[].*?[\)\]]", "", album_dir.name).strip().lower()
            if album_l not in album_dir.name.lower() and album_l not in dir_clean:
                continue
            # Count audio files inside
            count = sum(
                1 for f in os.scandir(album_dir.path)
                if f.is_file() and os.path.splitext(f.name)[1].lower() in AUDIO_EXTS
            )
            if count > 0:
                return count
    return 0

def count_existing_tracks(artist: str, album: str) -> int:
    """
    Return track count from beets DB (files confirmed on disk) OR filesystem scan,
    whichever is higher. Filesystem scan catches albums not yet imported into beets.
    """
    beets_count = sum(1 for p in _beets_paths(artist, album) if os.path.exists(p))
    fs_count    = _fs_track_count(artist, album)
    return max(beets_count, fs_count)


# ── slskd search ──────────────────────────────────────────────────────────────

_QUERY_STRIP_RE = re.compile(r"[',&\"\(\)\[\]\{\}/\\]+")

def _sanitize_query(query: str) -> str:
    """slskd's EF Core layer raises optimistic-concurrency errors on queries
    containing apostrophes, commas, and similar punctuation, returning 0
    responses for searches that would otherwise succeed. Strip them before
    sending."""
    cleaned = _QUERY_STRIP_RE.sub(" ", query)
    return re.sub(r"\s+", " ", cleaned).strip()


def slskd_search(query: str) -> Optional[list]:
    """
    Submit a search and poll until complete (or timeout).
    Returns list of response objects, or None on API error.
    """
    query = _sanitize_query(query)
    try:
        result = api_post("/api/v0/searches", {
            "searchText":               query,
            "fileLimit":                10000,
            "filterResponses":          True,
            "minimumResponseFileCount": 1,
        })
    except Exception as e:
        log(f"Search creation failed: {e}", "WARN")
        return None

    search_id = result.get("id")
    if not search_id:
        return None

    deadline = time.monotonic() + SEARCH_TIMEOUT
    while time.monotonic() < deadline:
        time.sleep(POLL_INTERVAL)
        try:
            data = api_get(f"/api/v0/searches/{search_id}?includeResponses=true")
        except Exception:
            continue
        if data.get("isComplete"):
            responses = data.get("responses") or []
            # slskd has a race between marking a search Complete (state=
            # Completed,TimedOut at ~40s) and populating its detail-endpoint
            # response cache. If the search is complete-but-empty here, fall
            # through to the /responses endpoint which is the source of truth.
            if responses:
                api_delete(f"/api/v0/searches/{search_id}")
                return responses
            break

    # Either the helper deadline elapsed before slskd marked the search
    # complete, or slskd marked it complete with the detail-endpoint cache
    # still empty (race above). The per-search /responses endpoint returns
    # whatever's arrived so far regardless of state.
    try:
        responses = api_get(f"/api/v0/searches/{search_id}/responses")
        api_delete(f"/api/v0/searches/{search_id}")
        return responses if isinstance(responses, list) else []
    except Exception:
        return []


# ── Quality scoring ───────────────────────────────────────────────────────────

def _ext(filename: str) -> str:
    return PureWindowsPath(filename).suffix.lstrip(".").lower()

def _file_score(f: dict, profile: QualityProfile = MUSIC) -> int:
    """Score a single file. Returns -1 if the file should be rejected."""
    ext  = _ext(f.get("filename", ""))
    base = profile.format_scores.get(ext, -1)
    if base <= 0:
        return -1

    # mp3-family: verify bitrate from size / length when length is available.
    # For m4a/m4b/aac (audiobook profile) slskd often omits length; in that
    # case accept the file at its base score and let the folder score sort it.
    if ext in ("mp3", "m4a", "m4b", "aac"):
        size, length = f.get("size", 0), f.get("length", 0)
        if length > 0:
            kbps = size * 8 / length / 1000
            if kbps < profile.mp3_min_kbps:
                return -1
        elif ext == "mp3":
            # mp3 with unknown length under MUSIC profile is suspicious.
            if profile is MUSIC:
                return -1
        return base

    # Lossless: add depth and sample-rate bonus
    if base >= LOSSLESS_MIN_SCORE:
        depth   = f.get("bitDepth") or 16
        rate    = f.get("sampleRate") or 44100
        d_bonus = DEPTH_BONUS.get(depth, 0)
        # Snap to nearest known rate
        closest = min(RATE_BONUS, key=lambda r: abs(r - rate))
        r_bonus = RATE_BONUS[closest]
        return base + d_bonus + r_bonus

    return base

_TOKEN_SPLIT_RE = re.compile(r"[\s\-_\.\(\)\[\]\{\}/\\,&'\"]+")
# Tokens that show up in folder names but shouldn't help match the query.
_TOKEN_STOPWORDS = {
    "", "the", "a", "an", "and", "of", "&",
    "flac", "mp3", "wav", "aac", "ogg", "opus", "alac", "ape", "wv",
    "web", "cd", "lp", "ep", "single", "vinyl", "remaster", "remastered",
    "lossless", "hires", "hi", "res", "kbps", "khz", "bit",
    "deluxe", "expanded", "edition", "limited", "anniversary",
    "music", "share", "shared", "albums", "discography",
}

def _tokens(s: str, keep_numbers: bool = False) -> set[str]:
    """Lower-cased word tokens. All-digit tokens (years, track numbers) are
    dropped unless `keep_numbers`, which keeps 1-2 digit ones: those are part
    of a title ('Drag-on Dragoon 3', 'Vol. 2') and tell sequels apart."""
    return {
        t for t in (_TOKEN_SPLIT_RE.split(s.lower()))
        if t and t not in _TOKEN_STOPWORDS
        and not (t.isdigit() and not (keep_numbers and len(t) <= 2))
    }

_CJK_RE = re.compile(r"[\u3040-\u30ff\u3400-\u9fff\uf900-\ufaff\uac00-\ud7af]")
_TITLE_QUOTE_RE = re.compile(r"[「『（【《〈“]")


def title_prefix_album(album: str) -> str:
    """CJK album title cut off before its first quote bracket, or '' when the
    fallback doesn't apply. Soulseek matches unspaced Japanese titles
    verbatim, and a tail like '『歌』おうとする思考。' returns 0 responses even
    when the album is shared: on 2026-11-05 'té - それは、鳴り響く世界から
    現実的な音を『歌』おうとする思考。' found nothing, while the same title
    cut before '『' found 10 peers."""
    if not _CJK_RE.search(album):
        return ""
    m = _TITLE_QUOTE_RE.search(album)
    if not m:
        return ""
    prefix = album[:m.start()].strip()
    return prefix if len(prefix) >= 4 else ""


def _folder_match_bonus(folder_dir: str, album_tokens: set[str], artist_tokens: set[str]) -> int:
    """Boost folders whose immediate-parent directory name overlaps with the
    album (heavily) and artist (lightly) tokens. The parent dir (NOT the full
    share path) is what we'd be downloading INTO — the right discriminator,
    because a peer with an artist-organized share has every album under
    .../Artist/ and only the matching album folder is what we want.

    Weights:
      +50 per album token in folder name (e.g. {optimist} hit → +50)
      +30 bonus when ALL album tokens are present (avoids partial-match ties)
      +15 per artist token in folder name (helps disambiguate, doesn't beat
          an album-name mismatch — a 1-file `Cory Wong/Live in Amsterdam (2020)/`
          folder must NOT outscore a multi-file `The Optimist (2019)/` folder)
    """
    if not album_tokens and not artist_tokens:
        return 0
    name_tokens = _tokens(PureWindowsPath(folder_dir).name, keep_numbers=True)
    bonus = 0
    if album_tokens:
        album_overlap = len(album_tokens & name_tokens)
        bonus += album_overlap * 50
        if album_overlap == len(album_tokens):
            bonus += 30   # full-album-match jackpot
    if artist_tokens:
        bonus += len(artist_tokens & name_tokens) * 15
    return bonus


# Artist-credit separators (case-insensitive, whitespace-flanked) used to
# split folder names like "Chic & Sister Sledge - Greatest Hits" into the
# segments belonging to each artist. Requires whitespace on both sides so we
# don't tokenize on "&" inside an album title like "Salt&Pepper".
#
# Deliberately excludes 'and' and 'with' — too many legitimate album titles
# use them ("Now and Then", "Songs to Sing with My Mother") and would be
# falsely split. '&' alone covers the vast majority of real collab/VA cases.
_ARTIST_CREDIT_SEPS_RE = re.compile(
    r'\s+(?:&|feat\.?|featuring|vs\.?|presents)\s+',
    re.IGNORECASE,
)


# Folder-name markers that indicate a Various-Artists compilation: VA-, V.A.,
# "Various Artists", "Compilation" as a tagged word. Word boundaries on both
# sides so we don't fire on band names containing these substrings.
_VA_MARKER_RE = re.compile(
    r'(?:^|[\s\-_\(\[])(?:v\.?a\.?|various\s*artists?|compilation)(?=[\s\-_\)\]]|$)',
    re.IGNORECASE,
)


def _va_marker_penalty(folder_dir: str, artist_tokens: set[str]) -> int:
    """If the folder name carries a VA-compilation marker (`VA-`, `V.A.`,
    `Various Artists`, `Compilation`) but the user typed a specific artist,
    penalize -80. Skip when the user actually requested VA content."""
    if not artist_tokens:
        return 0
    # User explicitly asked for VA content -> no penalty.
    if artist_tokens & {'various', 'artists', 'va', 'compilation'}:
        return 0
    name = PureWindowsPath(folder_dir).name
    if _VA_MARKER_RE.search(name):
        return -80
    return 0


def _unrequested_artist_penalty(folder_dir: str,
                                 album_tokens: set[str],
                                 artist_tokens: set[str]) -> int:
    """Detect folders whose name lists *additional* artists the query didn't
    ask for — VA compilations and unrelated collabs (the "Chic & Sister Sledge
    Greatest Hits" failure mode). Returns a negative score adjustment.

    Mechanism: split the folder name on artist-credit separators (`&`, `and`,
    `feat`, `featuring`, `with`, `vs`, `presents`). For each post-separator
    segment, check whether its tokens overlap *anything* in the query
    (artist OR album). A segment with ZERO query overlap is presumed to be
    an unrequested artist → penalize -60.

    Carefully *does not* fire for legitimate duo credits like 'Marvin Gaye &
    Tammi Terrell - United' (after MB expansion the duo's tokens are in
    artist_tokens, so each segment overlaps) or 'Earth, Wind & Fire - I Am'
    (the post-'&' segment 'Fire - I Am' has 'fire' in artist_tokens).
    """
    query_tokens = (album_tokens or set()) | (artist_tokens or set())
    if not query_tokens:
        return 0
    name = PureWindowsPath(folder_dir).name
    segments = _ARTIST_CREDIT_SEPS_RE.split(name)
    if len(segments) < 2:
        return 0
    penalty = 0
    # Skip segment 0 — it's the lead artist position, expected to match.
    for seg in segments[1:]:
        seg_tokens = _tokens(seg)
        if seg_tokens and not (seg_tokens & query_tokens):
            penalty -= 60
    return penalty

_DISC_LEAF_RE = re.compile(r'^(?:disc|cd|disk|disque)[\s_\-]*0*\d+$', re.IGNORECASE)


def _disc_leaf_penalty(folder_dir: str) -> int:
    """A 'CD 2' folder is one part of a release and downloading it yields a
    fragment, so prefer any peer that keeps the whole album in one folder."""
    return -120 if _DISC_LEAF_RE.match(PureWindowsPath(folder_dir).name.strip()) else 0


def _score_folder(audio_files: list, upload_speed: int,
                  album_tokens: set[str] | None = None,
                  artist_tokens: set[str] | None = None,
                  profile: QualityProfile = MUSIC) -> int:
    """
    Score a folder of audio files. Returns -1 if it fails minimum requirements.
    Uses the weakest file's score as the base (no mixed-quality folders).
    When `album_tokens` / `artist_tokens` are provided, also adds a folder-name
    match bonus — crucial for picking the right album when slskd returns
    spurious hits from unrelated folders in the same peer's share tree.
    """
    if upload_speed < profile.min_upload_speed or not audio_files:
        return -1

    file_scores = [_file_score(f, profile) for f in audio_files]
    valid        = [s for s in file_scores if s >= 0]
    if not valid:
        return -1

    base         = min(valid)                              # weakest link
    speed_bonus  = min(int(upload_speed / max(profile.min_upload_speed, 1) * 5), 50)  # up to +50
    count_bonus  = min(len(audio_files) * 2, 40)           # up to +40

    name_bonus = 0
    if album_tokens or artist_tokens:
        folder_dir = str(PureWindowsPath(audio_files[0].get("filename", "")).parent)
        name_bonus = _folder_match_bonus(folder_dir, album_tokens or set(), artist_tokens or set())
        name_bonus += _unrequested_artist_penalty(folder_dir, album_tokens or set(), artist_tokens or set())
        name_bonus += _va_marker_penalty(folder_dir, artist_tokens or set())
        name_bonus += _disc_leaf_penalty(folder_dir)

    return base + speed_bonus + count_bonus + name_bonus


# Bigger folders than this are likely a peer's collection, not a fuller copy.
_FULL_COPY_MAX = 40


def _fragments_last(results: list, album_tokens: set[str], artist_tokens: set[str]) -> list:
    """Best score first, except that a folder holding a third or less of what an
    equally well-named folder offers goes after all the others. Speed and format
    outscored completeness, so on 2026-12-22 one FLAC track beat all eight."""
    def name(r):
        return _folder_match_bonus(r.directory, album_tokens, artist_tokens)

    named = [(name(r), r.file_count) for r in results if r.file_count <= _FULL_COPY_MAX]

    def is_fragment(r):
        mine = name(r)
        return any(r.file_count * 3 <= n for bonus, n in named if bonus >= mine)

    return sorted(results, key=lambda r: (is_fragment(r), -r.score))


def _split_query(query: str, artist: str, album: str) -> tuple[set[str], set[str]]:
    """Resolve (album_tokens, artist_tokens) from any combination of inputs.
    Callers can pass structured artist+album, OR a raw "artist album" /
    "artist - album" query string and we'll try to split it."""
    if album or artist:
        return _tokens(album, keep_numbers=True), _tokens(artist)
    if not query:
        return set(), set()
    # Fallback: try the "artist - album" convention
    if " - " in query:
        a, _, b = query.partition(" - ")
        return _tokens(b, keep_numbers=True), _tokens(a)
    # No structure — treat whole thing as album tokens (better to over-weight
    # than to mis-attribute)
    return _tokens(query, keep_numbers=True), set()

def find_best_folder(responses: list, query: str = "",
                      artist: str = "", album: str = "",
                      profile: QualityProfile = MUSIC) -> Optional[FolderResult]:
    """Pick the highest-scoring (username, directory) folder from all responses.
    Pass `artist` + `album` (preferred) or `query` to enable folder-name match
    scoring — required to avoid picking a 1-file match from an unrelated album
    when the peer also shares the requested album. See _folder_match_bonus().
    Pass `profile=AUDIOBOOK` to relax format/bitrate/speed thresholds for
    audiobook content (mp3 ≥ 24 kbps, m4a/m4b accepted, 0.5 MB/s floor)."""
    ranked = find_all_folders(responses, query, artist, album, profile)
    return ranked[0] if ranked else None


def find_all_folders(responses: list, query: str = "",
                      artist: str = "", album: str = "",
                      profile: QualityProfile = MUSIC) -> list:
    """Return all qualifying FolderResult objects sorted by score desc.
    Used for multi-source filling where different peers may have different tracks.
    Pass `artist` + `album` (preferred) or `query` to apply the same folder-name
    match bonus as find_best_folder()."""
    results = []
    seen: set[tuple[str, str]] = set()
    album_tokens, artist_tokens = _split_query(query, artist, album)

    for resp in responses:
        username     = resp.get("username", "")
        upload_speed = resp.get("uploadSpeed", 0)
        files        = resp.get("files", [])

        if upload_speed < profile.min_upload_speed:
            continue

        folders: dict[str, list] = {}
        for f in files:
            d = str(PureWindowsPath(f.get("filename", "")).parent)
            folders.setdefault(d, []).append(f)

        for directory, dir_files in folders.items():
            key = (username, directory)
            if key in seen:
                continue
            seen.add(key)

            audio = [f for f in dir_files if _ext(f.get("filename", "")) in profile.format_scores]
            if not audio:
                continue

            score = _score_folder(audio, upload_speed,
                                   album_tokens=album_tokens,
                                   artist_tokens=artist_tokens,
                                   profile=profile)
            if score < 0:
                continue

            exts = [_ext(f.get("filename", "")) for f in audio]
            fmt  = max(set(exts), key=exts.count)

            results.append(FolderResult(
                username=username, directory=directory, files=audio,
                fmt=fmt, score=score, upload_speed=upload_speed,
                file_count=len(audio),
            ))

    return _fragments_last(results, album_tokens, artist_tokens)


# ── Download queueing ─────────────────────────────────────────────────────────

# A directory browse is a round-trip to the remote peer, not a local slskd
# lookup, so it needs more headroom than the 10s used for plain API calls.
BROWSE_TIMEOUT = 30


def expand_folder(folder: FolderResult) -> FolderResult:
    """Return `folder` with its file list replaced by the peer's FULL directory.

    A search response only carries the files that matched every query term, and
    queue_download() POSTs exactly `folder.files`. On a compilation requested by
    one contributing artist that silently fetches a fragment: on 2026-10-01 a
    '梶浦由記 - Madoka Magica Ultimate Best' request matched only the 4 of 18
    tracks credited to Kajiura, and reconcile parked the result as an
    orphan-fragment. Browsing the directory before queueing closes that gap.

    Only files in the folder's chosen format are added, so a share that keeps
    flac + mp3 copies side by side doesn't double-download, and scans/cue/log
    are skipped. Best-effort: if the browse fails (peer offline, timeout,
    unexpected shape) or finds nothing new, the original folder is returned and
    the caller queues the search matches as before.

    Whole-album producers call this; fill-missing-tracks must NOT — it queues a
    deliberate subset of tracks.
    """
    try:
        listing = api_post(
            f"/api/v0/users/{urllib.parse.quote(folder.username, safe='')}/directory",
            {"directory": folder.directory}, timeout=BROWSE_TIMEOUT,
        )
    except Exception as e:
        log(f"Browse failed ({folder.username}): {e} — queueing search matches only", "WARN")
        return folder
    if not isinstance(listing, list):
        return folder

    full = []
    for d in listing:
        if not isinstance(d, dict) or d.get("name") != folder.directory:
            continue
        for f in d.get("files") or []:
            name = f.get("filename", "")
            if _ext(name) != folder.fmt:
                continue
            # Browse returns bare names; downloads need the full remote path.
            full.append({**f, "filename": f"{folder.directory}\\{name}"})

    if len(full) <= len(folder.files):
        return folder
    log(f"Expanded {folder.username}:{folder.directory} from "
        f"{len(folder.files)} search match(es) to {len(full)} file(s)")
    return replace(folder, files=full, file_count=len(full), search_hits=len(folder.files))


_BRACKETED_RE = re.compile(r"\([^)]*\)|\[[^\]]*\]|\{[^}]*\}")
_LATIN_FOLD = str.maketrans({"ø": "o", "Ø": "O", "ł": "l", "Ł": "L", "đ": "d", "Đ": "D",
                             "æ": "ae", "Æ": "AE", "œ": "oe", "Œ": "OE", "ß": "ss", "ı": "i"})


def _fold(text: str) -> str:
    """Plain letters only: accents dropped, invisible characters removed and any
    punctuation turned into a space, so a peer's '…' or '’' changes nothing."""
    out = []
    for c in unicodedata.normalize("NFKD", text.translate(_LATIN_FOLD)):
        kind = unicodedata.category(c)
        if kind[0] in "LN":
            out.append(c)
        elif kind[0] != "M" and kind != "Cf":
            out.append(" ")
    return "".join(out)


def _mostly_other_script(text: str) -> bool:
    letters = [c for c in text if c.isalpha()]
    return 2 * sum(not unicodedata.name(c, "").startswith("LATIN") for c in letters) > len(letters)


def other_release(directory: str, artist: str, album: str) -> str:
    """Why the folder's own name says it is a different release, or ''.

    Every album by a band matches its self-titled one ("Bon Iver - 22, A Million"
    has all the words of "Bon Iver - Bon Iver"), so there the folder may name
    nothing else. Otherwise it must share a word with the album title. Names
    mostly in another script are not judged, since folders are often translated."""
    parts = PureWindowsPath(directory.replace("/", "\\")).parts

    def words(text):
        return _tokens(_fold(text), keep_numbers=True)

    album_t, artist_t = words(album), words(artist)
    if not parts or not album_t:
        return ""
    if album_t <= artist_t:
        extra = words(_BRACKETED_RE.sub(" ", parts[-1])) - artist_t
        extra = {t for t in extra if not re.fullmatch(r"(19|20)\d\d", t)} - {"st", "s", "t", "self", "titled"}
        return f"the folder is '{parts[-1]}', not the self-titled album" if extra else ""
    near = set().union(*(words(p) for p in parts[-2:]))
    if album_t & near or any(_mostly_other_script(t) for t in (album, artist, "".join(near - artist_t))):
        return ""
    return f"the folder '{parts[-1]}' does not mention '{album}'"


# Up to this many files, trust the folder: a wrong pick is one album at worst.
_PLAUSIBLE_ANY_NAME = 30


def folder_problem(folder: FolderResult, artist: str, album: str,
                   profile: QualityProfile = MUSIC) -> str:
    """Why this folder is not the requested release, or ''. Call after
    expand_folder: a single stray match can sit inside a peer's "New Music" dump,
    and expanding that queued 1,668 files for one track on 2026-12-17."""
    n = folder.file_count
    if n > profile.max_files:
        return f"{n} files, too many for one release"
    other = other_release(folder.directory, artist, album) if profile is MUSIC else ""
    if other:
        return other
    if n <= _PLAUSIBLE_ANY_NAME:
        return ""
    parts = PureWindowsPath(folder.directory).parts
    near = set().union(*(_tokens(p, keep_numbers=True) for p in parts[-2:])) if parts else set()
    album_t, artist_t = _tokens(album, keep_numbers=True), _tokens(artist)
    if (album_t or artist_t) and not near & (album_t | artist_t):
        return f"{n} files in a folder named after neither the artist nor the album"
    if folder.search_hits and folder.search_hits * 10 < n and not near & artist_t:
        return f"only {folder.search_hits} of {n} files match the request"
    return ""


def _was_accepted(folder: FolderResult) -> Optional[bool]:
    """Does slskd hold unfinished transfers for this folder? None = can't tell."""
    try:
        data = api_get("/api/v0/transfers/downloads")
    except Exception:
        return None
    states = slskdq._dir_file_states(data, folder.username, folder.directory)
    return any(slskdq._is_live_state(s) for s in states)


def queue_download(folder: FolderResult) -> bool:
    """POST the folder to slskd. True means slskd has it.

    slskd keeps working after our side stops waiting, so a timeout is not a
    refusal. Reporting it as one dropped the ledger row and left the transfers
    running with nothing tracking them. When it can't be checked, say True: a
    tracked row expires by itself, an untracked transfer does not."""
    payload = [{"filename": f["filename"], "size": f.get("size", 0)} for f in folder.files]
    try:
        api_post(f"/api/v0/transfers/downloads/{urllib.parse.quote(folder.username, safe='')}",
                 payload, timeout=max(30, len(payload) // 4))
        return True
    except Exception as e:
        timed_out = isinstance(e, TimeoutError) or "timed out" in str(e)
        if timed_out and _was_accepted(folder) is not False:
            log(f"Queue request to {folder.username} timed out but slskd took it — tracking it", "WARN")
            return True
        log(f"Queue failed ({folder.username}): {e}", "WARN")
        return False


def pending_download_count() -> int:
    """Transfers counting against the capacity cap (see slskdq.count_pending)."""
    try:
        return slskdq.count_pending(api_get("/api/v0/transfers/downloads"))
    except Exception as e:
        log(f"Transfer status unavailable; treating queue as full: {e}", "WARN")
        return MAX_PENDING_DL


# ── Progress tracking ─────────────────────────────────────────────────────────

def load_progress() -> dict:
    if os.path.exists(PROGRESS_FILE):
        try:
            with open(PROGRESS_FILE) as fh:
                return json.load(fh)
        except Exception:
            pass
    return {}

def save_progress(p: dict):
    with open(PROGRESS_FILE, "w") as fh:
        json.dump(p, fh, indent=2, ensure_ascii=False)

def _pkey(artist: str, album: str) -> str:
    return f"{artist.lower()}|||{album.lower()}"


# ── Stats summary ─────────────────────────────────────────────────────────────

def print_stats(albums: list, progress: dict):
    total = len(albums)
    counts: dict[str, int] = {}
    for artist, album in albums:
        status = progress.get(_pkey(artist, album), {}).get("status", "pending")
        counts[status] = counts.get(status, 0) + 1
    done = total - counts.get("pending", total)
    print(f"\nProgress: {done}/{total} albums processed")
    for status, n in sorted(counts.items()):
        print(f"  {status:20s} {n}")
    print()


# ── Main loop ─────────────────────────────────────────────────────────────────

def main():
    dry_run   = "--dry-run" in sys.argv
    do_reset  = "--reset"   in sys.argv
    do_stats  = "--stats"   in sys.argv
    do_report = "--report"  in sys.argv

    setup_logging()
    if not (dry_run or do_stats or do_report or cfg.ALLOW_AUTONOMOUS_ACQUISITION):
        log("bulk recovery is off — it downloads albums nobody asked for one by one. "
            "Set ALLOW_AUTONOMOUS_ACQUISITION=1 for a deliberate run, or use --dry-run.")
        return 0

    albums   = parse_lost_albums(LOST_ALBUMS_FILE)
    progress = {} if do_reset else load_progress()

    if not albums:
        if not os.path.isfile(LOST_ALBUMS_FILE):
            log(f"recovery list not found at {LOST_ALBUMS_FILE} — nothing to do")
        else:
            log(f"recovery list {LOST_ALBUMS_FILE} parsed to 0 albums — nothing to do")
        return 0

    if do_stats:
        print_stats(albums, progress)
        return

    if do_report:
        out = str(cfg.RECOVER_MISSING_REPORT)
        not_found  = sorted(v["label"] for v in progress.values() if v.get("status") == "not_found")
        no_quality = sorted(v["label"] for v in progress.values() if v.get("status") == "no_quality")
        with open(out, "w") as f:
            f.write(f"# Albums not recovered by slskd-recover\n\n")
            f.write(f"## Not found on Soulseek ({len(not_found)})\n\n")
            for label in not_found:
                f.write(f"- {label}\n")
            f.write(f"\n## Found but no results met quality bar ({len(no_quality)})\n\n")
            for label in no_quality:
                f.write(f"- {label}\n")
        print(f"Written to {out} ({len(not_found)} not found, {len(no_quality)} no quality)")
        return

    log("=" * 60)
    log(f"slskd-recover starting {'(DRY RUN) ' if dry_run else ''}"
        f"— {len(albums)} albums in list")

    counts = {"queued": 0, "skipped": 0, "not_found": 0, "no_quality": 0, "error": 0}

    for idx, (artist, album) in enumerate(albums, 1):
        label = f"{artist} – {album}" if artist else album
        key   = _pkey(artist, album)

        # Resume: skip already-handled (except errors which get retried)
        prev = progress.get(key, {})
        if prev.get("status") and prev["status"] not in ("error", "pending"):
            continue

        log(f"[{idx}/{len(albums)}] {label}")

        # ── Library check ─────────────────────────────────────────────────
        n_existing = count_existing_tracks(artist, album)
        if n_existing:
            log(f"  library: {n_existing} tracks on disk", "DEBUG")

        # ── Search ────────────────────────────────────────────────────────
        query = f"{artist} {album}".strip() if artist else album
        # Soulseek works best with short queries; trim at a word boundary
        if len(query) > 60:
            query = query[:60].rsplit(" ", 1)[0]

        responses = slskd_search(query)

        if responses is None:
            log("  search error", "WARN")
            progress[key] = {"status": "error", "label": label}
            save_progress(progress)
            counts["error"] += 1
            time.sleep(SEARCH_DELAY)
            continue

        if not responses:
            log("  no results")
            progress[key] = {"status": "not_found", "label": label}
            save_progress(progress)
            counts["not_found"] += 1
            time.sleep(SEARCH_DELAY)
            continue

        # ── Score results ─────────────────────────────────────────────────
        best = find_best_folder(responses, query=query)

        if best is None:
            log(f"  no match meeting quality/speed criteria ({len(responses)} responses)")
            progress[key] = {"status": "no_quality", "label": label,
                             "responses": len(responses)}
            save_progress(progress)
            counts["no_quality"] += 1
            time.sleep(SEARCH_DELAY)
            continue

        # ── Skip if library already complete ──────────────────────────────
        if n_existing > 0 and n_existing >= best.file_count:
            log(f"  SKIP — library has {n_existing} tracks, best match has {best.file_count}")
            progress[key] = {"status": "skipped", "label": label}
            save_progress(progress)
            counts["skipped"] += 1
            time.sleep(SEARCH_DELAY)
            continue

        speed_mb = best.upload_speed / 1_000_000
        log(f"  best: {best.username} | {best.fmt.upper()} | "
            f"{best.file_count} files | {speed_mb:.1f} MB/s | score={best.score}")
        if n_existing:
            log(f"  (merging: library has {n_existing}, queuing {best.file_count})")

        # ── Pause if download queue is saturated ──────────────────────────
        pending = pending_download_count()
        if pending >= MAX_PENDING_DL:
            log(f"  queue at {pending}/{MAX_PENDING_DL} — waiting for space...")
            while pending_download_count() >= MAX_PENDING_DL:
                time.sleep(QUEUE_POLL_WAIT)
            log("  queue drained, resuming")

        # ── Queue download ────────────────────────────────────────────────
        if dry_run:
            log("  [DRY RUN] would queue download")
            progress[key] = {"status": "dry_run", "label": label,
                             "username": best.username, "format": best.fmt,
                             "files": best.file_count}
        else:
            # Phase-6 gate: the slskd in-flight ledger decides admit/refuse and
            # only POSTs (via the post callable) when clear. Refusals (already in
            # library / in flight / cooling / capacity) are NOT errors.
            best = expand_folder(best)
            d = slskdq.enqueue(artist, album, source='recover',
                               post=lambda: queue_download(best),
                               username=best.username, remote_dir=best.directory,
                               file_count=best.file_count, max_files=MUSIC.max_files)
            if d.admitted:
                log(f"  queued {best.file_count} files from {best.username}")
                progress[key] = {"status": "queued", "label": label,
                                 "username": best.username, "format": best.fmt,
                                 "files": best.file_count, "score": best.score}
                counts["queued"] += 1
            elif d.state == slskdq.POST_FAILED:
                progress[key] = {"status": "error", "label": label}
                counts["error"] += 1
            else:
                log(f"  [LEDGER] skip — {d.reason}")
                progress[key] = {"status": "skipped", "label": label}
                counts["skipped"] += 1

        save_progress(progress)
        time.sleep(SEARCH_DELAY)

    log("=" * 60)
    log(f"Finished — queued={counts['queued']} skipped={counts['skipped']} "
        f"not_found={counts['not_found']} no_quality={counts['no_quality']} "
        f"errors={counts['error']}")


if __name__ == "__main__":
    main()
