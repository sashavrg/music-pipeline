"""
Detect audiobook folders and route them out of the music pipeline.

Heuristics layer: any one *strong* signal (explicit "audiobook" or
"spoken word" genre tag, or a MusicBrainz release type of "audiobook" /
"audio drama") OR two *weak* signals. Weak signals are
"fiction"/"non-fiction" genre, mp3-only at <128 kbps, average track
duration >20 min, and a majority of titles matching "Part N"/"Chapter N".

Fail-closed: when uncertain, return False so the music pipeline gets
the folder. A false-positive silently disappears the album into
/audiobooks (away from Plex/beets); a false-negative just means
the user does what they did before — move it by hand.
"""
import errno
import os
import re
import shutil
import time
import unicodedata
from collections import Counter
from pathlib import Path

import mutagen

from . import config as cfg

_STRONG_GENRES = re.compile(r'\b(audiobook|audio\s*book|spoken[\s-]?word)\b', re.IGNORECASE)
_WEAK_GENRES   = re.compile(r'\b(fiction|non[\s-]?fiction)\b', re.IGNORECASE)
# MusicBrainz secondary release types that mean "this is a book, not music".
# "spokenword" is deliberately NOT here: MB uses it for comedy, poetry and
# lecture albums too, which belong in Plex.
_STRONG_RELEASE_TYPES = {'audiobook', 'audio drama', 'audiodrama'}
# Where taggers store the MB release type, per container: Vorbis comments
# (FLAC/Ogg/Opus; mutagen keys are case-insensitive), ID3 TXXX frames, MP4
# freeform atoms. Picard writes RELEASETYPE, beets MUSICBRAINZ_ALBUMTYPE.
_RELEASE_TYPE_KEYS = (
    'releasetype', 'musicbrainz_albumtype',
    'TXXX:RELEASETYPE', 'TXXX:MusicBrainz Album Type',
    '----:com.apple.iTunes:RELEASETYPE',
    '----:com.apple.iTunes:MusicBrainz Album Type',
)
_PART_RE       = re.compile(r'\b(part|chapter)\s*\d+\b', re.IGNORECASE)

_MAX_MUSIC_BITRATE_KBPS = 128
_MIN_AUDIOBOOK_DURATION_S = 20 * 60  # 20 minutes per track on average


def _get_first(tags, keys):
    if not tags:
        return ''
    for k in keys:
        v = tags.get(k)
        if v is None:
            continue
        if isinstance(v, list) and v:
            return str(v[0])
        if hasattr(v, 'text') and v.text:
            return str(v.text[0])
        s = str(v).strip()
        if s:
            return s
    return ''


def _get_all(tags, keys) -> list[str]:
    """Every value under any of `keys`, lowercased. Release type is
    multi-valued (e.g. ['other', 'audiobook']), so _get_first would miss it."""
    out: list[str] = []
    if not tags:
        return out
    for k in keys:
        try:
            v = tags.get(k)
        except Exception:
            continue
        if v is None:
            continue
        if hasattr(v, 'text'):
            v = v.text
        if not isinstance(v, (list, tuple)):
            v = [v]
        for item in v:
            if isinstance(item, (bytes, bytearray)):
                item = bytes(item).decode('utf-8', 'replace')
            # some taggers join multiple types into one string
            for part in re.split(r'[;/,]', str(item)):
                part = part.strip().lower()
                if part:
                    out.append(part)
    return out


def _probe_file(path: Path) -> dict:
    try:
        mf = mutagen.File(str(path), easy=False)
    except Exception:
        return {}
    if mf is None:
        return {}
    tags = mf.tags or {}
    info = getattr(mf, 'info', None)
    return {
        'genre':       _get_first(tags, ('genre', 'TCON')),
        'title':       _get_first(tags, ('title', 'TIT2')),
        'artist':      _get_first(tags, ('artist', 'TPE1')),
        'albumartist': _get_first(tags, ('albumartist', 'TPE2', 'ALBUMARTIST')),
        'album':       _get_first(tags, ('album', 'TALB')),
        'releasetypes': _get_all(tags, _RELEASE_TYPE_KEYS),
        'bitrate':     int(getattr(info, 'bitrate', 0) or 0) // 1000,
        'duration':    float(getattr(info, 'length', 0) or 0),
        'ext':         path.suffix.lower().lstrip('.'),
    }


def extract_signals(file_infos: list[dict]) -> dict:
    """Pure function: probe dicts → {'is_audiobook': bool, 'reason': str}."""
    if not file_infos:
        return {'is_audiobook': False, 'reason': 'no-files'}

    genres    = [fi.get('genre', '') for fi in file_infos]
    titles    = [fi.get('title', '') for fi in file_infos]
    bitrates  = [fi['bitrate'] for fi in file_infos if fi.get('bitrate')]
    durations = [fi['duration'] for fi in file_infos if fi.get('duration')]
    exts      = {fi.get('ext') for fi in file_infos if fi.get('ext')}

    strong_genre = any(_STRONG_GENRES.search(g) for g in genres)
    strong_type  = any(t in _STRONG_RELEASE_TYPES
                       for fi in file_infos for t in fi.get('releasetypes') or ())
    weak_genre   = any(_WEAK_GENRES.search(g) for g in genres)
    # Bitrate signal is only meaningful for mp3-family files — lossless
    # encodes have effective bitrates that swamp any audiobook threshold.
    mp3_only = bool(exts) and exts.issubset({'mp3'})
    low_bitrate = (
        mp3_only
        and bool(bitrates)
        and all(0 < b < _MAX_MUSIC_BITRATE_KBPS for b in bitrates)
    )
    avg_duration  = sum(durations) / len(durations) if durations else 0
    long_duration = avg_duration > _MIN_AUDIOBOOK_DURATION_S
    title_hits    = sum(1 for t in titles if _PART_RE.search(t or ''))
    title_pattern = title_hits >= max(1, len(file_infos) // 2)

    weak_score = sum([weak_genre, low_bitrate, long_duration, title_pattern])

    parts = []
    if strong_type:   parts.append('mb-releasetype=audiobook')
    if strong_genre:  parts.append('genre=strong')
    if weak_genre:    parts.append('genre=weak')
    if low_bitrate:   parts.append(f'bitrate<{_MAX_MUSIC_BITRATE_KBPS}kbps')
    if long_duration: parts.append(f'avg-duration={avg_duration/60:.0f}min')
    if title_pattern: parts.append('title-part-pattern')

    is_audiobook = strong_type or strong_genre or weak_score >= 2
    return {
        'is_audiobook': is_audiobook,
        'reason':       ', '.join(parts) or 'no-signals',
    }


def looks_like_audiobook(audio_files: list[Path]) -> tuple[bool, str]:
    infos = [_probe_file(p) for p in audio_files]
    sig = extract_signals(infos)
    return sig['is_audiobook'], sig['reason']


# "Vol 1 - 2014 - Annihilation" → "Annihilation"; "(2014) Foo" → "Foo"
_FOLDER_NOISE_RE = re.compile(
    r'^\s*(?:vol(?:ume)?\.?\s*\d+\s*[-_]?\s*)?(?:\(?\d{4}\)?\s*[-_]?\s*)?',
    re.IGNORECASE,
)


_MAX_NAME_BYTES = 200   # well under the 255-byte filename limit


def _slug_safe(s: str) -> str:
    s = unicodedata.normalize('NFC', s).strip()
    s = re.sub(r'[\\/]+', ' ', s)
    s = re.sub(r'[\x00-\x1f\x7f]', '', s)          # control chars / NUL
    b = s.encode('utf-8')[:_MAX_NAME_BYTES]
    s = b.decode('utf-8', 'ignore')                 # never split a code point
    return s.strip(' .') or 'Unknown'


# MusicBrainz credits audiobooks as "<Author> performance by <Narrator>" (or
# "read by"/"narrated by"); keep just the author so every book by one author
# lands in the same folder regardless of narrator.
_NARRATOR_RE = re.compile(
    r'\s*[,;(\[]?\s*(?:performance|performed|read|narrated)\s+by\b.*$',
    re.IGNORECASE,
)


def _author_only(artist: str) -> str:
    return _NARRATOR_RE.sub('', artist).strip() or artist


def derive_author_title(folder: Path, infos: list[dict]) -> tuple[str, str]:
    artists = [i.get('albumartist') or i.get('artist') for i in infos]
    artists = [a for a in artists if a]
    albums  = [i.get('album') for i in infos if i.get('album')]
    author = Counter(artists).most_common(1)[0][0] if artists else 'Unknown Author'
    author = _author_only(author)
    if albums:
        title = Counter(albums).most_common(1)[0][0]
    else:
        title = _FOLDER_NOISE_RE.sub('', folder.name).strip(' -_') or folder.name
    return _slug_safe(author), _slug_safe(title)


def _move_into_place(folder: Path, target: Path) -> None:
    """Move folder to target so the library never sees a partial book.

    Same filesystem: one os.rename (atomic). Across filesystems (the inbox
    is on /mnt/scratch, the library on /mnt/storage) shutil.move would copy
    file by file straight into the watched library, so a failed copy leaves
    a half book that ABS imports, and every retry adds another. Instead copy
    into a hidden staging dir next to the target (ABS ignores dot-dirs),
    rename it into place, and only then delete the source. On any failure the
    staging copy is removed and the source is left untouched."""
    try:
        os.rename(folder, target)
        return
    except OSError as e:
        if e.errno != errno.EXDEV:
            raise
    staging = target.parent / f'.incoming-{os.getpid()}-{target.name}'[:_MAX_NAME_BYTES]
    try:
        shutil.copytree(folder, staging)
        os.rename(staging, target)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    shutil.rmtree(folder)


def route_audiobook(folder: Path, audio_files: list[Path],
                    library_root: Path | None = None) -> Path:
    """Move `folder` into <library_root>/<author>/<title>/."""
    if library_root is None:
        library_root = cfg.AUDIOBOOKS_LIBRARY_ROOT
    infos = [_probe_file(p) for p in audio_files]
    author, title = derive_author_title(folder, infos)
    dst_dir = library_root / author
    dst_dir.mkdir(parents=True, exist_ok=True)
    target = dst_dir / title
    if target.exists():
        target = dst_dir / f'{title}__{time.strftime("%Y%m%d-%H%M%S")}'
    _move_into_place(folder, target)
    # No explicit Audiobookshelf scan here: ABS's folder watcher already picks
    # the move up within seconds, and a scan fired at the same moment races
    # the watcher and adds the book TWICE (seen 2026-12-20, The Silmarillion).
    # abs-automatch's timer fills in metadata on its next run.
    return target
