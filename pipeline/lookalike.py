"""lookalike.py — "this might already be in the library" check for the slskdq gate.

identity.py answers "is this provably the same release?" and must stay strict,
because reconcile merges and replaces files on its answer. Acquisition needs the
opposite bias: anything that merely *looks* owned should be held for a human.
Strict identity alone re-downloaded albums tagged with a blank albumartist, a
format suffix, another artist credit or another script (2026-11).

A match never claims ownership. It only holds the request until approved:
    python3 -m pipeline.slskdq --approve ARTIST ALBUM
"""
from __future__ import annotations

import difflib
import functools
import os
import re
import sqlite3
import time
import unicodedata

from . import db

_NOISE = frozenset(
    'remaster remastered deluxe expanded edition anniversary reissue redux ep lp '
    'single flac web vinyl cd original soundtrack ost video game split version the'.split()
)
# Titles many artists share: these only match when the artist is compatible too.
_GENERIC = frozenset(
    'greatesthits bestof collection completecollection live remixes singles demo '
    'demos untitled st selftitled compilation hits'.split()
)
_VARIOUS = frozenset({'', 'va', 'various', 'variousartists', 'compilations', 'soulseek'})
_ROMAN = {r: n for n, r in enumerate(
    'ii iii iv v vi vii viii ix x xi xii xiii xiv xv xvi'.split(), start=2)}


def _fold(s: str) -> str:
    # Strip Latin accents only; NFKD would also split Japanese voiced marks.
    decomposed = unicodedata.normalize('NFD', s or '')
    plain = ''.join(c for c in decomposed if not '̀' <= c <= 'ͯ')
    return unicodedata.normalize('NFKC', plain).casefold().replace('&', ' and ')


@functools.lru_cache(maxsize=None)
def _artist_words(artist: str) -> tuple:
    return tuple(w for w in _words(_fold(artist)) if w != 'the')


def _words(s: str) -> list:
    return re.findall(r'[^\W_]+', s.replace("'", '').replace('’', ''))


@functools.lru_cache(maxsize=None)
def artist_key(artist: str) -> str:
    return ''.join(w for w in _words(_fold(artist)) if w not in ('the', 'and'))


@functools.lru_cache(maxsize=None)
def _title_words(album: str) -> tuple:
    s = _fold(album)
    bare = re.sub(r'[\[\(\{][^\[\]\(\)\{\}]*[\]\)\}]', ' ', s)
    bare = bare if _words(bare) else s
    bare = re.sub(r'(\d)\.0\b', r'\1', bare)
    bare = re.sub(r'\b(?:19|20)\d\d\b', ' ', bare) or bare
    return tuple(_words(bare) or _words(s))


@functools.lru_cache(maxsize=None)
def title_key(album: str, *artists: str) -> tuple:
    """(key, numbers). Bracketed text, format/edition words and a leading artist
    name are ignored; volume/sequel numbers are returned for exact comparison."""
    words = list(_title_words(album))
    for artist in artists:
        prefix = list(_artist_words(artist))
        rest = [w for w in words if w != 'the']
        if prefix and len(rest) > len(prefix) and rest[:len(prefix)] == prefix:
            words = rest[len(prefix):]
    kept = [w for w in words if w not in _NOISE] or words
    numbers = frozenset(
        int(w) if w.isdecimal() else _ROMAN[w]
        for w in kept if w.isdecimal() or w in _ROMAN
    )
    return ''.join(kept), numbers


@functools.lru_cache(maxsize=None)
def _artists_compatible(wanted: str, owned: str) -> bool:
    a, b = artist_key(wanted), artist_key(owned)
    if a in _VARIOUS or b in _VARIOUS:
        return True
    if min(len(a), len(b)) >= 4 and (a in b or b in a):
        return True
    shared = set(_words(_fold(wanted))) & set(_words(_fold(owned)))
    if any(len(w) >= 4 and w != 'band' for w in shared):
        return True
    return difflib.SequenceMatcher(None, a, b).ratio() >= 0.8


def _titles_match(wanted: tuple, owned: tuple, same_artist) -> bool:
    """same_artist is a thunk: comparing artists is only worth it when the titles
    could match at all."""
    (a, a_numbers), (b, b_numbers) = wanted, owned
    if not a or not b or a_numbers != b_numbers:
        return False
    if a == b:
        return (len(a) >= 4 and a not in _GENERIC) or same_artist()
    short, long_ = sorted((a, b), key=len)
    if len(short) < 8:
        return False
    if short in long_ and len(short) / len(long_) >= 0.5:
        return same_artist()
    if 2 * len(short) / (len(short) + len(long_)) < 0.9:
        return False
    matcher = difflib.SequenceMatcher(None, a, b)
    return matcher.quick_ratio() >= 0.9 and matcher.ratio() >= 0.9 and same_artist()


def find(artist: str, album: str, library: list) -> list:
    """Library albums (identity.AlbumRow) that look like artist/album.
    Returns unique (albumartist, title) labels. Folder names are checked as well
    as tags, so a blank or damaged tag does not hide an album."""
    matches = []
    for row in library:
        names = [(row.albumartist, row.album)]
        if row.items:
            folder = os.path.dirname(row.items[0].get('path') or '')
            parent, leaf = os.path.split(folder)
            names.append((row.albumartist or os.path.basename(parent), leaf))
        for owned_artist, owned_title in names:
            if not owned_title:
                continue
            same_artist = functools.partial(_artists_compatible, artist, owned_artist)
            # Compare whole titles too: on splits the artist names ARE the title,
            # and stripping them cuts the two sides differently.
            if (_titles_match(title_key(album), title_key(owned_title), same_artist)
                    or _titles_match(title_key(album, artist, owned_artist),
                                     title_key(owned_title, owned_artist, artist),
                                     same_artist)):
                label = (row.albumartist or '<blank artist>', row.album or owned_title)
                if label not in matches:
                    matches.append(label)
                break
    return matches


def describe(matches: list, limit: int = 3) -> str:
    shown = '; '.join(f'{a} - {t}' for a, t in matches[:limit])
    more = len(matches) - limit
    return shown + (f' (+{more} more)' if more > 0 else '')


# ── approvals ────────────────────────────────────────────────────────────────
def _ensure(con):
    con.execute('CREATE TABLE IF NOT EXISTS lookalike_approved ('
                'key TEXT PRIMARY KEY, artist TEXT, album TEXT, approved_at REAL)')


def approve(key: str, artist: str, album: str) -> None:
    with db._db() as con:
        _ensure(con)
        con.execute('INSERT OR REPLACE INTO lookalike_approved VALUES (?,?,?,?)',
                    (key, artist, album, time.time()))


def is_approved(key: str) -> bool:
    with db._db() as con:
        _ensure(con)
        return con.execute('SELECT 1 FROM lookalike_approved WHERE key=?',
                           (key,)).fetchone() is not None
