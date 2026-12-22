"""Regression tests for the 2026-12-21 audit: the queue that locked the bot out,
records nobody asked for, fragments imported as albums, and silent losses."""
import datetime
import json
import os
import tempfile
import time
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest import mock

os.environ.setdefault('TELEGRAM_BOT_TOKEN', 'test-token')
os.environ.setdefault('TELEGRAM_ALLOWED_CHAT_ID', '0')
from pipeline import (db, identity, library_guard as G, reconcile as R,      # noqa: E402
                      reconcile_import as RI, recover, slskdq as Q,
                      telegram_bot as bot, wishlist_check as W)

DUMP = 'share\\dj tools\\00 New Music 00'


def _iso(hours_ago):
    t = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=hours_ago)
    return t.strftime('%Y-%m-%dT%H:%M:%S.1234567')


def _transfers(state, hours_ago, n=1, user='peer', directory=DUMP):
    return [{'username': user, 'directories': [{'directory': directory, 'files': [
        {'id': str(i), 'state': state, 'requestedAt': _iso(hours_ago)} for i in range(n)]}]}]


def _folder(directory=DUMP, n=1668, hits=1, user='peer'):
    files = [{'filename': f'{directory}\\{i:04d}.flac', 'size': 1} for i in range(n)]
    return recover.FolderResult(user, directory, files, 'flac', 900, 5_000_000, n, hits)


class _DB(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.tmp = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.patch(db, 'DB_PATH', self.tmp / 'pipeline.db')
        self.patch(db, 'DB_DIR', self.tmp)
        db.init_db()

    def patch(self, target, name, *a, **kw):
        return self.stack.enter_context(mock.patch.object(target, name, *a, **kw))

    def open_gate(self):
        self.patch(Q, 'resolve_in_library', side_effect=lambda a, al, p=None: (Q.ledger_key(a, al), False))
        self.patch(Q, 'review_reason', return_value=None)
        self.patch(Q, 'pending_download_count', return_value=0)


class TestPolicy(_DB):
    def test_unattended_producers_are_refused(self):
        self.open_gate()
        for source in Q.AUTONOMOUS_SOURCES:
            post = mock.Mock(return_value=True)
            d = Q.enqueue('Artist', 'Album', source=source, post=post)
            self.assertEqual(d.state, Q.REFUSED_POLICY)
            post.assert_not_called()

    def test_requests_are_admitted(self):
        self.open_gate()
        for i, source in enumerate(('telegram', 'wishlist', 'manual')):
            self.assertTrue(Q.enqueue('Artist', f'Album {i}x', source=source, post=lambda: True))

    def test_wishlist_ignores_rows_no_person_added(self):
        db.add_wishlist('A', 'Bulk', added_by='claude-vanished-2026-11-22')
        self.patch(W.wishlist_fulfillment, 'sync_exact_music', return_value=[])
        self.patch(W, 'setup_logging')
        self.patch(W, 'log')
        search = self.patch(recover, 'slskd_search')
        self.assertEqual(W.main([]), 0)
        search.assert_not_called()

    def test_asking_for_a_bulk_row_makes_it_a_request(self):
        wid, _ = db.add_wishlist('A', 'Bulk', added_by='claude-session')
        db.set_wishlist_note(wid, 'gave-up: x')
        self.assertEqual(db.add_wishlist('a', 'bulk'), (wid, False))
        row = db.get_wishlist_pending()[0]
        self.assertEqual((row['added_by'], row['note']), ('telegram', ''))


class TestStuckQueue(_DB):
    def test_stalled_remote_queue_does_not_block_requests(self):
        self.assertEqual(Q.count_pending(_transfers('Queued, Remotely', 90, n=1563)), 0)

    def test_fresh_queue_and_active_transfers_count(self):
        self.assertEqual(Q.count_pending(_transfers('Queued, Remotely', 1, n=5)), 5)
        self.assertEqual(Q.count_pending(_transfers('InProgress', 90, n=5)), 5)
        self.assertEqual(Q.count_pending(_transfers('Queued, Locally', 90, n=5)), 5)

    def test_unknown_age_counts(self):
        t = _transfers('Queued, Remotely', 90)
        del t[0]['directories'][0]['files'][0]['requestedAt']
        self.assertEqual(Q.count_pending(t), 1)

    def _poll(self, transfers):
        self.patch(Q, '_transfers', return_value=transfers)
        delete = self.patch(Q, '_api_delete', return_value=True)
        return Q.poll(), delete

    def test_abandoned_untracked_transfers_are_cancelled(self):
        changes, delete = self._poll(_transfers('Queued, Remotely', 200, n=3))
        self.assertEqual(delete.call_count, 3)
        self.assertEqual(changes[0][2:], ('untracked', 'cancelled'))

    def test_recent_untracked_transfers_are_left_alone(self):
        _, delete = self._poll(_transfers('Queued, Remotely', 100, n=3))
        delete.assert_not_called()

    def test_tracked_transfers_are_not_treated_as_untracked(self):
        db.ledger_insert('ch:x', 'A', 'B', 'telegram', 'peer', DUMP, 3)
        _, delete = self._poll(_transfers('Queued, Remotely', 200, n=3))
        delete.assert_not_called()

    def test_half_finished_folder_eventually_expires(self):
        row = {'username': 'peer', 'remote_dir': DUMP, 'state': 'downloading',
               'queued_at': time.time() - 169 * 3600}
        t = _transfers('Queued, Remotely', 169, n=2)
        t[0]['directories'][0]['files'][0]['state'] = 'Completed, Succeeded'
        self.assertEqual(Q._classify_row(row, t, time.time())[0], 'expired')
        row['queued_at'] = time.time() - 100 * 3600
        self.assertIsNone(Q._classify_row(row, t, time.time())[0])


class TestPostTimeout(_DB):
    def _queue(self, error, transfers):
        self.patch(recover, 'api_post', side_effect=error)
        self.patch(recover, 'api_get', **transfers)
        self.patch(recover, 'log')
        return recover.queue_download(_folder(n=3))

    def test_timeout_after_slskd_accepted_is_tracked(self):
        self.open_gate()
        self.patch(recover, 'api_post', side_effect=TimeoutError('timed out'))
        self.patch(recover, 'api_get', return_value=_transfers('Queued, Remotely', 0, n=3))
        self.patch(recover, 'log')
        d = Q.enqueue('Artist', 'Album', source='wishlist',
                      post=lambda: recover.queue_download(_folder(n=3)))
        self.assertTrue(d.admitted)
        self.assertIsNotNone(db.ledger_live(d.identity_key))

    def test_timeout_nothing_queued_is_a_failure(self):
        self.assertFalse(self._queue(TimeoutError('timed out'), {'return_value': []}))

    def test_timeout_unverifiable_is_tracked(self):
        self.assertTrue(self._queue(TimeoutError('timed out'), {'side_effect': OSError('down')}))

    def test_offline_peer_is_a_failure(self):
        self.assertFalse(self._queue(RuntimeError('HTTP 500: offline'), {'return_value': []}))


class TestDumpFolders(_DB):
    def test_the_actual_incident(self):
        self.assertTrue(recover.folder_problem(_folder(), 'Stacy Kidd', 'Music For You'))
        self.assertTrue(recover.folder_problem(_folder(n=120), 'Stacy Kidd', 'Music For You'))

    def test_genre_folder_with_the_album_name(self):
        self.assertTrue(recover.folder_problem(_folder(r'x\Deep House', 189, 1), 'Eliphino', 'Deep House'))

    def test_real_albums_pass(self):
        for args in ((r'x\Naruto OST 1', 39, 39, 'Toshiro Masuda', 'Naruto OST 1'),
                     (r'x\Toby Fox\UNDERTALE Soundtrack', 101, 101, 'Toby Fox', 'UNDERTALE Soundtrack'),
                     (r'x\Madoka', 18, 4, '梶浦由記', 'Ultimate Best'),
                     (r'x\Traxbox', 153, 153, 'Mr. Fingers', 'Traxbox')):
            self.assertEqual(recover.folder_problem(_folder(*args[:3]), *args[3:]), '', args)

    def test_long_audiobook_passes(self):
        self.assertEqual(recover.folder_problem(_folder(r'x\Dune', 400, 400), 'Herbert', 'Dune',
                                                recover.AUDIOBOOK), '')

    def test_gate_refuses_oversized_folder(self):
        self.open_gate()
        d = Q.enqueue('A', 'Album', source='telegram', post=lambda: True, file_count=1668, max_files=200)
        self.assertEqual(d.state, Q.REFUSED_TOO_BIG)

    def _wire_bot(self, folders):
        self.open_gate()
        for name, value in (('pending_download_count', 0), ('count_existing_tracks', 0),
                            ('slskd_search', [{}]), ('find_all_folders', folders)):
            self.patch(recover, name, return_value=value)
        self.patch(recover, 'expand_folder', side_effect=lambda f: f)
        self.patch(bot, 'log')
        return self.patch(recover, 'queue_download', return_value=True)

    def test_bot_skips_dump_and_takes_the_real_album(self):
        good = _folder(r'x\Music For You', 4, 4, user='good')
        post = self._wire_bot([_folder(), good])
        ok, msg = bot.process_query(recover, 'Stacy Kidd', 'Music For You')
        self.assertTrue(ok, msg)
        post.assert_called_once_with(good)

    def test_bot_explains_when_only_dumps_exist(self):
        post = self._wire_bot([_folder()])
        ok, msg = bot.process_query(recover, 'Stacy Kidd', 'Music For You')
        self.assertFalse(ok)
        self.assertIn('Nothing usable', msg)
        post.assert_not_called()

    def test_wishlist_drops_dump_and_tries_next(self):
        good = _folder(r'x\Music For You', 4, 4, user='good')
        responses = [{'username': f.username, 'uploadSpeed': 5_000_000, 'files': [
            {**x, 'bitDepth': 16, 'sampleRate': 44100} for x in f.files]}
            for f in (_folder(n=300), good)]
        self.patch(recover, 'expand_folder', side_effect=lambda f: f)
        self.patch(W, 'log')
        with mock.patch.object(W, '_pick_folder', side_effect=lambda r, *a: recover.find_best_folder(r)):
            best = W._pick_usable(responses, 'Stacy Kidd', 'Music For You', recover.MUSIC, None, 'search', 1)
        self.assertEqual(best.username, 'good')

    def test_whole_album_folder_beats_a_single_disc(self):
        def files(d):
            return [{'filename': f'{d}\\{i}.flac', 'size': 1} for i in range(10)]
        r = [{'username': 'split', 'uploadSpeed': 9_000_000, 'files': files(r'x\In Waves\Disc 2')},
             {'username': 'whole', 'uploadSpeed': 600_000, 'files': files(r'x\Jamie xx - In Waves')}]
        self.assertEqual(recover.find_best_folder(r, artist='Jamie xx', album='In Waves').username, 'whole')


class TestCompleteCopyWins(unittest.TestCase):
    @staticmethod
    def _resp(user, directory, n, speed, ext='flac'):
        return {'username': user, 'uploadSpeed': speed, 'files': [
            {'filename': f'{directory}\\{i:02d}.{ext}', 'size': 8_000_000, 'length': 200} for i in range(n)]}

    def _best(self, *responses, artist='introspekt', album='mutant transmissions'):
        return recover.find_best_folder(list(responses), artist=artist, album=album).username

    def test_the_actual_incident(self):
        self.assertEqual(self._best(
            self._resp('one-track', r'Z:\I\Introspekt\(2026) Mutant Transmissions', 1, 4_997_570),
            self._resp('all-eight', r'x\Introspekt\Introspekt - Mutant Transmissions (2026) [WEB FLAC]', 8, 780_843)),
            'all-eight')

    def test_complete_mp3_beats_one_flac(self):
        self.assertEqual(self._best(
            self._resp('flac', r'x\Introspekt\Mutant Transmissions', 1, 9_000_000),
            self._resp('mp3', r'x\Introspekt\Mutant Transmissions', 8, 700_000, 'mp3')), 'mp3')

    def test_fragment_is_still_used_when_alone(self):
        self.assertEqual(self._best(self._resp('only', r'x\Introspekt\Mutant Transmissions', 1, 9_000_000)), 'only')

    def test_big_collection_or_deluxe_does_not_demote_the_album(self):
        album = self._resp('album', r'x\Introspekt\Mutant Transmissions', 10, 9_000_000)
        self.assertEqual(self._best(album, self._resp('dump', r'x\Introspekt\Mutant Transmissions', 90, 600_000)), 'album')
        self.assertEqual(self._best(album, self._resp('deluxe', r'x\Introspekt\Mutant Transmissions', 22, 600_000)), 'album')


class TestOtherRelease(_DB):
    WRONG = ((r'x\Bon Iver \u200e- 22, A Million (2016) (Vinyl 24bit-192kHz) (FLAC)', 'Bon Iver', 'Bon Iver'),
             (r'Music\Burial\Burial - Unholy Sedition', 'Burial', 'Burial'),
             (r'music\Genesis\(1974) The Lamb Lies Down on Broadway [FLAC]', 'Lamb', 'Lamb'),
             (r'music\Olivia Dean\The Art of Loving (2025)', 'Loving', 'LOVING'),
             (r'music\Conducta - The Kiwi Sound (2020)', 'Conducta', "Steezing (feat. Coco & J'Danna)"))
    RIGHT = ((r'music\Bon Iver\Bon Iver - Bon Iver (2011) [FLAC]', 'Bon Iver', 'Bon Iver'),
             (r'music\Interpol\2014 - Interpol', 'Interpol', 'Interpol'),
             (r'music\Joyce Manor\S-T', 'Joyce Manor', 'Joyce Manor'),
             (r'music\Burial\Kindred EP', 'Burial', 'Kindred EP'),
             (r'music\Jeromes Dream - Completed\CD1', 'Jeromes Dream', 'Completed'),
             (r'music\Yoshimura\Green', '\u5409\u6751\u5f18', 'Green'),
             (r'music\Akino Arai\Sora no Niwa', '\u65b0\u5c45\u662d\u4e43', '\u305d\u3089\u306e\u5ead'))

    def test_wrong_and_right_folders(self):
        for case in self.WRONG:
            self.assertTrue(recover.other_release(*case), case)
        for case in self.RIGHT:
            self.assertEqual(recover.other_release(*case), '', case)

    def test_request_searches_again_after_a_wrong_album(self):
        item = {'artist': 'Burial', 'album': 'Burial', 'added_at': 1, 'last_queued': 2, 'kind': 'music'}
        attempt = {'queued_at': 3, 'state': 'completed', 'username': 'u', 'remote_dir': r'x\Burial\Burial - Untrue'}
        parked = {'burial - untrue': [(4, '')]}
        self.assertEqual(W._retry_policy(item, attempt, parked, 10)[0], 'incomplete')
        attempt['remote_dir'] = r'x\Burial\Burial (2006)'
        self.assertNotEqual(W._retry_policy(item, attempt, {}, 10)[0], 'incomplete')

    def test_wrong_album_is_held_at_import_and_right_one_is_not(self):
        self.patch(RI.cfg, 'SCRATCH_ROOT', self.tmp)
        inbox = self.tmp / 'inbox'
        for name, artist, album in (('Burial - Untrue', 'Burial', 'Burial'), ('Kindred EP', 'Burial', 'Kindred EP')):
            (inbox / name).mkdir(parents=True)
            (inbox / name / '1.flac').write_bytes(b'x')
            db.ledger_insert(f'ch:{album}', artist, album, 'wishlist', 'u', 'x\\' + name, 1)
        (inbox / 'Dropped in by hand').mkdir()
        self.patch(RI, 'log')
        self.assertEqual(RI._hold_wrong_albums(inbox, 'r', 0, {'burial - untrue'}), ([], set()))   # still transferring
        held, failed = RI._hold_wrong_albums(inbox, 'r', 0)
        self.assertEqual(failed, set())
        self.assertEqual([h['folder'] for h in held], ['Burial - Untrue'])
        self.assertTrue((self.tmp / '_parked' / 'r' / 'Burial - Untrue' / '1.flac').exists())
        self.assertEqual(sorted(p.name for p in inbox.iterdir()), ['Dropped in by hand', 'Kindred EP'])


class TestWrongAlbumHoldEdges(_DB):
    def _inbox(self, *names):
        self.patch(RI.cfg, 'SCRATCH_ROOT', self.tmp)
        self.patch(RI, 'log')
        inbox = self.tmp / 'inbox'
        for n in names:
            (inbox / n).mkdir(parents=True)
            (inbox / n / '1.flac').write_bytes(b'x')
        return inbox

    def test_odd_characters_do_not_switch_the_check_off(self):
        for name in ('Olivia Dean \u2013 Messy\u2026', 'Olivia Dean \u200e- Messy', 'Olivia Dean - Mess\u00e9 \u6b4c'):
            self.assertTrue(recover.other_release('x\\' + name, 'Raye', 'Escapism'), name)
        self.assertEqual(recover.other_release('x\\Ti\u00ebsto\\Just Be', 'Tiesto', 'Just Be'), '')
        self.assertEqual(recover.other_release('x\\Kiasmos\\Bl\u00f8t', 'Kiasmos', 'Blot'), '')

    def test_same_folder_name_for_two_requests_is_not_held(self):
        inbox = self._inbox('Endgame')
        for n, album in enumerate(('Endgame', 'Another Record')):
            db.ledger_insert(f'k{n}', 'Band', album, 'wishlist', 'u', 'x\\Endgame', 1)
        self.assertEqual(RI._hold_wrong_albums(inbox, 'r', 0), ([], set()))

    def test_busy_name_that_casefold_would_change(self):
        inbox = self._inbox('Stra\u00dfe')
        db.ledger_insert('k', 'Band', 'Other', 'wishlist', 'u', 'x\\Stra\u00dfe', 1)
        self.assertEqual(RI._hold_wrong_albums(inbox, 'r', 0, {'stra\u00dfe'}), ([], set()))

    def test_busy_lock_leaves_requested_folders_for_the_next_run(self):
        inbox = self._inbox('Wrong')
        db.ledger_insert('k', 'Band', 'Other', 'wishlist', 'u', 'x\\Wrong', 1)
        def locked(execute):
            raise SystemExit(2)
        self.patch(RI.reconcile, 'writer_lock', locked)
        self.assertEqual(RI._hold_wrong_albums(inbox, 'r', 0), ([], {'wrong'}))

    def test_failed_move_is_reported_for_skipping(self):
        inbox = self._inbox('Wrong')
        db.ledger_insert('k', 'Band', 'Other', 'wishlist', 'u', 'x\\Wrong', 1)
        (self.tmp / '_parked').write_text('in the way')
        self.assertEqual(RI._hold_wrong_albums(inbox, 'r', 0), ([], {'wrong'}))
        self.assertTrue((inbox / 'Wrong' / '1.flac').exists())


class TestSearchErrorMessage(_DB):
    def test_says_why_and_that_nothing_was_queued(self):
        from pipeline import telegram_bot as bot
        self.patch(bot.recover, 'pending_download_count', lambda: 0)
        self.patch(bot.recover, 'slskd_search', lambda q: None)
        for pending, words in ((None, 'not answering'), (3, 'did not accept')):
            self.patch(bot.slskdq, 'pending_download_count', lambda p=pending: p)
            ok, msg = bot.process_query(bot.recover, 'A', 'B', bot.recover.AUDIOBOOK)
            self.assertFalse(ok)
            self.assertIn(words, msg)
            self.assertIn('Not queued: A - B', msg)


class TestRetryCap(_DB):
    def test_gives_up_and_says_so_once(self):
        db.add_wishlist('GutterFunk', 'Gypsy Woman')
        for _ in range(W.cfg.WISHLIST_MAX_DOWNLOADS):
            rid = db.ledger_insert('ch:g', 'GutterFunk', 'Gypsy Woman', 'wishlist', 'u', 'd', 1)
            db.ledger_set_state(rid, 'completed')
        self.patch(W.wishlist_fulfillment, 'sync_exact_music', return_value=[])
        self.patch(W, 'setup_logging')
        self.patch(W, 'log')
        self.patch(W.parks, 'collect_parks', return_value=[])
        search = self.patch(recover, 'slskd_search')
        W.main([])
        W.main([])
        search.assert_not_called()
        events = [n for n, _ in db.claim_notifications()]
        self.assertEqual([e['event'] for e in events], ['wishlist_gave_up'])
        self.assertIn('Gypsy Woman', bot.render_notification(events[0])[1])
        # asking again starts over
        time.sleep(0.01)
        db.add_wishlist('GutterFunk', 'Gypsy Woman')
        row = db.get_wishlist_pending()[0]
        self.assertEqual(db.wishlist_download_count('GutterFunk', 'Gypsy Woman', row['added_at']), 0)


class TestFragments(unittest.TestCase):
    def _scan(self, folder, tags):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp) / folder
            d.mkdir()
            by_name = {}
            for i, t in enumerate(tags):
                (d / f'{i}.flac').write_bytes(b'x')
                by_name[f'{i}.flac'] = {'artist': 'A', 'album': 'Al', 'title': f't{i}', **t}
            with mock.patch.object(R, '_read_tags', side_effect=lambda p: by_name[os.path.basename(os.fsdecode(p))]):
                return R.scan_folder_to_albumrow(str(d), -1)

    def test_lone_disc_folder_is_an_orphan(self):
        row, meta = self._scan('Disc 2', [{'track': 1}, {'track': 2}])
        self.assertIsNone(row)
        self.assertEqual(meta.reason, 'orphan-disc-folder')

    def test_one_disc_of_three_is_a_fragment(self):
        row, meta = self._scan('Album', [{'track': 1, 'disc': 2, 'disctotal': 3},
                                         {'track': 2, 'disc': 2, 'disctotal': 3}])
        self.assertTrue(meta.is_fragment)
        ident = identity.Identity(key='ch:x', tier=2, confidence=1, review_reason=None, canonical_mbid=None)
        route, reason = R.route(ident, None, meta, None, row, set(), False)
        self.assertEqual(route, 'PARK')
        self.assertIn('1 of 3 discs', reason)
        # wishlist_check recognises incomplete downloads by this prefix
        self.assertTrue(f'PARK: {reason}'.startswith('PARK: orphan-fragment (incomplete'))

    def test_complete_albums_are_not_fragments(self):
        for tags in ([{'track': 1, 'disc': 1, 'disctotal': 1}, {'track': 2, 'disc': 1, 'disctotal': 1}],
                     [{'track': 1, 'disc': 1, 'disctotal': 2}, {'track': 1, 'disc': 2, 'disctotal': 2}],
                     [{'track': 1, 'disctotal': 2}, {'track': 2, 'disctotal': 2}]):
            self.assertFalse(self._scan('Album', tags)[1].is_fragment, tags)

    def test_real_single_is_complete_but_stray_track_is_not(self):
        self.assertFalse(self._scan('Single', [{'track': 1, 'tracktotal': 1}])[1].is_fragment)
        self.assertTrue(self._scan('Stray', [{'track': 1}])[1].is_fragment)
        self.assertTrue(self._scan('Stray', [{'track': 1, 'tracktotal': 9}])[1].is_fragment)


class TestHonestReport(_DB):
    def test_only_what_landed_is_reported(self):
        self.patch(RI.cfg, 'LOG_DIR', self.tmp)
        run = self.tmp / 'reconcile' / 'r'
        run.mkdir(parents=True)
        cands = [('NEW', '/i/landed'), ('NEW', '/i/refused'), ('UPGRADE', '/i/better')]
        (run / 'plan.json').write_text(json.dumps({'candidates': [
            {'route': r, 'candidate': {'path': p}} for r, p in cands]}))
        (run / 'journal.jsonl').write_text('\n'.join(json.dumps(x) for x in [
            {'state': 'DONE', 'op': 'NEW', 'folder': '/i/landed', 'album_id': 1},
            {'state': 'REVIEW', 'op': 'NEW', 'folder': '/i/refused', 'reason': '0-added-beets-dup-skip'},
            {'state': 'PARK', 'op': 'PARK', 'folder': '/i/refused', 'reason': '0-added'},
            {'state': 'PARK', 'op': 'PARK', 'folder': '/i/better', 'reason': 'UPGRADE'}]))
        self.assertEqual(RI._apply_outcomes({}, RI._journal_records('r')), (1, 2))
        self.assertEqual([a['folder'] for a in RI._read_landed('r')], ['landed'])
        self.assertEqual({p['folder']: p['reason'] for p in RI._read_parked('r')},
                         {'refused': '0-added', 'better': RI._UPGRADE_NOTE})


class TestLibraryGuard(_DB):
    def setUp(self):
        super().setUp()
        self.lib = self.tmp / 'lib'
        for a in ('Keep', 'Gone'):
            (self.lib / a).mkdir(parents=True)
            for i in range(3):
                (self.lib / a / f'{i} {a}.flac').write_bytes(b'x' * (i + 1))
        self.patch(G.cfg, 'LIBRARY_ROOT', self.lib)
        self.patch(G, 'INVENTORY', self.tmp / 'inv.json')
        self.patch(G, 'LOSS_LOG', self.tmp / 'loss.jsonl')
        self.patch(G, 'newest_snapshot_with', return_value='/snap')
        self.patch(G, 'print', create=True)
        self.assertEqual(G.main([]), 0)     # baseline

    def _events(self):
        return [n for n, _ in db.claim_notifications()]

    def test_baseline_and_quiet_run_say_nothing(self):
        G.main([])
        self.assertEqual(self._events(), [])

    def test_deleted_album_alerts_once_with_snapshot(self):
        for p in (self.lib / 'Gone').iterdir():
            p.unlink()
        G.main([])
        G.main([])
        ev = self._events()
        self.assertEqual([(e['event'], e['files'], e['albums']) for e in ev], [('library_loss', 3, ['Gone (3)'])])
        self.assertIn('/snap', bot.render_notification(ev[0])[1])

    def test_rename_move_and_retag_are_not_losses(self):
        (self.lib / 'Gone').rename(self.lib / 'Renamed')
        (self.lib / 'Keep' / '0 Keep.flac').write_bytes(b'retagged')
        G.main([])
        self.assertEqual(self._events(), [])

    def test_missing_disk_alerts_and_keeps_the_baseline(self):
        baseline = G.INVENTORY.read_text()
        self.lib.rename(self.tmp / 'unmounted')
        self.assertEqual(G.main([]), 1)
        self.assertEqual([e['event'] for e in self._events()], ['library_guard_problem'])
        self.assertEqual(G.INVENTORY.read_text(), baseline)


if __name__ == '__main__':
    unittest.main()
