"""Tests for reconcile_import.py — the scheduled consumer side (download ->
library -> Plex, unattended).

Two layers:
  - _prune_empty_dirs (filesystem, no DB/network): the post-import cleanup that
    keeps the empty source dir left by beets move:yes from re-PARKing every run.
    Encodes: empty+settled is removed, anything with a file is kept, fresh dirs
    and _/.-prefixed dirs are left alone — so it can never lose audio.
  - main() orchestration (reconcile.main + Plex refresh + notification mocked):
    Plex is refreshed ONLY when something landed in the library (NEW/UPGRADE),
    a park never fails the unit, and a reconcile crash does.
"""
import os
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipeline import reconcile_import as RI   # noqa: E402


def _mkdir(root, name, *, files=(), age_min=0.0):
    d = Path(root) / name
    d.mkdir(parents=True, exist_ok=True)
    for fn in files:
        (d / fn).write_text("x", encoding="utf-8")
    if age_min:
        old = time.time() - age_min * 60
        os.utime(d, (old, old))
    return d


class TestPruneEmptyDirs(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.tmp = tempfile.mkdtemp(prefix="ri-prune-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))
        # logging to stdout (no log file) keeps the test hermetic
        RI._log_fh = None

    def test_removes_empty_settled_dir(self):
        d = _mkdir(self.tmp, "Artist - Album", age_min=30)
        n = RI._prune_empty_dirs(Path(self.tmp), min_age_min=10)
        self.assertEqual(n, 1)
        self.assertFalse(d.exists())

    def test_keeps_dir_with_audio(self):
        d = _mkdir(self.tmp, "Has Music", files=("01.flac",), age_min=30)
        n = RI._prune_empty_dirs(Path(self.tmp), min_age_min=10)
        self.assertEqual(n, 0)
        self.assertTrue(d.exists())

    def test_keeps_fresh_empty_dir(self):
        # too young to be a post-import leftover — slskd may be mid-create
        d = _mkdir(self.tmp, "Just Created", age_min=1)
        n = RI._prune_empty_dirs(Path(self.tmp), min_age_min=10)
        self.assertEqual(n, 0)
        self.assertTrue(d.exists())

    def test_skips_underscore_and_dot_dirs(self):
        u = _mkdir(self.tmp, "_graveyard", age_min=30)
        h = _mkdir(self.tmp, ".hidden", age_min=30)
        n = RI._prune_empty_dirs(Path(self.tmp), min_age_min=10)
        self.assertEqual(n, 0)
        self.assertTrue(u.exists())
        self.assertTrue(h.exists())

    def test_empty_with_only_empty_subdirs_is_removed(self):
        d = _mkdir(self.tmp, "Nested", age_min=30)
        (d / "sub").mkdir()
        old = time.time() - 30 * 60
        os.utime(d, (old, old))
        n = RI._prune_empty_dirs(Path(self.tmp), min_age_min=10)
        self.assertEqual(n, 1)
        self.assertFalse(d.exists())

    def test_missing_inbox_is_noop(self):
        self.assertEqual(RI._prune_empty_dirs(Path(self.tmp) / "nope", 10), 0)


class TestMainOrchestration(unittest.TestCase):
    def setUp(self):
        RI._log_fh = None

    def _run(self, summary, rc=0, raises=None, busy=frozenset()):
        with mock.patch.object(RI, "setup_logging"), \
             mock.patch.object(RI, "_ledger_poll", return_value=0) as poll, \
             mock.patch.object(RI, "_busy_dirs", return_value=busy), \
             mock.patch.object(RI, "_prune_empty_dirs", return_value=0), \
             mock.patch.object(RI, "_route_audiobooks", return_value=([], set())), \
             mock.patch.object(RI, "_read_summary", return_value=summary), \
             mock.patch.object(RI, "_plex_refresh", return_value=True) as plex, \
             mock.patch.object(RI.pipeline_db, "push_notification") as notify, \
             mock.patch.object(RI.reconcile, "main") as rmain:
            if raises:
                rmain.side_effect = raises
            else:
                rmain.return_value = rc
            ret = RI.main([])
        return ret, plex, notify, rmain

    def test_refresh_on_new(self):
        ret, plex, notify, _ = self._run({"NEW": 1, "UPGRADE": 0, "PARK": 0, "DUPLICATE": 0})
        self.assertEqual(ret, 0)
        plex.assert_called_once()
        notify.assert_called_once()

    def test_upgrade_is_reported_as_parked(self):
        # the gate parks every UPGRADE, so nothing landed and Plex has no news
        _, plex, notify, _ = self._run({"NEW": 0, "UPGRADE": 2, "PARK": 0, "DUPLICATE": 0})
        plex.assert_not_called()
        self.assertEqual(notify.call_args.kwargs["park"], 2)
        self.assertEqual(notify.call_args.kwargs["upgrade"], 0)

    def test_no_refresh_when_nothing_changed(self):
        ret, plex, notify, _ = self._run({"NEW": 0, "UPGRADE": 0, "PARK": 0, "DUPLICATE": 3})
        self.assertEqual(ret, 0)
        plex.assert_not_called()
        # duplicates-only still notifies? no — only imports or parks are noteworthy
        notify.assert_not_called()

    def test_park_notifies_but_does_not_fail_or_refresh(self):
        ret, plex, notify, _ = self._run({"NEW": 0, "UPGRADE": 0, "PARK": 2, "DUPLICATE": 0}, rc=4)
        self.assertEqual(ret, 0)          # a park is the gate working, not a failure
        plex.assert_not_called()
        notify.assert_called_once()

    def test_reconcile_crash_fails_unit(self):
        ret, plex, _, _ = self._run({}, raises=RuntimeError("locked db"))
        self.assertEqual(ret, 1)
        plex.assert_not_called()

    def test_empty_inbox_is_silent(self):
        ret, plex, notify, _ = self._run({"NEW": 0, "UPGRADE": 0, "PARK": 0, "DUPLICATE": 0})
        self.assertEqual(ret, 0)
        plex.assert_not_called()
        notify.assert_not_called()


class TestBusyShield(unittest.TestCase):
    """The transfer-race guard: a folder slskd is still downloading into must
    never be swept (2026-07-02: one album was sliced into 4 park fragments
    because mtime-settling can't see slskd's between-file quiescence). Busy
    dirs are passed to reconcile as --skip-dir; an unknown busy set (API down)
    skips the whole sweep — unknown is not empty."""

    def setUp(self):
        RI._log_fh = None

    def _main(self, busy):
        with mock.patch.object(RI, "setup_logging"), \
             mock.patch.object(RI, "_ledger_poll", return_value=0), \
             mock.patch.object(RI, "_busy_dirs", return_value=busy), \
             mock.patch.object(RI, "_prune_empty_dirs", return_value=0) as prune, \
             mock.patch.object(RI, "_route_audiobooks", return_value=([], set())), \
             mock.patch.object(RI, "_read_summary", return_value={}), \
             mock.patch.object(RI, "_plex_refresh"), \
             mock.patch.object(RI.pipeline_db, "push_notification"), \
             mock.patch.object(RI.reconcile, "main", return_value=0) as rmain:
            ret = RI.main([])
        return ret, rmain, prune

    def test_busy_dirs_become_skip_dir_args(self):
        ret, rmain, prune = self._main({"journey live", "cool kids"})
        self.assertEqual(ret, 0)
        argv = rmain.call_args[0][0]
        self.assertEqual(sum(a.startswith("--skip-dir=") for a in argv), 2)
        self.assertIn("--skip-dir=journey live", argv)
        self.assertIn("--skip-dir=cool kids", argv)
        # prune also receives the shield
        self.assertEqual(prune.call_args[0][2], {"journey live", "cool kids"})

    def test_unknown_busy_set_skips_sweep_without_failing(self):
        ret, rmain, prune = self._main(None)
        self.assertEqual(ret, 0)          # skipped, not failed — timer retries
        rmain.assert_not_called()
        prune.assert_not_called()

    def test_empty_busy_set_sweeps_normally(self):
        ret, rmain, _ = self._main(set())
        self.assertEqual(ret, 0)
        rmain.assert_called_once()
        self.assertFalse(any(a.startswith("--skip-dir") for a in rmain.call_args[0][0]))

    def test_busy_dirs_helper_none_on_api_error(self):
        with mock.patch("pipeline.slskdq.busy_local_dirs",
                        side_effect=ConnectionError("slskd down")):
            self.assertIsNone(RI._busy_dirs())

    def test_prune_skips_busy_dir(self):
        import tempfile
        tmp = tempfile.mkdtemp(prefix="ri-busy-")
        self.addCleanup(lambda: __import__("shutil").rmtree(tmp, ignore_errors=True))
        active = _mkdir(tmp, "Active Album", age_min=30)     # empty AND settled
        stale = _mkdir(tmp, "Done Album", age_min=30)
        n = RI._prune_empty_dirs(Path(tmp), min_age_min=10, busy={"active album"})
        self.assertEqual(n, 1)
        self.assertTrue(active.exists())   # shielded despite being empty+old
        self.assertFalse(stale.exists())


class TestLedgerPoll(unittest.TestCase):
    """The scheduled ledger poll: rows settle on their own each run, and a
    slskd/API failure degrades to a warning — it must never fail the unit
    (in-library-at-admit is authoritative, a missed poll can't dup)."""

    def setUp(self):
        RI._log_fh = None

    def test_main_polls_ledger_every_run(self):
        with mock.patch.object(RI, "setup_logging"), \
             mock.patch.object(RI, "_ledger_poll", return_value=0) as poll, \
             mock.patch.object(RI, "_prune_empty_dirs", return_value=0), \
             mock.patch.object(RI, "_route_audiobooks", return_value=([], set())), \
             mock.patch.object(RI, "_read_summary", return_value={}), \
             mock.patch.object(RI, "_plex_refresh"), \
             mock.patch.object(RI.pipeline_db, "push_notification"), \
             mock.patch.object(RI.reconcile, "main", return_value=0):
            self.assertEqual(RI.main([]), 0)
        poll.assert_called_once()

    def test_poll_transitions_are_counted(self):
        changes = [(1, "ch:abc", "queued", "failed"),
                   (2, "mbrg:def", "downloading", "completed")]
        with mock.patch("pipeline.slskdq.poll", return_value=changes) as p:
            self.assertEqual(RI._ledger_poll(), 2)
        p.assert_called_once_with(execute=True)

    def test_poll_failure_is_nonfatal(self):
        with mock.patch("pipeline.slskdq.poll",
                        side_effect=ConnectionError("slskd down")):
            self.assertEqual(RI._ledger_poll(), 0)



class TestAudiobookRouting(unittest.TestCase):
    """Audiobooks leave the inbox BEFORE the music gate (regression:
    promote_ready.py's routing was lost in the 2026-07-02 cleanup, so The
    Silmarillion was imported into the music library on 2026-12-16)."""

    def setUp(self):
        import tempfile
        RI._log_fh = None
        self.tmp = Path(tempfile.mkdtemp(prefix="ri-ab-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))
        self.inbox = self.tmp / "inbox"
        self.inbox.mkdir()
        lock = mock.patch.object(RI.reconcile, "RECON_DURABLE", self.tmp / "durable")
        lock.start(); self.addCleanup(lock.stop)
        notify = mock.patch.object(RI.pipeline_db, "push_notification")
        self.notify = notify.start(); self.addCleanup(notify.stop)

    def _folder(self, name, files=("01.flac", "02.flac"), age_min=30):
        d = self.inbox / name
        d.mkdir()
        old = time.time() - age_min * 60
        for fn in files:
            f = d / fn
            f.write_bytes(b"audio")
            os.utime(f, (old, old))
        return d

    def _route(self, verdict, busy=(), route=None):
        det = verdict if callable(verdict) else (lambda files: verdict)
        with mock.patch.object(RI.audiobook, "looks_like_audiobook", side_effect=det), \
             mock.patch.object(RI.audiobook, "route_audiobook",
                               side_effect=route or (lambda f, files: Path("/ab") / f.name)) as r:
            routed, failed = RI._route_audiobooks(self.inbox, 10, busy)
        return routed, failed, r

    def test_audiobook_is_routed_and_notified(self):
        self._folder("The Silmarillion, Volume 1")
        routed, failed, r = self._route((True, "mb-releasetype=audiobook"))
        self.assertEqual([x["folder"] for x in routed], ["The Silmarillion, Volume 1"])
        self.assertEqual(failed, set())
        r.assert_called_once()
        self.assertEqual(self.notify.call_args[0][0], "audiobook_routed")

    def test_music_is_left_for_the_gate(self):
        d = self._folder("Some Band - Some Album")
        routed, failed, r = self._route((False, "no-signals"))
        self.assertEqual(routed, [])
        r.assert_not_called()
        self.assertTrue(d.exists())
        self.notify.assert_not_called()

    def test_busy_and_unsettled_and_hidden_dirs_are_not_probed(self):
        self._folder("Active Download")
        self._folder("Fresh Folder", age_min=1)
        self._folder("_graveyard")
        seen = []
        def det(files):
            seen.append(files[0].parent.name)
            return (True, "x")
        self._route(det, busy={"active download"})
        self.assertEqual(seen, [])

    def test_sidecars_and_empty_files_are_ignored(self):
        d = self._folder("Mac Copy", files=("._01.flac", "cover.jpg"))
        (d / "02.flac").touch()
        os.utime(d / "02.flac", (time.time() - 1800,) * 2)
        routed, _, r = self._route((True, "x"))
        self.assertEqual(routed, [])
        r.assert_not_called()

    def test_failed_route_is_reported_for_skip(self):
        self._folder("Broken Book")
        def boom(f, files):
            raise OSError("disk full")
        routed, failed, _ = self._route((True, "x"), route=boom)
        self.assertEqual(routed, [])
        self.assertEqual(failed, {"broken book"})

    def test_detector_crash_falls_through_to_music_gate(self):
        self._folder("Weird Tags")
        def det(files):
            raise ValueError("bad tag")
        routed, failed, r = self._route(det)
        self.assertEqual((routed, failed), ([], set()))
        r.assert_not_called()

    def test_lock_held_skips_routing_without_failing(self):
        self._folder("Some Book")
        with mock.patch.object(RI.reconcile, "writer_lock", side_effect=SystemExit(2)):
            routed, failed, r = self._route((True, "x"))
        self.assertEqual((routed, failed), ([], set()))
        r.assert_not_called()

    def test_main_routes_before_gate_and_skips_failures(self):
        order = []
        with mock.patch.object(RI, "setup_logging"), \
             mock.patch.object(RI, "_ledger_poll", return_value=0), \
             mock.patch.object(RI, "_busy_dirs", return_value={"active"}), \
             mock.patch.object(RI, "_prune_empty_dirs", return_value=0), \
             mock.patch.object(RI, "_route_audiobooks",
                               side_effect=lambda *a: order.append("route") or ([], {"broken book"})), \
             mock.patch.object(RI, "_read_summary", return_value={}), \
             mock.patch.object(RI, "_plex_refresh"), \
             mock.patch.object(RI.reconcile, "main",
                               side_effect=lambda argv: order.append("gate") or 0) as rmain:
            self.assertEqual(RI.main([]), 0)
        self.assertEqual(order, ["route", "gate"])
        argv = rmain.call_args[0][0]
        self.assertIn("--skip-dir=broken book", argv)
        self.assertIn("--skip-dir=active", argv)

    def test_dash_named_folder_cannot_inject_an_option(self):
        # a remote peer can name a folder "--execute" or "--db=/x"; it must
        # reach reconcile's parser as a --skip-dir VALUE, never as an option
        import argparse
        ap = argparse.ArgumentParser()
        ap.add_argument("--skip-dir", action="append", default=[])
        ap.add_argument("--db", default="real.db")
        with mock.patch.object(RI, "setup_logging"), \
             mock.patch.object(RI, "_ledger_poll", return_value=0), \
             mock.patch.object(RI, "_busy_dirs", return_value={"--db=/evil"}), \
             mock.patch.object(RI, "_prune_empty_dirs", return_value=0), \
             mock.patch.object(RI, "_route_audiobooks", return_value=([], {"--execute"})), \
             mock.patch.object(RI, "_read_summary", return_value={}), \
             mock.patch.object(RI.reconcile, "main", return_value=0) as rmain:
            RI.main([])
        argv = [a for a in rmain.call_args[0][0] if a.startswith("--skip-dir")]
        ns = ap.parse_args(argv)
        self.assertEqual(sorted(ns.skip_dir), ["--db=/evil", "--execute"])
        self.assertEqual(ns.db, "real.db")


if __name__ == "__main__":
    unittest.main()
