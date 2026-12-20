import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pipeline import db, identity, lookalike, slskdq


def row(artist, album, folder=''):
    items = [{'path': f'{folder}/01 x.flac'}] if folder else []
    return identity.AlbumRow(1, artist, album, 0, '', '', items)


class LookalikeTests(unittest.TestCase):
    def assertHeld(self, artist, album, *owned):
        self.assertTrue(lookalike.find(artist, album, [row(*owned)]), (artist, album, owned))

    def assertClear(self, artist, album, *owned):
        self.assertFalse(lookalike.find(artist, album, [row(*owned)]), (artist, album, owned))

    def test_blank_artist_and_format_suffix(self):
        self.assertHeld('Pat Metheny Group', 'The Road to You', '', 'The Road to You [FLAC]')

    def test_other_artist_credit_or_script(self):
        self.assertHeld('MARINA', 'Electra Heart', 'Marina and The Diamonds', 'Electra Heart (Deluxe Version)')
        self.assertHeld('Ryuichi Sakamoto', 'Left Handed Dream', '坂本龍一', 'Left Handed Dream')

    def test_longer_official_title(self):
        self.assertHeld('Akira Yamaoka', 'Silent Hill 2 Original Soundtrack',
                        'Akira Yamaoka', 'Silent Hill 2: Original Video Game Soundtrack')

    def test_blank_title_falls_back_to_folder(self):
        self.assertHeld('Some Band', 'Quarters', 'Some Band', '', 'Some Band/Quarters (2015)')

    def test_split_where_the_artists_are_the_title(self):
        self.assertHeld('Raein', 'Loma Prieta _ Raein (Deathwish)', 'Loma Prieta', 'Loma Prieta / Raein Split')

    def test_different_volume_or_sequel_is_clear(self):
        self.assertClear('Modeselektor', 'Modeselektion Vol. 04', 'Modeselektor', 'Modeselektion Vol. 01')
        self.assertClear('Liberato', 'Liberato', 'LIBERATO', 'LIBERATO III')
        self.assertClear('Various Artists', "Now That's What I Call Music! 69",
                         'Various Artists', "Now That's What I Call Music! 30")

    def test_unrelated_artist_needs_the_same_title(self):
        self.assertClear('ZULI', 'Terminal', 'At the Gates', 'Terminal Spirit Disease')
        self.assertClear('The Stone Roses', 'Greatest Hits', 'Nadja', 'Greatest Hits')

    def test_japanese_voiced_marks_are_kept(self):
        self.assertClear('A', 'がらす', 'A', 'からす')


class GateHoldTests(unittest.TestCase):
    def setUp(self):
        library = [row('', 'The Road to You [FLAC]')]
        patcher = mock.patch.object(slskdq, '_library_albums', return_value=library)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_held_until_approved(self):
        with mock.patch.object(lookalike, 'is_approved', return_value=False):
            reason = slskdq.review_reason('Pat Metheny Group', 'The Road to You')
        self.assertIn('--approve', reason)
        with mock.patch.object(lookalike, 'is_approved', return_value=True):
            self.assertIsNone(slskdq.review_reason('Pat Metheny Group', 'The Road to You'))

    def test_approval_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(db, 'DB_DIR', Path(tmp)), \
                mock.patch.object(db, 'DB_PATH', Path(tmp) / 'p.db'):
            self.assertFalse(lookalike.is_approved('k'))
            lookalike.approve('k', 'a', 'b')
            self.assertTrue(lookalike.is_approved('k'))


if __name__ == '__main__':
    unittest.main()
