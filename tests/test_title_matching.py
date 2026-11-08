"""
Tests for numeric-title matching and the CJK title-prefix fallback.

Run: python3 -m unittest tests.test_title_matching
"""
import unittest

from pipeline import recover as r


def _resp(user, directory, n, speed=5_000_000):
    return {"username": user, "uploadSpeed": speed, "files": [
        {"filename": f"{directory}\\{i:02d} - Track.flac", "size": 30_000_000,
         "bitRate": 900, "sampleRate": 44100, "bitDepth": 16}
        for i in range(1, n + 1)
    ]}


class NumericTitleTests(unittest.TestCase):

    def test_sequel_number_is_kept_for_album_tokens(self):
        self.assertIn("3", r._tokens("drag-on dragoon 3", keep_numbers=True))
        self.assertNotIn("3", r._tokens("drag-on dragoon 3"))
        self.assertNotIn("2014", r._tokens("Album 2014", keep_numbers=True))

    def test_sequel_beats_other_release_with_artist_in_name(self):
        chips = _resp("red_book", "s\\monaca - DRAG-ON DRAGOON Chips Music - Square Enix (2013) [FLAC]", 25, speed=9_000_000)
        ost = _resp("Jezulkim", "M\\MONACA\\2014 - DRAG-ON DRAGOON 3 Original Soundtrack [SQEX-10414~5]", 53)
        folders = r.find_all_folders([chips, ost], artist="monaca", album="drag-on dragoon 3")
        self.assertEqual(folders[0].username, "Jezulkim")

    def test_year_in_album_is_still_ignored(self):
        self.assertEqual(r._tokens("Blue 1971", keep_numbers=True), {"blue"})


class TitlePrefixTests(unittest.TestCase):

    def test_cuts_before_first_quote_bracket(self):
        self.assertEqual(
            r.title_prefix_album("それは、鳴り響く世界から現実的な音を『歌』おうとする思考。"),
            "それは、鳴り響く世界から現実的な音を")

    def test_not_applied_to_latin_or_unbracketed_titles(self):
        self.assertEqual(r.title_prefix_album("Kind of Blue (Legacy Edition)"), "")
        self.assertEqual(r.title_prefix_album("それは鳴り響く世界"), "")

    def test_too_short_prefix_skipped(self):
        self.assertEqual(r.title_prefix_album("歌『あ』う"), "")


if __name__ == "__main__":
    unittest.main()
