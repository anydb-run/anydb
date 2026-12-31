"""Check the published rows and regenerate all ranges without external dictionaries."""

from hashlib import sha256
import unittest

from gen_table import OUT_DIR, build_fold_map, render, tables


class GeneratedTables(unittest.TestCase):
  def rows(self, pattern, digest):
    # Hash the original, ordered row lines, excluding module headers and delimiters.
    lines = []
    for path in sorted(OUT_DIR.glob(pattern)):
      text = path.read_text(encoding="utf-8")
      lines.extend(line for line in text.splitlines(keepends=True) if line.startswith("  ("))
    self.assertEqual(sha256("".join(lines).encode()).hexdigest(), digest, pattern)
    return lines

  def test_offline_regeneration(self):
    # Reuse only the pinned OpenCC and Snowball outputs. Rebuild the Unicode folds.
    tc = self.rows("tc_*.rs", "4a1f60b59025a5bc99f05c0b1ae18e81f1863d57edf6b7122e46ce9e65c6c394")
    cues = self.rows("cue_*.rs", "bf714d04dd38edd7668b78f4547e17128ba98bbf7ddd69a197965dcef55d04db")
    self.rows("fold.rs", "3be975d443e6a62799015fcf04c5b072d313ce393650b332cea238d21b84f17b")

    def pair(line):
      return tuple(chr(int(part.split("}")[0], 16)) for part in line.split("{")[1:])

    def cue(line):
      return line.split('"')[1], line.split("::")[1].split(")")[0]

    expected = dict(tables(list(map(pair, tc)), build_fold_map(), list(map(cue, cues))))
    files = {path.stem: path.read_text(encoding="utf-8") for path in OUT_DIR.glob("*.rs")}
    self.assertEqual(files.keys(), expected.keys())
    for name, content in expected.items():
      self.assertEqual(files[name], content, name)

  def test_invalid_ranges(self):
    for entries in ([], [("a", "b"), ("a", "c")], [("b", "c"), ("a", "b")]):
      with self.assertRaises(ValueError):
        list(render("fold", entries))
    with self.assertRaises(ValueError):
      list(render("fold", [(chr(i), "a") for i in range(797)]))


if __name__ == "__main__":
  unittest.main()
