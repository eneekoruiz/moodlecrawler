import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "legacy_crawlers")]

import apuntes
import refactored_crawler as crawler


class Folder(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name)

    def write(self, name, content):
        path = self.folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


class Changes(Folder):
    def test_new_changed_same_and_gone(self):
        self.write("Redes/tema 1.pdf", b"uno")
        self.write("Redes/año.pdf", b"dos")
        self.assertEqual(apuntes.update(self.folder), {"Nuevo": ["Redes/año.pdf", "Redes/tema 1.pdf"], "Cambiado": [], "Ya no está": [], "Igual": []})
        self.write("Redes/tema 1.pdf", b"UNO")  # mismo tamaño: solo la huella lo nota
        (self.folder / "Redes/año.pdf").unlink()
        self.assertEqual(apuntes.update(self.folder), {"Nuevo": [], "Cambiado": ["Redes/tema 1.pdf"], "Ya no está": ["Redes/año.pdf"], "Igual": []})
        self.assertEqual(apuntes.update(self.folder)["Igual"], ["Redes/tema 1.pdf"])


class Response:
    def __init__(self, content, sized):
        self.content = content
        self.headers = {"content-type": "application/pdf", **({"content-length": str(len(content))} if sized else {})}

    def iter_content(self, chunk_size):
        yield self.content


class Download(Folder):
    def download(self, content, sized):
        with patch.object(crawler, "smart_get", return_value=Response(content, sized)), patch("builtins.print"):
            crawler.download_file(None, "https://example.com/tema", str(self.folder), "tema")
        return sorted(path.name for path in self.folder.iterdir())

    def test_the_same_file_is_never_saved_twice(self):
        for sized in (True, False):
            with self.subTest(sized=sized):
                self.assertEqual(self.download(b"uno", sized), ["tema.pdf"])
                self.assertEqual(self.download(b"uno", sized), ["tema.pdf"])

    def test_a_new_version_does_not_overwrite_the_old_one(self):
        self.download(b"uno", False)
        for _ in range(2):
            self.assertEqual(self.download(b"nueva", False), ["tema (1).pdf", "tema.pdf"])

    def test_a_cut_download_leaves_nothing_behind(self):
        with patch.object(Response, "iter_content", side_effect=ConnectionError("cortada")):
            self.assertEqual(self.download(b"uno", True), [])


if __name__ == "__main__":
    unittest.main()
