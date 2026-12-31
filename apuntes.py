"""Qué apuntes son nuevos, han cambiado o ya no están desde la última vez.

    python apuntes.py CARPETA

Guarda la huella SHA-256 de cada archivo en CARPETA/.apuntes.sqlite.
"""
import hashlib
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

INDEX = ".apuntes.sqlite"


def fingerprint(path):
    digest = hashlib.sha256()
    with open(path, "rb") as file:
        while block := file.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def update(folder):
    """Compara la carpeta con la última vez y la apunta para la próxima."""
    folder = Path(folder)
    now = {path.relative_to(folder).as_posix(): fingerprint(path) for path in folder.rglob("*") if path.is_file() and not path.name.startswith(INDEX)}
    with closing(sqlite3.connect(folder / INDEX)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS apuntes (ruta TEXT PRIMARY KEY, huella TEXT NOT NULL)")
        before = dict(db.execute("SELECT ruta, huella FROM apuntes"))
        gone = sorted(before.keys() - now.keys())
        db.executemany("INSERT OR REPLACE INTO apuntes VALUES (?, ?)", now.items())
        db.executemany("DELETE FROM apuntes WHERE ruta = ?", [(path,) for path in gone])
    return {
        "Nuevo": sorted(now.keys() - before.keys()),
        "Cambiado": sorted(path for path in now.keys() & before.keys() if now[path] != before[path]),
        "Ya no está": gone,
        "Igual": sorted(path for path in now.keys() & before.keys() if now[path] == before[path]),
    }


if __name__ == "__main__":
    if len(sys.argv) != 2 or not Path(sys.argv[1]).is_dir():
        sys.exit(__doc__)
    result = update(sys.argv[1])
    for label in ("Nuevo", "Cambiado", "Ya no está"):
        for path in result[label]:
            print(f"{label}: {path}")
    print(f"{len(result['Igual'])} sin cambios.")
