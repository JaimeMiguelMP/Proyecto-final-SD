from contextlib import contextmanager
from pathlib import Path
import sqlite3

from init_db import DEFAULT_SCHEMA

TABLAS_ORDEN = ("sucursal", "articulo", "cliente", "unidad", "venta")


class BaseLocal:
    def __init__(self, ruta, directorio):
        self.ruta = Path(ruta)
        self.ruta.parent.mkdir(parents=True, exist_ok=True)
        with self.conexion() as db:
            db.execute("PRAGMA journal_mode = WAL")
            db.executescript(Path(DEFAULT_SCHEMA).read_text(encoding="utf-8"))
        with self.transaccion() as db:
            ids = set(directorio)
            db.executemany(
                "DELETE FROM sucursal WHERE id_sucursal = ?",
                (
                    (fila[0],)
                    for fila in db.execute("SELECT id_sucursal FROM sucursal")
                    if fila[0] not in ids
                ),
            )
            # Un directorio idéntico en cada réplica configura el mismo estado inicial.
            db.execute("UPDATE sucursal SET alias = '@' || id_sucursal, ip = '@' || id_sucursal")
            db.executemany(
                """
                INSERT INTO sucursal (id_sucursal, alias, ip, capacidad_max)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(id_sucursal) DO UPDATE SET
                    alias = excluded.alias, ip = excluded.ip, capacidad_max = excluded.capacidad_max
                """,
                (
                    (
                        nid,
                        info["alias"],
                        info["ip"] if "puerto" not in info else f'{info["ip"]}:{info["puerto"]}',
                        info.get("capacidad_max", 10),
                    )
                    for nid, info in sorted(directorio.items())
                ),
            )

    @contextmanager
    def conexion(self):
        db = sqlite3.connect(self.ruta, isolation_level=None, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("PRAGMA synchronous = FULL")
            yield db
        finally:
            db.close()

    @contextmanager
    def transaccion(self):
        with self.conexion() as db:
            db.execute("BEGIN IMMEDIATE")
            with db:
                yield db

    def exportar_bd(self):
        with self.conexion() as db:
            return {
                tabla: [dict(fila) for fila in db.execute(f"SELECT * FROM {tabla}").fetchall()]
                for tabla in TABLAS_ORDEN
            }

    def importar_bd(self, tablas):
        if not tablas:
            return
        with self.conexion() as db:
            db.execute("PRAGMA foreign_keys = OFF")
            db.execute("BEGIN IMMEDIATE")
            try:
                for tabla in reversed(TABLAS_ORDEN):
                    db.execute(f"DELETE FROM {tabla}")
                for tabla in TABLAS_ORDEN:
                    filas = tablas.get(tabla, [])
                    if not filas:
                        continue
                    columnas = list(filas[0].keys())
                    placeholders = ", ".join("?" for _ in columnas)
                    cols_sql = ", ".join(columnas)
                    sql = f"INSERT INTO {tabla} ({cols_sql}) VALUES ({placeholders})"
                    db.executemany(sql, [tuple(fila[c] for c in columnas) for fila in filas])
                db.execute("COMMIT")
            except Exception:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
            finally:
                db.execute("PRAGMA foreign_keys = ON")