"""Capa de acceso a datos SQLite transaccional por nodo.

Administra conexiones con integridad referencial (foreign_keys=ON), modo WAL para
lecturas concurrentes, transacciones ACID con bloqueo inmediato (BEGIN IMMEDIATE)
y volcado/restauración consistente para sincronizar nodos que se recuperan.
"""

from contextlib import contextmanager
from pathlib import Path
import sqlite3

from init_db import DEFAULT_SCHEMA

# Orden topológico para respetar llaves foráneas al exportar e importar la BD completa
TABLAS_ORDEN = ("sucursal", "articulo", "cliente", "unidad", "venta")


class BaseLocal:
    """Encapsula la réplica SQLite local de una sucursal."""

    def __init__(self, ruta, directorio):
        """Inicializa el esquema y alinea la tabla sucursal con directory.json."""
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
            # Evita colisiones temporales de UNIQUE(alias/ip) al actualizar el directorio en lote.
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
        """Abre una conexión SQLite con durabilidad completa y llaves foráneas activas."""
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
        """Ejecuta un bloque dentro de una transacción exclusiva (BEGIN IMMEDIATE)."""
        with self.conexion() as db:
            db.execute("BEGIN IMMEDIATE")
            with db:
                yield db

    def exportar_bd(self):
        """Serializa las 5 tablas dentro de una sola instantánea consistente (BEGIN DEFERRED)."""
        with self.conexion() as db:
            # Una única transacción de lectura en modo WAL garantiza que las 5 tablas
            # correspondan exactamente al mismo instante lógico sin escrituras intermedias.
            db.execute("BEGIN DEFERRED")
            try:
                tablas = {
                    tabla: [dict(fila) for fila in db.execute(f"SELECT * FROM {tabla}").fetchall()]
                    for tabla in TABLAS_ORDEN
                }
                # También copiar los contadores: pueden superar al último ID visible.
                tablas["_secuencias"] = [dict(fila) for fila in db.execute(
                    "SELECT name, seq FROM sqlite_sequence ORDER BY name"
                )]
                return tablas
            finally:
                if db.in_transaction:
                    db.execute("ROLLBACK")

    def importar_bd(self, tablas):
        """Reemplaza atómicamente el estado local y valida llaves foráneas antes del COMMIT."""
        if not tablas:
            return
        with self.conexion() as db:
            # Se desactivan temporalmente las FK para vaciar y recargar tablas en una sola transacción.
            db.execute("PRAGMA foreign_keys = OFF")
            db.execute("BEGIN IMMEDIATE")
            try:
                for tabla in reversed(TABLAS_ORDEN):
                    db.execute(f"DELETE FROM {tabla}")
                db.execute("DELETE FROM sqlite_sequence WHERE name IN ('articulo', 'cliente', 'unidad', 'venta')")
                for tabla in TABLAS_ORDEN:
                    filas = tablas.get(tabla, [])
                    if not filas:
                        continue
                    columnas = list(filas[0].keys())
                    placeholders = ", ".join("?" for _ in columnas)
                    cols_sql = ", ".join(columnas)
                    sql = f"INSERT INTO {tabla} ({cols_sql}) VALUES ({placeholders})"
                    db.executemany(sql, [tuple(fila[c] for c in columnas) for fila in filas])
                if "_secuencias" in tablas:
                    db.execute("DELETE FROM sqlite_sequence WHERE name IN ('articulo', 'cliente', 'unidad', 'venta')")
                    db.executemany("INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)", (
                        (fila["name"], fila["seq"]) for fila in tablas["_secuencias"]
                        if fila["name"] in TABLAS_ORDEN
                    ))
                # Verifica integridad referencial completa antes de confirmar la importación.
                if db.execute("PRAGMA foreign_key_check").fetchall():
                    raise ValueError("Instantánea inconsistente: violación de llaves foráneas")
                db.execute("COMMIT")
            except Exception:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
            finally:
                db.execute("PRAGMA foreign_keys = ON")
