"""Capa de acceso a datos SQLite transaccional por nodo.

Administra conexiones con integridad referencial (foreign_keys=ON), modo WAL para
lecturas concurrentes, transacciones ACID con bloqueo inmediato (BEGIN IMMEDIATE)
y volcado/restauración consistente para sincronizar nodos que se recuperan.
"""

from contextlib import contextmanager
from pathlib import Path
import hashlib
import json
import sqlite3

from init_db import DEFAULT_SCHEMA

# Orden topológico para respetar llaves foráneas al exportar e importar la BD completa
TABLAS_ORDEN = ("sucursal", "articulo", "cliente", "unidad", "venta")


def huella_estado(tablas):
    """Identifica los datos y sus contadores; la promesa de elección no cambia el contenido."""
    datos = {k: v for k, v in tablas.items() if k != "_estado"}
    return hashlib.sha256(json.dumps(datos, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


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
            db.execute("""CREATE TABLE IF NOT EXISTS replica_control (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                promesa TEXT NOT NULL, aceptada TEXT NOT NULL, indice INTEGER NOT NULL
            )""")
            db.execute("INSERT OR IGNORE INTO replica_control VALUES (1, '[0,0]', '[0,0]', 0)")
            self._migrar_ventas(db)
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

    @staticmethod
    def _migrar_ventas(db):
        """Conserva el producto vendido al actualizar una base o importar una copia anterior."""
        columnas = {fila[1] for fila in db.execute("PRAGMA table_info(venta)")}
        for nombre, tipo in (("articulo_nombre", "TEXT"), ("precio_unitario", "REAL")):
            if nombre not in columnas:
                db.execute(f"ALTER TABLE venta ADD COLUMN {nombre} {tipo}")
        # Las ventas anteriores se completan una vez con el catálogo disponible.
        db.execute("""
            UPDATE venta SET
                articulo_nombre = COALESCE(articulo_nombre, (
                    SELECT a.nombre FROM unidad u JOIN articulo a ON a.id_articulo = u.id_articulo
                    WHERE u.id_unidad = venta.id_unidad
                )),
                precio_unitario = COALESCE(precio_unitario, (
                    SELECT a.precio FROM unidad u JOIN articulo a ON a.id_articulo = u.id_articulo
                    WHERE u.id_unidad = venta.id_unidad
                ))
            WHERE articulo_nombre IS NULL OR precio_unitario IS NULL
        """)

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
                return self._exportar(db)
            finally:
                if db.in_transaction:
                    db.execute("ROLLBACK")

    @staticmethod
    def _estado(db):
        fila = db.execute("SELECT promesa, aceptada, indice FROM replica_control WHERE id=1").fetchone()
        return {"promesa": json.loads(fila[0]), "aceptada": json.loads(fila[1]), "indice": fila[2]}

    def estado_replica(self):
        with self.conexion() as db:
            return self._estado(db)

    def _exportar(self, db):
        tablas = {tabla: [dict(fila) for fila in db.execute(f"SELECT * FROM {tabla} ORDER BY 1")]
                  for tabla in TABLAS_ORDEN}
        tablas["_secuencias"] = [dict(f) for f in db.execute("SELECT name, seq FROM sqlite_sequence ORDER BY name")]
        tablas["_estado"] = dict(self._estado(db), huella=huella_estado(tablas))
        return tablas

    def prometer_lider(self, balota):
        """Guarda la promesa ANTES de responder: ya no aceptará líderes anteriores."""
        with self.transaccion() as db:
            if balota < self._estado(db)["promesa"]:
                raise ValueError("Hay una elección más reciente.")
            db.execute("UPDATE replica_control SET promesa=? WHERE id=1", (json.dumps(balota),))
            return self._exportar(db)

    def registrar_operacion(self, db, registro):
        """Operación y avance se guardan en la MISMA transacción SQLite."""
        actual = self._estado(db)
        if actual["promesa"] != registro["balota"] or actual["indice"] != registro["indice_base"]:
            raise ValueError("Cambió el coordinador o el estado de la réplica. Vuelve a consultar.")
        db.execute("UPDATE replica_control SET aceptada=?, indice=indice+1 WHERE id=1",
                   (json.dumps(registro["balota"]),))

    def _importar(self, db, tablas):
        for tabla in reversed(TABLAS_ORDEN):
            db.execute(f"DELETE FROM {tabla}")
        db.execute("DELETE FROM sqlite_sequence WHERE name IN ('articulo', 'cliente', 'unidad', 'venta')")
        for tabla in TABLAS_ORDEN:
            filas = tablas[tabla]
            if filas:
                columnas = list(filas[0])
                sql = f"INSERT INTO {tabla} ({', '.join(columnas)}) VALUES ({', '.join('?' for _ in columnas)})"
                db.executemany(sql, [tuple(f[c] for c in columnas) for f in filas])
        if "_secuencias" in tablas:
            db.execute("DELETE FROM sqlite_sequence WHERE name IN ('articulo', 'cliente', 'unidad', 'venta')")
            db.executemany("INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)", (
                (f["name"], f["seq"]) for f in tablas["_secuencias"] if f["name"] in TABLAS_ORDEN
            ))
        self._migrar_ventas(db)

    def importar_bd(self, tablas):
        """Importación local para preparación; la red utiliza aceptar_estado con sus controles."""
        with self.transaccion() as db:
            self._importar(db, tablas)

    def aceptar_estado(self, tablas, balota):
        """Rechaza copias tardías dentro de la transacción que importa los datos."""
        entrante = tablas["_estado"]
        if entrante["huella"] != huella_estado(tablas):
            raise ValueError("La copia no coincide con su huella.")
        with self.transaccion() as db:
            actual = self._exportar(db)["_estado"]
            if balota < actual["promesa"] or entrante["indice"] < actual["indice"]:
                raise ValueError("Copia antigua: ya existe una elección u operación posterior.")
            if entrante["indice"] == actual["indice"] and entrante["huella"] != actual["huella"]:
                if balota <= actual["aceptada"]:
                    raise ValueError("Dos contenidos distintos para la misma operación y elección.")
            if entrante["huella"] != actual["huella"]:
                self._importar(db, tablas)
            db.execute("UPDATE replica_control SET promesa=?, aceptada=?, indice=? WHERE id=1",
                       (json.dumps(balota), json.dumps(balota), entrante["indice"]))
