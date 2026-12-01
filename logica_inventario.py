"""
    Capa de integración (puente) entre NodoCluster y los módulos de negocio sobre SQLite.
    
    Traduce las operaciones consensuadas en llamadas a inventario, clientes, ventas y
    redistribución, provee los callbacks requeridos por cluster.py y expone consultas
    de solo lectura para la interfaz de consola.
"""

import sqlite3
import threading

from clientes import actualizar_cliente, consultar_clientes, guardar_cliente
from cluster import obtener_timestamp
from inventario import actualizar_articulo, agregar_articulo, consultar_articulos, consultar_inventario
from redistribucion import recuperar_sucursal, redistribuir_caida
from ventas import comprar_unidad

# Mapa de operaciones permitidas dentro del protocolo de consenso distribuido
OPERACIONES = {
    "AGREGAR_ARTICULO": agregar_articulo,
    "ACTUALIZAR_ARTICULO": actualizar_articulo,
    "CREAR_CLIENTE": guardar_cliente,
    "ACTUALIZAR_CLIENTE": actualizar_cliente,
    "COMPRAR_UNIDAD": comprar_unidad,
    "REDISTRIBUIR_CAIDA": redistribuir_caida,
    "DEVOLVER_ARTICULOS": recuperar_sucursal,
    "PRUEBA_PING": lambda db, datos, fecha: {"ok": True},
}


class LogicaInventario:
    """Conecta la base de datos local con los eventos de consenso y tolerancia a fallas."""

    def __init__(self, base):
        """Recibe una instancia de BaseLocal (db_manager.py)."""
        self.base = base
        self.nodo = None

    def conectar_nodo(self, nodo):
        """Asocia la instancia de NodoCluster para poder disparar operaciones ante fallas/recuperaciones."""
        self.nodo = nodo

    def callbacks(self):
        """Devuelve el diccionario de hooks que consume NodoCluster."""
        return {
            "validar_operacion": self.validar_operacion,
            "aplicar_operacion": self.aplicar_operacion,
            "exportar_bd": self.base.exportar_bd,
            "importar_bd": self.base.importar_bd,
            "estado_replica": self.base.estado_replica,
            "prometer_lider": self.base.prometer_lider,
            "aceptar_estado": self.base.aceptar_estado,
            "obtener_nodos_caidos": self.obtener_nodos_caidos,
            "on_nodo_caido": self.on_nodo_caido,
            "on_nodo_recuperado": self.on_nodo_recuperado,
        }

    # ------------------------------------------------------------------
    # Callbacks de consenso y sincronización
    # ------------------------------------------------------------------
    def validar_operacion(self, operacion, payload):
        """Simula la operación dentro de una transacción con ROLLBACK para emitir VOTO_OK o VOTO_RECHAZO.

        Al ejecutar exactamente la misma función de negocio y deshacerla, se validan sin duplicar
        código todas las reglas: bloqueo optimista (version), capacidad, FK y restricciones UNIQUE.
        """
        if not isinstance(payload, dict):
            return False, "Los datos de la operación deben ser un objeto JSON."
        if not isinstance(operacion, str):
            return False, "Indica un nombre de operación válido."
        if operacion == "PRUEBA_PING":
            return True, "OK"
        funcion = OPERACIONES.get(operacion)
        if funcion is None:
            return False, f"Operación desconocida: {operacion}"

        fecha = payload.get("fecha") or obtener_timestamp()
        with self.base.conexion() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                funcion(db, payload, fecha)
                return True, "OK"
            except sqlite3.IntegrityError as exc:
                return False, f"Error de integridad en BD (dato duplicado o referencia inválida): {exc}"
            except (ValueError, KeyError, TypeError, sqlite3.Error) as exc:
                return False, str(exc)
            finally:
                if db.in_transaction:
                    db.execute("ROLLBACK")

    def aplicar_operacion(self, operacion, payload, registro=None):
        """Ejecuta definitivamente la operación con COMMIT en SQLite tras alcanzarse el quórum."""
        if not isinstance(payload, dict):
            raise ValueError("Los datos de la operación deben ser un objeto JSON.")
        if not isinstance(operacion, str):
            raise ValueError("Indica un nombre de operación válido.")
        funcion = OPERACIONES.get(operacion)
        if funcion is None:
            raise ValueError(f"Operación desconocida: {operacion}")

        fecha = payload.get("fecha") or obtener_timestamp()
        with self.base.transaccion() as db:
            if registro is not None:
                self.base.registrar_operacion(db, registro)
            return funcion(db, payload, fecha)

    def obtener_nodos_caidos(self):
        """Retorna el conjunto de IDs de sucursales cuyo estado replicado en BD es CAIDA."""
        with self.base.conexion() as db:
            filas = db.execute("SELECT id_sucursal FROM sucursal WHERE estado = 'CAIDA'").fetchall()
            return {fila["id_sucursal"] for fila in filas}

    # ------------------------------------------------------------------
    # Eventos de tolerancia a fallas (en hilo separado para no bloquear heartbeats)
    # ------------------------------------------------------------------
    def on_nodo_caido(self, nid):
        """Coordina por consenso la redistribución del inventario de una sucursal caída."""
        def _tarea():
            if not self.nodo or not self.nodo.soy_maestro:
                return
            ok, detalle, res = self.nodo.solicitar_operacion("REDISTRIBUIR_CAIDA", {"id_sucursal": nid})
            if ok and res is not None:
                self.nodo.imprimir(
                    f"[*] Redistribución por caída de Nodo {nid}: "
                    f"{len(res['movidas'])} unidad(es) reubicada(s), {res['pendientes']} pendiente(s)."
                )
            else:
                self.nodo.imprimir(f"[!] No se pudo redistribuir Nodo {nid}: {detalle}")

        threading.Thread(target=_tarea, daemon=True).start()

    def on_nodo_recuperado(self, nid):
        """Coordina por consenso la reactivación y devolución de unidades a su id_sucursal_origen."""
        def _tarea():
            if not self.nodo or not self.nodo.soy_maestro:
                return
            ok, detalle, res = self.nodo.solicitar_operacion("DEVOLVER_ARTICULOS", {"id_sucursal": nid})
            if ok and res is not None:
                self.nodo.imprimir(
                    f"[*] Retorno hacia Nodo {nid}: "
                    f"{len(res['devueltas'])} unidad(es) devuelta(s) a su sucursal origen."
                )
            else:
                self.nodo.imprimir(f"[!] No se pudo procesar retorno de Nodo {nid}: {detalle}")

        threading.Thread(target=_tarea, daemon=True).start()

    # ------------------------------------------------------------------
    # Consultas de lectura local para el menú CLI
    # ------------------------------------------------------------------
    def listar_sucursales(self):
        """Devuelve cada sucursal con su capacidad máxima, unidades ocupadas, libres y estado."""
        with self.base.conexion() as db:
            filas = db.execute("""
                SELECT
                    s.id_sucursal,
                    s.alias,
                    s.ip,
                    s.capacidad_max,
                    s.estado,
                    COUNT(u.id_unidad) AS ocupados,
                    (s.capacidad_max - COUNT(u.id_unidad)) AS libres
                FROM sucursal AS s
                LEFT JOIN unidad AS u
                    ON u.id_sucursal_actual = s.id_sucursal AND u.estado = 'DISPONIBLE'
                GROUP BY s.id_sucursal
                ORDER BY s.id_sucursal
            """).fetchall()
            return [dict(f) for f in filas]

    def listar_articulos(self):
        """Catálogo editable, incluidos productos que ya no tienen unidades disponibles."""
        with self.base.conexion() as db:
            return consultar_articulos(db)

    def listar_inventario(self, id_sucursal=None):
        """Lista las unidades disponibles con su sucursal original y actual (global o por una sucursal)."""
        filtro = "AND u.id_sucursal_actual = ?" if id_sucursal is not None else ""
        params = (id_sucursal,) if id_sucursal is not None else ()
        with self.base.conexion() as db:
            filas = db.execute(f"""
                SELECT
                    u.id_unidad,
                    a.id_articulo,
                    a.nombre,
                    a.categoria,
                    a.precio,
                    u.serie,
                    u.id_sucursal_origen,
                    u.id_sucursal_actual,
                    s.estado AS estado_sucursal,
                    u.version
                FROM unidad AS u
                JOIN articulo AS a ON a.id_articulo = u.id_articulo
                JOIN sucursal AS s ON s.id_sucursal = u.id_sucursal_actual
                WHERE u.estado = 'DISPONIBLE' {filtro}
                ORDER BY u.id_unidad
            """, params).fetchall()
            return [dict(f) for f in filas]

    def listar_clientes(self):
        """Devuelve la lista compartida de clientes almacenada en la réplica local."""
        with self.base.conexion() as db:
            return consultar_clientes(db)

    def listar_ventas(self):
        """Devuelve el historial completo de ventas con su guía de envío, cliente y artículo."""
        with self.base.conexion() as db:
            filas = db.execute("""
                SELECT
                    v.id_venta,
                    v.codigo_guia,
                    v.fecha_venta,
                    c.id_cliente,
                    c.nombre AS cliente_nombre,
                    c.direccion,
                    u.id_unidad,
                    u.serie,
                    u.id_sucursal_actual,
                    v.articulo_nombre,
                    v.precio_unitario AS precio
                FROM venta AS v
                JOIN cliente AS c ON c.id_cliente = v.id_cliente
                JOIN unidad AS u ON u.id_unidad = v.id_unidad
                JOIN articulo AS a ON a.id_articulo = u.id_articulo
                ORDER BY v.id_venta
            """).fetchall()
            return [dict(f) for f in filas]

    def listar_resumen_productos(self, id_sucursal=None):
        """Agrupa existencias (disponibles, vendidas y total) por producto de forma global o por sucursal."""
        with self.base.conexion() as db:
            if id_sucursal is None:
                filas = db.execute("""
                    SELECT
                        a.id_articulo,
                        a.nombre,
                        a.categoria,
                        a.precio,
                        COALESCE(SUM(CASE WHEN u.estado = 'DISPONIBLE' THEN 1 ELSE 0 END), 0) AS disponibles,
                        COALESCE(SUM(CASE WHEN u.estado = 'VENDIDO' THEN 1 ELSE 0 END), 0) AS vendidas,
                        COUNT(u.id_unidad) AS total
                    FROM articulo AS a
                    LEFT JOIN unidad AS u ON u.id_articulo = a.id_articulo
                    GROUP BY a.id_articulo
                    ORDER BY a.id_articulo
                """).fetchall()
            else:
                filas = db.execute("""
                    SELECT
                        a.id_articulo,
                        a.nombre,
                        a.categoria,
                        a.precio,
                        COALESCE(SUM(CASE WHEN u.estado = 'DISPONIBLE' THEN 1 ELSE 0 END), 0) AS disponibles,
                        COALESCE(SUM(CASE WHEN u.estado = 'VENDIDO' THEN 1 ELSE 0 END), 0) AS vendidas,
                        COUNT(u.id_unidad) AS total
                    FROM articulo AS a
                    JOIN unidad AS u ON u.id_articulo = a.id_articulo
                    WHERE u.id_sucursal_actual = ?
                    GROUP BY a.id_articulo
                    ORDER BY a.id_articulo
                """, (id_sucursal,)).fetchall()
            return [dict(f) for f in filas]
