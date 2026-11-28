"""Reglas del inventario. Una operación acordada = una transacción SQLite."""
import json
import sqlite3
import threading
from decimal import Decimal, InvalidOperation
from pathlib import Path

from comun import BASE, codificar, resumen
from validacion import validar_operacion

TABLAS = ("sucursal", "articulo", "unidad", "cliente", "venta", "comprobante", "solicitud")


def hash_propuesta(propuesta):
    # La misma operación conserva su hash cuando cambia el coordinador.
    campos = ("secuencia", "anterior", "solicitud") + (("epoca",) if "epoca" in propuesta else ())
    return resumen({k: propuesta[k] for k in campos})


class Almacen:
    def __init__(self, ruta, config):
        Path(ruta).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(ruta, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript((BASE / "esquema.sql").read_text(encoding="utf-8"))
        self.migrar_esquema()
        anterior = self.meta("cluster")
        if anterior and anterior != config["cluster"]:
            raise ValueError("Esta base pertenece a otro clúster")
        self.guardar_meta("cluster", config["cluster"])
        from membresia import genesis
        for nid, info in sorted(genesis(config).items()):
            self.db.execute("INSERT OR IGNORE INTO sucursal(id,nombre,capacidad) VALUES(?,?,?)",
                            (nid, info["alias"], info["capacidad"]))

    def migrar_esquema(self):
        """Añadir la versión sin borrar las bases que ya están en las VMs."""
        columnas = {fila[1] for fila in self.db.execute("PRAGMA table_info(articulo)")}
        if "version" not in columnas:
            self.db.execute("ALTER TABLE articulo ADD COLUMN version INTEGER NOT NULL DEFAULT 1 CHECK(version > 0)")

    def meta(self, clave, defecto=None):
        with self.lock:
            fila = self.db.execute("SELECT valor FROM protocolo WHERE clave=?", (clave,)).fetchone()
            return json.loads(fila[0]) if fila else defecto

    def guardar_meta(self, clave, valor):
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO protocolo VALUES(?,?)",
                            (clave, codificar(valor).decode()))

    def historial(self):
        with self.lock:
            return [json.loads(f[0]) for f in self.db.execute(
                "SELECT certificado FROM historial ORDER BY secuencia")]

    def ultimo(self):
        with self.lock:
            fila = self.db.execute("SELECT secuencia,hash FROM historial ORDER BY secuencia DESC LIMIT 1").fetchone()
            return tuple(fila) if fila else (0, "INICIO")

    def resultado(self, solicitud):
        with self.lock:
            fila = self.db.execute("SELECT hash,resultado FROM solicitud WHERE id=?", (solicitud,)).fetchone()
            return {"hash": fila[0], "resultado": json.loads(fila[1])} if fila else None

    def aplicar(self, certificado, firmas, quorum):
        propuesta = certificado["propuesta"]["datos"]
        secuencia = propuesta["secuencia"]
        peticion = propuesta["solicitud"]
        datos = peticion["datos"]
        with self.lock:
            ultimo, anterior = self.ultimo()
            if secuencia <= ultimo:
                return
            if secuencia != ultimo + 1 or propuesta["anterior"] != anterior:
                raise ValueError("Falta una operación anterior; primero sincroniza")
            self.db.execute("BEGIN IMMEDIATE")
            try:
                previo = self.resultado(datos["id"])
                if previo:
                    resultado = previo["resultado"] if previo["hash"] == resumen(peticion) else {
                        "exito": False, "detalle": "Identificador reutilizado con otros datos"}
                else:
                    self.db.execute("SAVEPOINT negocio")
                    try:
                        contenido = self.operar(datos["operacion"], datos["datos"],
                                                datos["fecha"], secuencia, firmas, quorum)
                        resultado = {"exito": True, "datos": contenido}
                    except (ValueError, KeyError, TypeError, sqlite3.IntegrityError,
                            InvalidOperation, OverflowError) as error:
                        if datos["operacion"] == "INCORPORAR_NODO":
                            raise  # Nunca registrar un cambio de votantes sin su sucursal.
                        self.db.execute("ROLLBACK TO negocio")
                        detalle = ("Dato duplicado o referencia inexistente" if isinstance(error, sqlite3.IntegrityError)
                                   else str(error))
                        resultado = {"exito": False, "detalle": detalle}
                    self.db.execute("RELEASE negocio")
                    self.db.execute("INSERT INTO solicitud VALUES(?,?,?)",
                                    (datos["id"], resumen(peticion), codificar(resultado).decode()))
                self.db.execute("INSERT INTO historial VALUES(?,?,?)", (
                    secuencia, hash_propuesta(propuesta), codificar(certificado).decode()))
                self.db.execute("COMMIT")
            except Exception:
                self.db.execute("ROLLBACK")
                raise

    def filas(self, sql, parametros=()):
        with self.lock:
            return [dict(f) for f in self.db.execute(sql, parametros)]

    def estado_hash(self):
        with self.lock:
            return resumen({tabla: self.filas(f"SELECT * FROM {tabla} ORDER BY id") for tabla in TABLAS})

    def sucursales(self):
        with self.lock:
            return self.filas("SELECT * FROM sucursal ORDER BY id")

    def reconstruir_si_cambio(self, config, firmas, quorum, epocas=None):
        """Reejecuta el registro verificado antes de abrir el servidor.

        Repara datos de negocio alterados fuera del protocolo. Conserva los
        metadatos de las votaciones pendientes. La copia de SQLite es atómica.
        """
        limpio = Almacen(":memory:", config)
        try:
            for certificado in self.historial():
                if epocas is None:
                    limpio.aplicar(certificado, firmas, quorum)
                else:
                    from comun import Firmas
                    from membresia import parametros
                    miembros = epocas[certificado["propuesta"]["datos"].get("epoca", 0)]
                    contexto = Firmas({"cluster": config["cluster"], "nodos": miembros})
                    limpio.aplicar(certificado, contexto, parametros(len(miembros))[1])
            if limpio.estado_hash() == self.estado_hash():
                return False
            with self.lock:
                metadatos = list(self.db.execute("SELECT clave,valor FROM protocolo"))
                limpio.db.executemany("INSERT OR REPLACE INTO protocolo VALUES(?,?)", metadatos)
                limpio.db.backup(self.db)
            return True
        finally:
            limpio.cerrar()

    def espacios(self):
        return {f[0]: f[1] for f in self.db.execute("""
            SELECT s.id, s.capacidad-COUNT(u.id) FROM sucursal s
            LEFT JOIN unidad u ON u.sucursal=s.id AND u.vendida=0
            WHERE s.activa=1 GROUP BY s.id ORDER BY s.id
        """)}

    @staticmethod
    def destino(espacios):
        if not espacios or max(espacios.values()) <= 0:
            raise ValueError("No hay espacio disponible")
        nodo = max(espacios, key=lambda n: (espacios[n], -n))
        espacios[nodo] -= 1
        return nodo

    @staticmethod
    def texto(datos, campo):
        valor = datos[campo]
        if not isinstance(valor, str) or not valor.strip():
            raise ValueError(f"{campo}: escribe un texto no vacío")
        return valor.strip()

    def operar(self, operacion, datos, fecha, secuencia, firmas, quorum):
        """Despachar una operación ya ordenada por PBFT.

        aplicar() mantiene el RLock y BEGIN IMMEDIATE durante todo este método.
        Los formatos antiguos se reproducen con sus respuestas originales.
        """
        formato = datos.get("_formato", 1)
        moderno = formato in (2, 3)
        if moderno:
            datos = validar_operacion(operacion, datos)
        if operacion == "INCORPORAR_NODO":
            return self.incorporar_sucursal(datos)
        if operacion == "INVENTARIO":
            return self.consultar_inventario(moderno, formato)
        if operacion == "CLIENTES":
            return self.consultar_clientes()
        if operacion == "GUIAS":
            return self.consultar_guias(moderno)
        if operacion == "SUCURSALES":
            return self.consultar_sucursales(moderno)
        if operacion == "ARTICULOS":
            return self.consultar_articulos()
        if operacion == "AGREGAR_ARTICULO":
            return self.agregar_articulo(datos, moderno)
        if operacion == "ACTUALIZAR_ARTICULO":
            return self.actualizar_articulo(datos)
        if operacion in ("CREAR_CLIENTE", "ACTUALIZAR_CLIENTE"):
            return self.guardar_cliente(operacion, datos, moderno)
        if operacion == "COMPRAR":
            return self.comprar(datos, fecha, moderno)
        if operacion == "ESTADO_SUCURSAL":
            return self.cambiar_estado_sucursal(datos, secuencia, firmas, quorum)
        raise ValueError("Operación desconocida")

    def incorporar_sucursal(self, datos):
        """Registrar la sucursal únicamente después de certificar su alta."""
        info = datos["ingreso"]["datos"]
        nid = datos["id"]
        self.db.execute("INSERT INTO sucursal(id,nombre,capacidad) VALUES(?,?,?)",
                        (nid, f"Sucursal {nid}", info["capacidad"]))
        return {"nodo": nid, "votante": True}

    def consultar_inventario(self, moderno, formato):
        """Listar unidades disponibles, sin modificar su propiedad."""
        extra = ("a.id AS articulo,(SELECT activa FROM sucursal WHERE id=u.sucursal) AS sucursal_activa,"
                 if moderno else "")
        if formato == 3:
            extra += "a.version AS version_articulo,"
        return self.filas(f"""SELECT u.id AS unidad,{extra}a.nombre,a.categoria,a.precio_centavos,
            u.serie,u.sucursal,u.version FROM unidad u JOIN articulo a ON a.id=u.articulo
            WHERE u.vendida=0 ORDER BY u.id""")

    def consultar_articulos(self):
        """El catálogo incluye productos agotados; las series pertenecen a unidades."""
        return self.filas("""SELECT a.*,COUNT(u.id) AS disponibles FROM articulo a
            LEFT JOIN unidad u ON u.articulo=a.id AND u.vendida=0
            GROUP BY a.id ORDER BY a.id""")

    def actualizar_articulo(self, datos):
        """Aplicar una edición con versión; ninguna pantalla mantiene el bloqueo."""
        datos = validar_operacion("ACTUALIZAR_ARTICULO", datos)
        articulo, version = datos["articulo"], datos["version"]
        actual = self.db.execute("SELECT * FROM articulo WHERE id=?", (articulo,)).fetchone()
        if not actual or actual["version"] != version:
            raise ValueError("El producto cambió o ya no existe; vuelve a consultarlo antes de editar")
        centavos = int(Decimal(datos["precio"]) * 100)
        if (actual["nombre"], actual["categoria"], actual["precio_centavos"]) == (
                datos["nombre"], datos["categoria"], centavos):
            return {"articulo": articulo, "version": version}
        # Las guías viejas sin instantánea se fijan ANTES del primer cambio del
        # producto. Las ventas nuevas ya guardan su comprobante al comprar.
        anteriores = self.consultar_guias(True)
        cursor = self.db.execute("""UPDATE articulo SET nombre=?,categoria=?,precio_centavos=?,
            version=version+1 WHERE id=? AND version=?""",
            (datos["nombre"], datos["categoria"], centavos, articulo, version))
        if cursor.rowcount != 1:
            raise ValueError("El producto cambió o ya no existe; vuelve a consultarlo antes de editar")
        for venta in anteriores:
            if venta["articulo"] == articulo:
                self.db.execute("INSERT OR IGNORE INTO comprobante VALUES(?,?)",
                                (venta["venta"], codificar(venta).decode()))
        # También invalida resúmenes de consolas anteriores que sólo enviaban
        # la versión de la unidad. Las unidades ya vendidas quedan intactas.
        self.db.execute("UPDATE unidad SET version=version+1 WHERE articulo=? AND vendida=0", (articulo,))
        return {"articulo": articulo, "version": version+1}

    def consultar_clientes(self):
        """Leer la lista compartida de clientes."""
        return self.filas("SELECT * FROM cliente ORDER BY id")

    def consultar_guias(self, moderno):
        """Recuperar comprobantes guardados; conservar el formato histórico."""
        if moderno:
            ventas = self.filas("""SELECT v.id AS venta,v.unidad,v.cliente,v.guia,v.fecha,
                u.articulo,u.serie,u.sucursal,a.nombre,a.precio_centavos,
                c.nombre AS nombre_cliente,c.direccion FROM venta v
                JOIN unidad u ON u.id=v.unidad JOIN articulo a ON a.id=u.articulo
                JOIN cliente c ON c.id=v.cliente ORDER BY v.id""")
            for i, venta in enumerate(ventas):
                guardado = self.db.execute("SELECT datos FROM comprobante WHERE id=?", (venta["venta"],)).fetchone()
                if guardado:
                    ventas[i] = json.loads(guardado[0])
            return ventas
        return self.filas("SELECT * FROM venta ORDER BY id")

    def consultar_sucursales(self, moderno):
        """Mostrar ocupación y capacidad de cada sucursal."""
        if moderno:
            return self.filas("""SELECT s.*,COUNT(u.id) AS ocupadas,
                s.capacidad-COUNT(u.id) AS libres FROM sucursal s
                LEFT JOIN unidad u ON u.sucursal=s.id AND u.vendida=0
                GROUP BY s.id ORDER BY s.id""")
        return self.sucursales()

    def agregar_articulo(self, datos, moderno):
        """Distribuir las nuevas unidades por espacio disponible."""
        nombre, categoria = (self.texto(datos, c) for c in ("nombre", "categoria"))
        precio = Decimal(str(datos["precio"])) * 100
        if not precio.is_finite() or precio <= 0 or precio != precio.to_integral_value():
            raise ValueError("Precio positivo, con un máximo de dos decimales")
        series = datos["series"]
        if not isinstance(series, list) or not series or len(series) > 1000:
            raise ValueError("Indica entre 1 y 1000 series")
        series = [self.texto({"serie": s}, "serie") for s in series]
        if moderno:
            repetida = next((s for s in series if self.db.execute(
                "SELECT 1 FROM unidad WHERE serie=?", (s,)).fetchone()), None)
            if repetida:
                raise ValueError(f"La serie {repetida} ya está registrada")
        espacios = self.espacios()
        destinos = [self.destino(espacios) for _ in series]
        articulo = self.db.execute("INSERT INTO articulo(nombre,categoria,precio_centavos) VALUES(?,?,?)",
                                   (nombre, categoria, int(precio))).lastrowid
        self.db.executemany("INSERT INTO unidad(articulo,serie,sucursal) VALUES(?,?,?)",
                            [(articulo, s, n) for s, n in zip(series, destinos)])
        return {"articulo": articulo, "asignacion": dict(zip(series, destinos))}

    def guardar_cliente(self, operacion, datos, moderno):
        """Usar la versión del cliente para evitar sobrescribir otro cambio."""
        campos = [self.texto(datos, c) for c in ("nombre", "correo", "telefono", "direccion")]
        if moderno and self.db.execute("SELECT 1 FROM cliente WHERE lower(correo)=lower(?) AND id<>?",
                                      (datos["correo"], datos.get("cliente", 0))).fetchone():
            raise ValueError("Ya existe un cliente con ese correo")
        if operacion == "CREAR_CLIENTE":
            cliente = self.db.execute("INSERT INTO cliente(nombre,correo,telefono,direccion) VALUES(?,?,?,?)",
                                      campos).lastrowid
            return {"cliente": cliente, "version": 1}
        version = int(datos["version"])
        cursor = self.db.execute("""UPDATE cliente SET nombre=?,correo=?,telefono=?,direccion=?,
            version=version+1 WHERE id=? AND version=?""", (*campos, int(datos["cliente"]), version))
        if cursor.rowcount != 1:
            raise ValueError("Cliente inexistente o versión desactualizada")
        return {"cliente": int(datos["cliente"]), "version": version + 1}

    def comprar(self, datos, fecha, moderno):
        """Vender una unidad y guardar su guía en la misma transacción."""
        unidad, cliente = int(datos["unidad"]), int(datos["cliente"])
        comprador = self.db.execute("SELECT * FROM cliente WHERE id=?", (cliente,)).fetchone()
        if moderno:
            if not comprador:
                raise ValueError("El cliente ya no existe")
            if "version_cliente" in datos and comprador["version"] != datos["version_cliente"]:
                raise ValueError("Los datos del cliente cambiaron; revisa y confirma de nuevo")
        fila = self.db.execute("SELECT * FROM unidad WHERE id=?", (unidad,)).fetchone()
        if not fila:
            raise ValueError("La unidad no existe")
        articulo = self.db.execute("SELECT * FROM articulo WHERE id=?", (fila["articulo"],)).fetchone()
        if "version_articulo" in datos and articulo["version"] != datos["version_articulo"]:
            raise ValueError("El producto o su precio cambiaron; revisa el resumen y confirma de nuevo")
        cursor = self.db.execute("""UPDATE unidad SET vendida=1,version=version+1
            WHERE id=? AND vendida=0 AND version=?
            AND sucursal IN (SELECT id FROM sucursal WHERE activa=1)""",
            (unidad, int(datos.get("version", fila["version"]))))
        if cursor.rowcount != 1:
            raise ValueError("Unidad vendida, versión antigua o sucursal no disponible")
        guia = f'{fila["articulo"]}-{fila["serie"]}-{fila["sucursal"]}-{cliente}'
        venta = self.db.execute("INSERT INTO venta(unidad,cliente,guia,fecha) VALUES(?,?,?,?)",
                                (unidad, cliente, guia, fecha)).lastrowid
        if moderno:
            general = self.db.execute("SELECT COUNT(*) FROM unidad WHERE vendida=0").fetchone()[0]
            disponibles = self.db.execute("SELECT COUNT(*) FROM unidad WHERE vendida=0 AND articulo=?",
                                           (fila["articulo"],)).fetchone()[0]
            comprobante = {"venta": venta, "guia": guia, "unidad": unidad,
                    "articulo": fila["articulo"], "nombre": articulo["nombre"],
                    "precio_centavos": articulo["precio_centavos"], "serie": fila["serie"],
                    "sucursal": fila["sucursal"], "cliente": cliente,
                    "nombre_cliente": comprador["nombre"], "direccion": comprador["direccion"],
                    "fecha": fecha, "disponibles_articulo": disponibles, "disponibles_general": general}
            self.db.execute("INSERT INTO comprobante VALUES(?,?)", (venta, codificar(comprobante).decode()))
            return comprobante
        return {"guia": guia, "unidad": unidad}

    def cambiar_estado_sucursal(self, datos, secuencia, firmas, quorum):
        """Reasignar unidades sólo con observaciones firmadas suficientes."""
        sucursal, activa = int(datos["sucursal"]), datos["activa"]
        if type(activa) is not bool:
            raise ValueError("Estado inválido")
        testigos = set()
        for evidencia in datos["evidencias"]:
            if not firmas.verificar(evidencia, "OBSERVACION"):
                raise ValueError("Observación sin firma válida")
            if evidencia["datos"] != {"sucursal": sucursal, "activa": activa, "secuencia": secuencia}:
                raise ValueError("Observación de otra operación")
            testigos.add(evidencia["origen"])
        if len(testigos) < quorum:
            raise ValueError("Faltan testigos independientes de la falla/recuperación")
        if self.db.execute("UPDATE sucursal SET activa=? WHERE id=?", (int(activa), sucursal)).rowcount != 1:
            raise ValueError("Sucursal inexistente")
        espacios, movidas = self.espacios(), []
        pendientes = self.filas("""SELECT u.id FROM unidad u JOIN sucursal s ON s.id=u.sucursal
            WHERE u.vendida=0 AND s.activa=0 ORDER BY u.id""")
        for unidad in pendientes:
            if not espacios or max(espacios.values()) <= 0:
                break
            destino = self.destino(espacios)
            self.db.execute("UPDATE unidad SET sucursal=?,version=version+1 WHERE id=?",
                            (destino, unidad["id"]))
            movidas.append({"unidad": unidad["id"], "sucursal": destino})
        return {"movidas": movidas, "pendientes": len(pendientes)-len(movidas)}

    def cerrar(self):
        with self.lock:
            self.db.close()
