"""Servidor de una sucursal. FIFO, monitor de salud y consola sin interfaz gráfica."""
import argparse
import copy
import json
import queue
import socketserver
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from almacen import Almacen
from cliente import crear_solicitud, ejecutar
from comun import CONFIG, Firmas, cargar_config, codificar, enviar, recibir, resumen
from consenso import PBFT
from membresia import incorporar
from validacion import ESCRITURAS, FORMATO_ACTUAL, validar_operacion

MODOS = ("normal", "omitir", "alterar", "equivocar", "mentir")


class Servidor(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = False  # server_close espera a los lectores antes de cerrar SQLite.


class Conexion(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(3)
        try:
            respuesta = self.server.nodo.atender(recibir(self.rfile))
            self.wfile.write(codificar(respuesta)+b"\n")
        except (OSError, ValueError, KeyError, TypeError):
            return


class Nodo:
    def __init__(self, nodo_id, ruta_config=CONFIG, modo="normal", espera=4.0, salud=True, anunciar=print):
        self.id, self.ruta_config, self.modo = nodo_id, Path(ruta_config), modo
        self.config = cargar_config(self.ruta_config)
        self.directorio = self.config["nodos"]
        self.carpeta = self.ruta_config.parent / f"nodo{self.id}"
        self.firmas = Firmas(self.config, self.id, self.carpeta / "privada.key")
        self.db = Almacen(self.carpeta / "estado.db", self.config)
        self.fin = threading.Event()
        self.espera, self.salud = espera, salud
        self.avisos = queue.Queue(maxsize=20)
        self.anunciar = self.notificar if anunciar is print else lambda texto: anunciar(f"[N{self.id}] {texto}")
        # Las llamadas de red esperan en paralelo; nunca retienen el bloqueo PBFT.
        self.red = ThreadPoolExecutor(max_workers=12, thread_name_prefix=f"N{self.id}-red")
        try:
            self.pbft = PBFT(self.id, self.config, self.db, self.firmas, self.difundir, self.anunciar)
            if not self.pbft.historial_valido(self.db.historial()):
                raise ValueError("Registro local corrupto: se rechaza el arranque")
            if self.db.reconstruir_si_cambio(self.config, self.firmas, self.pbft.quorum, self.pbft.epocas):
                self.anunciar("Datos locales reparados desde el registro firmado")
        except Exception:
            self.red.shutdown(wait=True)
            self.db.cerrar()
            raise
        self.cola = queue.Queue()
        self.pendientes, self.pendientes_lock = {}, threading.Lock()
        # Protege archivos de solicitudes de ESTA consola. El orden entre
        # sucursales distintas lo decide PBFT, no este bloqueo local.
        self.solicitudes_locales_lock = threading.RLock()
        self.servidor, self.hilos = None, []
        self.visibles, self.visibles_desde = {self.id}, 0
        self.ultima_recuperacion, self.turno_recuperacion = float("-inf"), 0

    @property
    def pendiente(self):
        return self.carpeta / "solicitud_pendiente.json"

    def notificar(self, texto):
        # La consola consume avisos entre pantallas, sin interrumpir un formulario.
        if self.avisos.full():
            try:
                self.avisos.get_nowait()
            except queue.Empty:
                pass
        try:
            self.avisos.put_nowait(f"[N{self.id}] {texto}")
        except queue.Full:
            pass

    def rpc(self, nid, tipo, datos=None, timeout=0.7):
        peticion = self.firmas.firmar(tipo, datos or {})
        respuesta = self.atender(peticion) if nid == self.id else enviar(self.directorio[nid], peticion, timeout)
        if respuesta and self.firmas.verificar(respuesta) and respuesta["origen"] == nid:
            return respuesta
        return None

    def difundir(self, mensaje):
        if self.fin.is_set() or self.modo == "omitir":
            return
        for nid, destino in list(self.directorio.items()):
            if nid == self.id:
                continue
            saliente = mensaje
            if self.modo == "equivocar" and mensaje["tipo"] in ("PREPARE", "COMMIT") and nid % 2 == 0:
                datos = {**mensaje["datos"], "hash": "f"*64}
                saliente = self.firmas.firmar(mensaje["tipo"], datos)
            self.red.submit(enviar, destino, saliente, 0.7)

    def aceptar(self, mensaje):
        if not self.pbft.solicitud_valida(mensaje):
            raise ValueError("Solicitud sin firma válida")
        contenido = mensaje["datos"]
        if contenido["datos"].get("_formato") in (2, 3):
            validar_operacion(contenido["operacion"], contenido["datos"])
        sid = mensaje["datos"]["id"]
        previo = self.db.resultado(sid)
        if previo:
            if previo["hash"] != resumen(mensaje):
                raise ValueError("ID de solicitud reutilizado")
            return
        if contenido["operacion"] == "INCORPORAR_NODO":
            with self.pbft.lock:
                incorporar(self.pbft.epocas[-1], contenido["datos"], self.config["cluster"], self.pbft.hashes)
        with self.pendientes_lock:
            if sid in self.pendientes:
                if resumen(self.pendientes[sid][0]) != resumen(mensaje):
                    raise ValueError("Dos solicitudes distintas comparten ID")
                return
            self.pendientes[sid] = (mensaje, time.monotonic())
            self.cola.put(mensaje)

    def atender(self, mensaje):
        if not self.firmas.verificar(mensaje):
            return self.firmas.firmar("ERROR", {"detalle": "Firma inválida"})
        tipo, datos = mensaje["tipo"], mensaje["datos"]
        try:
            if tipo == "PING":
                return self.firmas.firmar("PONG", {"vista": self.pbft.vista})
            if tipo == "ESTADO":
                with self.pbft.lock:
                    return self.firmas.firmar("ESTADO", {
                        "vista": self.pbft.vista, "epoca": self.pbft.epoca,
                        "cambiando": self.pbft.estado["cambiando"], "historial": self.db.historial(),
                        "nueva_vista": self.pbft.estado["nueva_vista"],
                        "hash_estado": self.db.estado_hash(),
                    })
            if tipo == "RECUPERAR_VISTA":
                quorum_visible = (len(self.visibles) >= self.pbft.quorum
                                  and time.monotonic()-self.visibles_desde < 4)
                aceptada = (self.modo != "omitir" and quorum_visible
                            and self.pbft.ayudar_recuperacion(mensaje["origen"], datos))
                with self.pbft.lock:
                    cambio = self.pbft.estado["cambio_local"]
                    pedido = datos.get("cambio")
                    vista_pedida = (pedido.get("datos", {}).get("vista")
                                    if isinstance(pedido, dict) and isinstance(pedido.get("datos"), dict)
                                    else None)
                    candidato = (cambio if cambio and self.id == self.pbft.coordinador()
                                 and cambio["datos"]["vista"] == vista_pedida
                                 else None)
                return self.firmas.firmar("RECUPERACION", {"aceptada": bool(aceptada), "cambio": candidato})
            if tipo == "OBSERVAR":
                objetivo = int(datos["sucursal"])
                respuesta = self.rpc(objetivo, "PING")
                activa = bool(respuesta and respuesta["tipo"] == "PONG")
                return self.firmas.firmar("OBSERVACION", {
                    "sucursal": objetivo, "activa": activa, "secuencia": datos["secuencia"],
                })
            if tipo == "SOLICITUD":
                self.aceptar(mensaje)
            elif tipo == "RESULTADO":
                resultado = self.db.resultado(datos["id"])
                contenido = {"id": datos["id"], **(resultado or {})}
                if resultado and self.modo == "mentir":
                    contenido["resultado"] = {"exito": True, "datos": "RESPUESTA FALSA DEL SIMULADOR"}
                return self.firmas.firmar("RESPUESTA", contenido)
            elif self.modo != "omitir":
                self.pbft.recibir(mensaje)
            return self.firmas.firmar("ACK", {})
        except (ValueError, KeyError, TypeError, OverflowError) as error:
            return self.firmas.firmar("ERROR", {"detalle": str(error)})

    def iniciar(self):
        info = self.directorio[self.id]
        host = "0.0.0.0" if self.config.get("automatico") else info["host"]
        self.servidor = Servidor((host, info["puerto"]), Conexion)
        self.servidor.nodo = self
        # Tres tareas independientes: atender red, proponer la cola y vigilar
        # fallas. Sólo aplicar un certificado entra en la sección crítica SQLite.
        tareas = (("servidor", self.servidor.serve_forever),
                  ("cola", self.procesar_cola), ("monitor", self.monitorear))
        for nombre, funcion in tareas:
            hilo = threading.Thread(target=funcion, name=f"N{self.id}-{nombre}", daemon=True)
            self.hilos.append(hilo)
            hilo.start()
        rol = "Candidato" if self.pbft.estado["cambiando"] else "Coordinador"
        self.anunciar(f'Sucursal {self.id} lista. {rol} N{self.pbft.coordinador()}.')

    def procesar_cola(self):
        while not self.fin.wait(0.05):
            with self.pbft.lock:
                disponible = (self.id == self.pbft.coordinador() and not self.pbft.estado["cambiando"]
                              and not self.pbft.estado["propuesta"])
                solicitud = self.pbft.estado["obligatoria"]
            if not disponible or self.modo == "omitir":
                continue
            if solicitud is None:
                try:
                    solicitud = self.cola.get_nowait()
                except queue.Empty:
                    continue
            if self.db.resultado(solicitud["datos"]["id"]):
                continue
            if self.modo == "alterar":
                falso = copy.deepcopy(solicitud)
                falso["datos"]["datos"]["alterado"] = True  # No posee la firma del cliente.
                secuencia, anterior = self.db.ultimo()
                self.difundir(self.firmas.firmar("PROPUESTA", {
                    "vista": self.pbft.vista, "secuencia": secuencia+1,
                    "anterior": anterior, "solicitud": falso,
                }))
                continue
            try:
                if not self.pbft.proponer(solicitud):
                    # La vista pudo cambiar entre consultar el estado y sacar de la cola.
                    self.cola.put(solicitud)
            except (ValueError, KeyError, TypeError) as error:
                # Dos altas simultáneas pueden pedir el mismo ID: tras la primera,
                # la segunda debe obtener el siguiente ID en la época nueva.
                with self.pendientes_lock:
                    self.pendientes.pop(solicitud["datos"]["id"], None)
                self.anunciar(f"Solicitud descartada antes de votar: {error}")

    def recuperar(self):
        otros = [nid for nid in list(self.directorio) if nid != self.id]
        if not otros:
            return
        with ThreadPoolExecutor(max_workers=len(otros)) as pool:
            respuestas = list(pool.map(lambda nid: self.rpc(nid, "ESTADO"), otros))
        estados = [r for r in respuestas if r and r["tipo"] == "ESTADO"]
        self.visibles = {self.id, *(r["origen"] for r in estados)}
        self.visibles_desde = time.monotonic()
        # Cada fuente puede mentir. Un certificado inválido no bloquea las otras fuentes.
        for respuesta in respuestas:
            if not respuesta or respuesta["tipo"] != "ESTADO":
                continue
            try:
                with self.pbft.lock:
                    self.pbft.sincronizar(respuesta["datos"]["historial"])
                    vista = respuesta["datos"].get("nueva_vista")
                    if vista:
                        self.pbft.instalar_vista(vista)
            except (ValueError, KeyError, TypeError):
                continue
        self.recuperar_vista(estados)

    def recuperar_vista(self, estados):
        """Un nodo adelantado propone un turno futuro junto a un par disponible.

        No se baja el contador local ni se borran votos: el receptor será el
        candidato y ambos emiten CAMBIO_VISTA. Sólo el quórum instala el turno.
        """
        ahora = time.monotonic()
        with self.pbft.lock:
            if (not self.pbft.estado["cambiando"] or len(self.visibles) < self.pbft.quorum
                    or ahora-self.ultima_recuperacion < 2 or self.modo == "omitir"):
                return
            candidatos = [r for r in estados
                          if r["origen"] in self.pbft.ids
                          and r["datos"].get("epoca") == self.pbft.epoca
                          and type(r["datos"].get("vista")) is int
                          and 0 <= r["datos"]["vista"] < self.pbft.vista
                          and (self.pbft.vista-r["datos"]["vista"] >= len(self.pbft.ids)
                               or ahora-self.pbft.avance >= self.espera)]
            if not candidatos:
                return
            candidatos.sort(key=lambda r: (r["datos"].get("cambiando", True), r["origen"]))
            par = candidatos[self.turno_recuperacion % len(candidatos)]
            self.turno_recuperacion += 1
            self.ultima_recuperacion = ahora
            vista_base = par["datos"]["vista"]
            posicion = self.pbft.ids.index(par["origen"])
            minimo = max(self.pbft.vista, vista_base+1)
            objetivo = minimo+(posicion-minimo % len(self.pbft.ids)) % len(self.pbft.ids)
            if objetivo != self.pbft.vista or not self.pbft.estado["cambio_local"]:
                self.pbft.iniciar_cambio(objetivo)
            datos = {"base": vista_base, "cambio": self.pbft.estado["cambio_local"]}
        # Nunca esperar a la red con el bloqueo PBFT tomado.
        respuesta = self.rpc(par["origen"], "RECUPERAR_VISTA", datos)
        candidato = respuesta["datos"].get("cambio") if respuesta and respuesta["tipo"] == "RECUPERACION" else None
        if candidato and self.pbft.f > 1:
            for otro in candidatos:
                if otro["origen"] == par["origen"]:
                    continue
                self.rpc(otro["origen"], "RECUPERAR_VISTA", {
                    **datos, "base": otro["datos"]["vista"], "candidato": candidato})

    def revisar_sucursales(self):
        """Una sospecha local no cambia inventario: se requieren 2f+1 observaciones."""
        secuencia = self.db.ultimo()[0]+1
        for sucursal in self.db.sucursales():
            respuesta = self.rpc(sucursal["id"], "PING")
            activa = bool(respuesta and respuesta["tipo"] == "PONG")
            if activa == bool(sucursal["activa"]):
                continue
            consulta = {"sucursal": sucursal["id"], "secuencia": secuencia}
            votantes = self.pbft.ids[:]
            with ThreadPoolExecutor(max_workers=len(votantes)) as pool:
                observaciones = list(pool.map(lambda nid: self.rpc(nid, "OBSERVAR", consulta, 1.8),
                                              votantes))
            esperado = {**consulta, "activa": activa}
            evidencias = [m for m in observaciones if m and m["tipo"] == "OBSERVACION" and m["datos"] == esperado]
            if len(evidencias) >= self.pbft.quorum:
                solicitud = crear_solicitud(self.firmas, "ESTADO_SUCURSAL", {
                    "sucursal": sucursal["id"], "activa": activa, "evidencias": evidencias})
                self.aceptar(solicitud)
                self.difundir(solicitud)
                return

    def reencolar_pendientes(self):
        """Al cambiar de vista, volver a proponer sólo solicitudes aún vigentes."""
        with self.pbft.lock, self.pendientes_lock:
            for sid, (solicitud, _) in list(self.pendientes.items()):
                contenido = solicitud["datos"]
                if contenido["operacion"] == "INCORPORAR_NODO":
                    try:
                        incorporar(self.pbft.epocas[-1], contenido["datos"],
                                   self.config["cluster"], self.pbft.hashes)
                    except ValueError:
                        # Alta ya confirmada o ID que quedó obsoleto al
                        # entrar otra máquina: no provocar elecciones por ella.
                        del self.pendientes[sid]
                        continue
                self.cola.put(solicitud)

    def limpiar_pendientes(self):
        """Retirar respuestas ya decididas y devolver la espera más antigua."""
        with self.pendientes_lock:
            terminadas = [sid for sid in self.pendientes if self.db.resultado(sid)]
            for sid in terminadas:
                del self.pendientes[sid]
            return min((t for _, t in self.pendientes.values()), default=time.monotonic())

    def monitorear(self):
        fallos, ultima_salud = 0, time.monotonic()
        vista_observada = (self.pbft.epoca, self.pbft.vista)
        inicio_vista = time.monotonic()
        while not self.fin.wait(0.7):
            try:
                self.recuperar()
                if self.fin.is_set():
                    break
                marca = (self.pbft.epoca, self.pbft.vista)
                if marca != vista_observada:
                    vista_observada, inicio_vista = marca, time.monotonic()
                    fallos = 0
                    self.reencolar_pendientes()
                espera_desde = self.limpiar_pendientes()
                coordinador = self.pbft.coordinador()
                if coordinador != self.id:
                    respuesta = self.rpc(coordinador, "PING")
                    fallos = 0 if respuesta and respuesta["tipo"] == "PONG" else fallos+1
                ahora = time.monotonic()
                with self.pbft.lock:
                    if self.pbft.estado["cambiando"]:
                        if (ahora-self.pbft.avance > self.espera*2
                                and self.pbft.votos_cambio() >= self.pbft.quorum):
                            self.pbft.iniciar_cambio()
                    elif fallos >= 2 or ahora-max(espera_desde, inicio_vista) > self.espera:
                        self.anunciar("Sin progreso: solicitando cambio de vista")
                        self.pbft.iniciar_cambio()
                        fallos = 0
                    self.pbft.retransmitir()
                if (self.salud and self.modo == "normal" and self.id == self.pbft.coordinador()
                        and not self.pbft.estado["cambiando"] and ahora-ultima_salud > 3):
                    self.revisar_sucursales()
                    ultima_salud = time.monotonic()
            except (ValueError, OSError) as error:
                self.anunciar(f"Monitor: {error}")

    def cerrar(self):
        self.fin.set()
        if self.servidor:
            self.servidor.shutdown()
            self.servidor.server_close()
        for hilo in self.hilos:
            hilo.join(timeout=10)
        self.red.shutdown(wait=True, cancel_futures=True)
        self.db.cerrar()

    def operacion(self, nombre, datos=None):
        if self.id not in self.pbft.ids:
            raise ValueError("La sucursal todavía está sincronizando su incorporación")
        if self.config.get("automatico") and len(self.pbft.ids) < 4:
            raise ValueError("Esperando al menos cuatro máquinas para operar con tolerancia bizantina")
        with self.solicitudes_locales_lock:
            if nombre in ESCRITURAS and self.pendiente.exists():
                raise ValueError("Hay una operación pendiente. Usa reintentar antes de registrar otra")
            datos = validar_operacion(nombre, {**(datos or {}), "_formato": FORMATO_ACTUAL})
            solicitud = crear_solicitud(self.firmas, nombre, datos)
            self.guardar_solicitud(self.carpeta / "ultima_solicitud.json", solicitud)
            if nombre in ESCRITURAS:
                self.guardar_solicitud(self.pendiente, solicitud)
        # Permitir consultas y tráfico de otros nodos durante la espera de red.
        return self.ejecutar_solicitud(solicitud)

    @staticmethod
    def guardar_solicitud(archivo, solicitud):
        temporal = archivo.with_suffix(".tmp")
        temporal.write_text(json.dumps(solicitud, ensure_ascii=False, indent=2), encoding="utf-8")
        temporal.replace(archivo)

    def ejecutar_solicitud(self, solicitud):
        resultado = ejecutar(self.config, self.firmas, solicitud)
        with self.solicitudes_locales_lock:
            if self.pendiente.exists():
                guardada = json.loads(self.pendiente.read_text(encoding="utf-8"))
                if guardada["datos"]["id"] == solicitud["datos"]["id"]:
                    self.pendiente.unlink()
        return resultado

    def reintentar(self):
        with self.solicitudes_locales_lock:
            archivo = self.pendiente if self.pendiente.exists() else self.carpeta / "ultima_solicitud.json"
            if not archivo.is_file():
                raise ValueError("No hay solicitudes guardadas para reintentar")
            solicitud = json.loads(archivo.read_text(encoding="utf-8"))
            if not self.firmas.verificar(solicitud, "SOLICITUD"):
                raise ValueError("La solicitud guardada no tiene una firma válida")
        return solicitud["datos"]["operacion"], self.ejecutar_solicitud(solicitud)


def consola(nodo):
    from interfaz import Consola
    Consola(nodo).ejecutar()


def main(argumentos=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--id", required=True, type=int)
    parser.add_argument("--config", type=Path, default=CONFIG)
    parser.add_argument("--sin-consola", action="store_true")
    parser.add_argument("--falla", choices=MODOS, default="normal")
    args = parser.parse_args(argumentos)
    nodo = None
    try:
        nodo = Nodo(args.id, args.config, args.falla,
                    anunciar=(lambda texto: print(texto, flush=True)) if args.sin_consola else print)
        nodo.iniciar()
        if args.sin_consola:
            while not nodo.fin.wait(1):
                pass
        else:
            consola(nodo)
    except (KeyboardInterrupt, EOFError):
        pass
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"Error: {error}\n")
    finally:
        if nodo:
            nodo.cerrar()


if __name__ == "__main__":
    main()
