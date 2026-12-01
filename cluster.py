"""Núcleo de red, tolerancia a fallas, elección Bully y consenso por mayoría (3/4).

Cada instancia representa una sucursal del clúster que:
- Escucha mensajes JSON delimitados por salto de línea en el puerto TCP 5000.
- Elige al nodo maestro mediante el algoritmo Bully (mayor ID = mayor capacidad).
- Monitorea la salud del clúster por heartbeats periódicos.
- Coordina escrituras distribuidas exigiendo mayoría de votos (quórum >= 3/4).
- Registra toda la bitácora de elecciones, votos y commits en consenso.log (fuera de SQLite).
"""

import json
import os
import socket
import sqlite3
import threading
import time
import uuid
from datetime import datetime

from eleccion_maestro import EleccionMaestro

PORT = 5000
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(BASE_DIR, "directory.json")
CONSENSO_LOG = os.path.join(BASE_DIR, "consenso.log")
HEARTBEAT_INTERVALO = 3.0
FALLOS_PARA_CAIDA = 2


def obtener_ip_local():
    """Detecta la IP de la interfaz de red local hacia la subred del clúster."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("192.168.1.254", 80))
        ip = s.getsockname()[0]
    except Exception:
        ip = "127.0.0.1"
    finally:
        s.close()
    return ip


def obtener_timestamp():
    """Genera una marca de tiempo legible (YYYY-MM-DD HH:MM:SS) para bitácoras y BD."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class NodoCluster:
    """Administra la comunicación TCP, elección Bully, monitoreo y consenso de una sucursal."""

    def __init__(self, config_file=CONFIG_FILE, log_file=CONSENSO_LOG, callbacks=None):
        """Carga el directorio de nodos, identifica el ID local e inicializa locks de concurrencia."""
        self.log_file = log_file
        self.io_lock = threading.Lock()
        self.estado_lock = threading.Lock()
        # Serializa las escrituras en el maestro para evitar condiciones de carrera entre propuestas.
        self.consenso_lock = threading.RLock()
        self.detener = threading.Event()

        # Hooks inyectados desde logica_inventario.py para desacoplar la red de SQLite.
        self.callbacks = callbacks or {}

        with open(config_file, "r", encoding="utf-8") as f:
            raw = json.load(f)
        self.directorio = {int(k): v for k, v in raw.items()}

        self.mi_ip = obtener_ip_local()
        self.mi_id = self._detectar_mi_id()
        self.mi_alias = self.directorio[self.mi_id]["alias"]

        self.maestro_id = None
        self.en_eleccion = False
        self.eleccion_maestro = EleccionMaestro(self)
        self.fallos_consecutivos = {nid: 0 for nid in self.directorio if nid != self.mi_id}
        self.nodos_caidos = set()
        self.replicas_pendientes = set()
        self.commit_sin_quorum = False
        self.sincronizando = False
        self.lider_listo = False
        self.balota = [0, 0]  # [número de elección, ID]: orden total, independiente del reloj.
        self.ronda_observada = 0

    def _detectar_mi_id(self):
        """Asocia la IP local de la VM con su ID configurado en directory.json."""
        for nid, info in self.directorio.items():
            if info["ip"] == self.mi_ip:
                return nid
        raise RuntimeError(f"La IP local {self.mi_ip} no aparece en {CONFIG_FILE}")

    @property
    def soy_maestro(self):
        """Indica si este nodo ejerce actualmente el rol de coordinador/maestro."""
        return self.maestro_id == self.mi_id

    @property
    def quorum(self):
        """Calcula la mayoría estricta requerida para confirmar escrituras (3 de 4 nodos)."""
        return (len(self.directorio) // 2) + 1

    # ------------------------------------------------------------------
    # Utilidades de I/O y Transporte TCP
    # ------------------------------------------------------------------
    def log_consenso(self, evento):
        """Agrega un evento con timestamp y nodo emisor al archivo externo consenso.log."""
        linea = f"[{obtener_timestamp()}] [Nodo {self.mi_id} - {self.mi_alias}] {evento}"
        with self.io_lock:
            with open(self.log_file, "a", encoding="utf-8") as f:
                f.write(linea + "\n")

    def imprimir(self, texto):
        """Imprime avisos de consola de forma segura entre hilos."""
        with self.io_lock:
            print(texto, flush=True)

    def enviar_paquete(self, destino_id, paquete, timeout=3.0):
        """Envía un paquete JSON por TCP a otro nodo y devuelve su respuesta decodificada."""
        ip = self.directorio[destino_id]["ip"]
        paquete.setdefault("origen_id", self.mi_id)
        paquete.setdefault("timestamp", obtener_timestamp())
        payload = (json.dumps(paquete, ensure_ascii=False) + "\n").encode("utf-8")

        try:
            with socket.create_connection((ip, PORT), timeout=timeout) as sock:
                sock.settimeout(timeout)
                sock.sendall(payload)
                with sock.makefile("r", encoding="utf-8") as stream:
                    linea = stream.readline()
                    if not linea:
                        return None
                    return json.loads(linea)
        except (OSError, ValueError, json.JSONDecodeError):
            return None

    # ------------------------------------------------------------------
    # Arranque, Servidor TCP y Enrutamiento de Mensajes
    # ------------------------------------------------------------------
    def iniciar(self):
        """Levanta el servidor TCP, sincroniza la BD si ya hay maestro, ejecuta Bully e inicia heartbeats."""
        self.sincronizando = True
        threading.Thread(target=self._hilo_servidor, daemon=True).start()
        time.sleep(0.5)

        maestro_detectado = self._descubrir_maestro_existente()
        yo_estaba_caido = False

        if maestro_detectado is not None:
            self.maestro_id = maestro_detectado
            self._sincronizar_con_maestro(maestro_detectado)
            caidos_bd = self._consultar_caidos_bd()
            yo_estaba_caido = self.mi_id in caidos_bd
            self.nodos_caidos.update(caidos_bd - {self.mi_id})

            # En Bully estricto, un nodo recuperado con mayor ID reclama el liderazgo tras sincronizarse.
            if self.mi_id > maestro_detectado and not self.sincronizando:
                self.iniciar_eleccion_bully()
                # Si este nodo figuraba como CAIDA antes de retomar el liderazgo, dispara su retorno de stock.
                if self.soy_maestro and yo_estaba_caido:
                    cb_rec = self.callbacks.get("on_nodo_recuperado")
                    if cb_rec:
                        cb_rec(self.mi_id)
        else:
            self.iniciar_eleccion_bully()
            if not self.soy_maestro and self.maestro_id is not None:
                self._sincronizar_con_maestro(self.maestro_id)

        threading.Thread(target=self._hilo_heartbeat, daemon=True).start()

    def detener_nodo(self):
        """Señaliza a los hilos de red y monitoreo para terminar ordenadamente."""
        self.detener.set()

    def _consultar_caidos_bd(self):
        """Consulta en SQLite qué sucursales están marcadas con estado CAIDA."""
        fn = self.callbacks.get("obtener_nodos_caidos")
        return set(fn()) if fn else set()

    def _hilo_servidor(self):
        """Acepta conexiones TCP entrantes y delega cada petición a un hilo trabajador."""
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("0.0.0.0", PORT))
        server.listen(16)
        server.settimeout(1.0)
        self.imprimir(f"[*] {self.mi_alias} (ID {self.mi_id}, {self.mi_ip}) escuchando en TCP:{PORT}")

        try:
            while not self.detener.is_set():
                try:
                    conn, addr = server.accept()
                    threading.Thread(
                        target=self._atender_conexion, args=(conn, addr), daemon=True
                    ).start()
                except socket.timeout:
                    continue
        finally:
            server.close()

    def _atender_conexion(self, conn, addr):
        """Lee un mensaje JSON por línea, lo procesa y devuelve la respuesta serializada."""
        with conn:
            try:
                conn.settimeout(10.0)
                with conn.makefile("r", encoding="utf-8") as stream:
                    linea = stream.readline()
                if not linea:
                    return
                paquete = json.loads(linea)
                respuesta = self._procesar_paquete(paquete)
                conn.sendall((json.dumps(respuesta, ensure_ascii=False) + "\n").encode("utf-8"))
            except (OSError, ValueError, json.JSONDecodeError):
                pass

    def _procesar_paquete(self, paquete):
        """Despacha cada tipo de mensaje definido en contract_json.md."""
        tipo = paquete.get("tipo")
        origen = paquete.get("origen_id")
        datos = paquete.get("datos", {})

        if tipo == "HEARTBEAT":
            return {
                "tipo": "HEARTBEAT_ACK", "origen_id": self.mi_id,
                "es_maestro": self.soy_maestro, "sincronizado": not self.sincronizando,
                "listo": self.lider_listo,
            }

        if tipo == "QUIEN_ES_MAESTRO":
            return {"tipo": "MAESTRO_ACTUAL", "origen_id": self.mi_id, "maestro_id": self.maestro_id}

        if tipo == "ELECCION":
            return self.eleccion_maestro.recibir_eleccion(origen)

        if tipo == "COORDINADOR":
            return self.eleccion_maestro.recibir_coordinador(origen, datos)

        if tipo == "PREPARAR_LIDER":
            # No toma consenso_lock: la promesa debe poder frenar a un maestro anterior.
            try:
                tablas = self.callbacks["prometer_lider"](datos["balota"])
                self.lider_listo = False
                if origen > self.mi_id:
                    self.maestro_id = origen
                return {"tipo": "PROMESA", "origen_id": self.mi_id, "tablas": tablas}
            except (ValueError, sqlite3.Error) as exc:
                return {"tipo": "RECHAZO", "origen_id": self.mi_id, "detalle": str(exc),
                        "estado": self.callbacks["estado_replica"]()}

        if tipo == "SOLICITUD_OPERACION":
            if not self.soy_maestro:
                return {"tipo": "RESULTADO_OPERACION", "exito": False, "detalle": "Este nodo no es maestro"}
            exito, detalle, res = self.coordinar_consenso(datos["operacion"], datos["payload"])
            return {"tipo": "RESULTADO_OPERACION", "exito": exito, "detalle": detalle, "resultado": res}

        if tipo == "SOLICITUD_SYNC":
            # El maestro mantiene su cola detenida hasta recibir el ACK de importación.
            ok = origen in self.directorio and origen != self.mi_id and self._sincronizar_replica(origen)
            return {"tipo": "SYNC_COMPLETA" if ok else "SYNC_ERROR", "origen_id": self.mi_id}

        if tipo in ("PROPUESTA_CONSENSO", "COMMIT", "APLICAR_SYNC"):
            with self.consenso_lock:
                return self._procesar_escritura(tipo, origen, datos)

        return {"tipo": "ERROR", "detalle": f"Tipo desconocido: {tipo}"}

    def _procesar_escritura(self, tipo, origen, datos):
        """Validación sobre el mismo estado base; copias aceptadas atómicamente en SQLite."""
        balota = datos.get("balota")
        if not isinstance(balota, list) or len(balota) != 2 or balota[1] != origen or origen not in self.directorio:
            return {"tipo": "ERROR", "detalle": "Elección inválida", "origen_id": self.mi_id}
        if tipo == "PROPUESTA_CONSENSO":
            estado = self.callbacks["exportar_bd"]()["_estado"]
            valido = (not self.sincronizando and estado["promesa"] == balota
                      and estado["indice"] == datos["indice_base"] and estado["huella"] == datos["huella_base"])
            motivo = "La réplica debe sincronizarse o existe otra elección."
            if valido:
                valido, motivo = self.callbacks["validar_operacion"](datos["operacion"], datos["payload"])
            self.log_consenso(f"{'VOTO_OK' if valido else 'VOTO_RECHAZO'} tx={datos['tx_id']} motivo={motivo}")
            return {"tipo": "VOTO_OK" if valido else "VOTO_RECHAZO", "tx_id": datos["tx_id"],
                    "origen_id": self.mi_id, "motivo": motivo}
        try:
            self.callbacks["aceptar_estado"](datos["tablas"], balota)
        except (ValueError, KeyError, sqlite3.Error) as exc:
            self.log_consenso(f"COPIA_RECHAZADA origen={origen} motivo={exc}")
            return {"tipo": "COMMIT_ERROR" if tipo == "COMMIT" else "SYNC_ERROR",
                    "origen_id": self.mi_id, "detalle": str(exc), "estado": self.callbacks["estado_replica"]()}
        self.maestro_id = origen
        self.sincronizando = False
        self.log_consenso(f"ESTADO_GUARDADO elección={balota} índice={datos['tablas']['_estado']['indice']}")
        return {"tipo": "COMMIT_ACK" if tipo == "COMMIT" else "SYNC_ACK",
                "origen_id": self.mi_id, "tx_id": datos.get("tx_id")}

    # ------------------------------------------------------------------
    # Algoritmo Bully (Elección de Maestro)
    # ------------------------------------------------------------------
    def _descubrir_maestro_existente(self):
        """Consulta a los demás nodos (de mayor a menor ID) si ya existe un maestro activo."""
        for nid in sorted(self.directorio.keys(), reverse=True):
            if nid == self.mi_id:
                continue
            resp = self.enviar_paquete(nid, {"tipo": "QUIEN_ES_MAESTRO"}, timeout=1.5)
            if resp and resp.get("maestro_id") in self.directorio and resp["maestro_id"] != self.mi_id:
                return resp["maestro_id"]
        return None

    def recuperar_liderazgo(self):
        """Prometer -> recuperar el último estado aceptado -> guardarlo en una mayoría."""
        with self.consenso_lock:
            if not self.soy_maestro:
                return False
            self.lider_listo = False
            actual = self.callbacks["estado_replica"]()
            self.balota = [max(actual["promesa"][0], self.ronda_observada) + 1, self.mi_id]
            try:
                propia = self.callbacks["prometer_lider"](self.balota)
            except (ValueError, sqlite3.Error):
                return False  # Otra elección avanzó entre la lectura y la promesa local.
            promesas = [propia]
            for nid in self.directorio:
                if nid == self.mi_id:
                    continue
                resp = self.enviar_paquete(nid, {"tipo": "PREPARAR_LIDER", "datos": {"balota": self.balota}}, timeout=2)
                if resp and resp.get("tipo") == "PROMESA":
                    promesas.append(resp["tablas"])
                elif resp and "estado" in resp:
                    self.ronda_observada = max(self.ronda_observada, resp["estado"]["promesa"][0])
            if len(promesas) < self.quorum:
                return False
            orden = lambda t: (t["_estado"]["indice"], t["_estado"]["aceptada"])
            elegida = max(promesas, key=orden)
            if any(orden(t) == orden(elegida) and t["_estado"]["huella"] != elegida["_estado"]["huella"] for t in promesas):
                self.log_consenso("RECUPERACION_DETENIDA: copias iniciales incompatibles; no se sobrescriben")
                return False
            try:
                self.callbacks["aceptar_estado"](elegida, self.balota)
            except (ValueError, sqlite3.Error):
                return False
            copia = self.callbacks["exportar_bd"]()
            self.replicas_pendientes = set(self.directorio) - {self.mi_id}
            for nid in sorted(self.replicas_pendientes):
                self._enviar_estado(nid, copia)
            if len(self.directorio) - len(self.replicas_pendientes) < self.quorum:
                return False
            if self.callbacks["estado_replica"]()["promesa"] != self.balota:
                return False
            self.maestro_id = self.mi_id
            self.lider_listo = True
            self.sincronizando = False
            self.commit_sin_quorum = False
            self.log_consenso(f"LIDER_RECUPERADO elección={self.balota} índice={copia['_estado']['indice']}")
            self.eleccion_maestro._anunciar_coordinador()
            return True

    def _enviar_estado(self, nid, copia, tipo="APLICAR_SYNC", tx_id=None):
        datos = {"tablas": copia, "balota": self.balota, "tx_id": tx_id}
        resp = self.enviar_paquete(nid, {"tipo": tipo, "datos": datos}, timeout=5)
        if (resp and resp.get("tipo") == ("COMMIT_ACK" if tipo == "COMMIT" else "SYNC_ACK")
                and resp.get("origen_id") == nid and (tipo != "COMMIT" or resp.get("tx_id") == tx_id)):
            self.replicas_pendientes.discard(nid)
            return True
        if resp and "estado" in resp:
            self.ronda_observada = max(self.ronda_observada, resp["estado"]["promesa"][0])
            if resp["estado"]["promesa"] > self.balota or resp["estado"]["indice"] > copia["_estado"]["indice"]:
                self.lider_listo = False
        return False

    def _sincronizar_con_maestro(self, maestro_id):
        if maestro_id not in self.directorio or maestro_id == self.mi_id:
            return False
        self.sincronizando = True
        resp = self.enviar_paquete(maestro_id, {"tipo": "SOLICITUD_SYNC"}, timeout=60)
        return bool(resp and resp.get("tipo") == "SYNC_COMPLETA" and not self.sincronizando)

    def _sincronizar_replica(self, nid):
        with self.consenso_lock:
            if not self.soy_maestro:
                return False
            if not self.lider_listo and not self.recuperar_liderazgo():
                return False
            self.replicas_pendientes.add(nid)
            return self._enviar_estado(nid, self.callbacks["exportar_bd"]())

    def _reparar_replicas(self):
        with self.consenso_lock:
            if not self.lider_listo:
                self.recuperar_liderazgo()
                return
            for nid in sorted(self.replicas_pendientes - self.nodos_caidos):
                self._sincronizar_replica(nid)

    def iniciar_eleccion_bully(self):
        """Inicia una elección de maestro desde el arranque o el monitoreo."""
        self.eleccion_maestro.iniciar()

    # ------------------------------------------------------------------
    # Monitoreo de Salud (Heartbeats)
    # ------------------------------------------------------------------
    def _hilo_heartbeat(self):
        """Bucle periódico de detección de fallas: el maestro vigila sucursales; seguidores vigilan al maestro."""
        while not self.detener.is_set():
            time.sleep(HEARTBEAT_INTERVALO)
            if self.soy_maestro:
                self._reparar_replicas()
                if self.lider_listo:
                    self._verificar_sucursales()
            else:
                self._verificar_maestro()

    def _verificar_maestro(self):
        """Comprueba si el maestro responde; tras FALLOS_PARA_CAIDA inicia elección Bully."""
        if self.maestro_id is None:
            self.iniciar_eleccion_bully()
            return
        if self.maestro_id == self.mi_id:
            return
        resp = self.enviar_paquete(self.maestro_id, {"tipo": "HEARTBEAT"}, timeout=2.0)
        if resp and resp.get("tipo") == "HEARTBEAT_ACK":
            self.fallos_consecutivos[self.maestro_id] = 0
            if self.sincronizando and resp.get("listo"):
                self._sincronizar_con_maestro(self.maestro_id)
        else:
            self.fallos_consecutivos[self.maestro_id] += 1
            if self.fallos_consecutivos[self.maestro_id] >= FALLOS_PARA_CAIDA:
                caido = self.maestro_id
                self.fallos_consecutivos[caido] = 0
                self.nodos_caidos.add(caido)
                self.log_consenso(f"FALLA_DETECTADA Maestro Nodo {caido}")
                self.imprimir(f"\n[!] Maestro Nodo {caido} no responde. Iniciando elección Bully...")
                self.iniciar_eleccion_bully()
                # Si este nodo ganó la elección, redistribuye el inventario del maestro anterior.
                if self.soy_maestro:
                    cb_caida = self.callbacks.get("on_nodo_caido")
                    if cb_caida:
                        cb_caida(caido)

    def _verificar_sucursales(self):
        """El maestro sondea a cada sucursal y dispara redistribución o devolución ante cambios de estado."""
        if not self.lider_listo and not self.recuperar_liderazgo():
            return
        for nid in self.directorio:
            if nid == self.mi_id:
                continue
            resp = self.enviar_paquete(nid, {"tipo": "HEARTBEAT"}, timeout=2.0)
            if resp and resp.get("tipo") == "HEARTBEAT_ACK":
                self.fallos_consecutivos[nid] = 0
                if nid in self.replicas_pendientes or nid in self.nodos_caidos or not resp.get("sincronizado", True):
                    if not self._sincronizar_replica(nid):
                        continue
                if nid in self.nodos_caidos or nid in self._consultar_caidos_bd():
                    self.nodos_caidos.discard(nid)
                    self.log_consenso(f"NODO_RECUPERADO Nodo {nid}")
                    self.imprimir(f"\n[*] Nodo {nid} ha regresado al clúster.")
                    cb_rec = self.callbacks.get("on_nodo_recuperado")
                    if cb_rec:
                        cb_rec(nid)
            else:
                self.fallos_consecutivos[nid] += 1
                if self.fallos_consecutivos[nid] == FALLOS_PARA_CAIDA and nid not in self.nodos_caidos:
                    self.nodos_caidos.add(nid)
                    self.log_consenso(f"FALLA_DETECTADA Sucursal Nodo {nid}")
                    self.imprimir(f"\n[!] Sucursal Nodo {nid} caída. Iniciando redistribución...")
                    cb_caida = self.callbacks.get("on_nodo_caido")
                    if cb_caida:
                        cb_caida(nid)
                # Si la caída ocurrió sin quórum y después regresa la mayoría, reintenta la redistribución.
                elif (
                    nid in self.nodos_caidos
                    and (len(self.directorio) - len(self.nodos_caidos)) >= self.quorum
                    and nid not in self._consultar_caidos_bd()
                ):
                    cb_caida = self.callbacks.get("on_nodo_caido")
                    if cb_caida:
                        cb_caida(nid)

    # ------------------------------------------------------------------
    # Consenso por Mayoría (API que llaman CLI y Lógica de Inventario)
    # ------------------------------------------------------------------
    def solicitar_operacion(self, operacion, payload):
        """Punto de entrada único para escrituras: coordina localmente si es maestro o reenvía al maestro."""
        if self.sincronizando:
            return False, "El nodo se está sincronizando. Intenta de nuevo al terminar.", None
        if self.soy_maestro:
            return self.coordinar_consenso(operacion, payload)

        if self.maestro_id is None:
            return False, "No hay maestro disponible en el clúster.", None

        resp = self.enviar_paquete(
            self.maestro_id,
            {"tipo": "SOLICITUD_OPERACION", "datos": {"operacion": operacion, "payload": payload}},
            timeout=60.0,
        )
        if not resp:
            return False, "Sin respuesta del maestro.", None
        return resp.get("exito", False), resp.get("detalle", ""), resp.get("resultado")

    def coordinar_consenso(self, operacion, payload):
        """Valida por mayoría y confirma el mismo estado numerado en una mayoría."""
        with self.consenso_lock:
            if not self.soy_maestro:
                return False, "No hay un maestro disponible.", None
            if self.callbacks["estado_replica"]()["promesa"] != self.balota:
                self.lider_listo = False
            if not self.lider_listo and not self.recuperar_liderazgo():
                return False, "Coordinador en preparación: se necesita una mayoría para recuperar el estado.", None
            self._reparar_replicas()
            if not self.lider_listo:
                return False, "Se está recuperando una elección o un estado más reciente.", None
            if not isinstance(payload, dict):
                return False, "Los datos deben ser un objeto JSON.", None
            tx_id = uuid.uuid4().hex
            payload = dict(payload, fecha=obtener_timestamp())
            base = self.callbacks["exportar_bd"]()["_estado"]
            valido, motivo = self.callbacks["validar_operacion"](operacion, payload)
            if not valido:
                return False, motivo, None
            datos = {"tx_id": tx_id, "operacion": operacion, "payload": payload,
                     "balota": self.balota, "indice_base": base["indice"], "huella_base": base["huella"]}
            votos, participantes = 1, []
            for nid in self.directorio:
                if nid == self.mi_id or nid in self.nodos_caidos or nid in self.replicas_pendientes:
                    continue
                resp = self.enviar_paquete(nid, {"tipo": "PROPUESTA_CONSENSO", "datos": datos})
                if resp and resp.get("tipo") == "VOTO_OK" and resp.get("tx_id") == tx_id and resp.get("origen_id") == nid:
                    votos += 1
                    participantes.append(nid)
            self.log_consenso(f"CONTEO_VOTOS tx={tx_id} votos={votos}/{len(self.directorio)}")
            if votos < self.quorum:
                self.lider_listo = False
                return False, f"Consenso fallido: {votos} votos; se requieren {self.quorum}.", None
            self.lider_listo = False  # Cualquier interrupción obliga a recuperar antes de otra operación.
            try:
                resultado = self.callbacks["aplicar_operacion"](operacion, payload, {
                    "balota": self.balota, "indice_base": base["indice"],
                })
            except (ValueError, KeyError, sqlite3.Error) as exc:
                return False, str(exc), None
            copia = self.callbacks["exportar_bd"]()
            self.replicas_pendientes = set(self.directorio) - {self.mi_id}
            for nid in participantes:
                self._enviar_estado(nid, copia, "COMMIT", tx_id)
            for nid in sorted(self.replicas_pendientes - self.nodos_caidos):
                self._enviar_estado(nid, copia)
            confirmados = len(self.directorio) - len(self.replicas_pendientes)
            if confirmados < self.quorum or self.callbacks["estado_replica"]()["promesa"] != self.balota:
                self.commit_sin_quorum = True
                return False, "Resultado pendiente: consulta el resultado antes de repetir la operación.", resultado
            self.lider_listo = True
            self.commit_sin_quorum = False
            self.log_consenso(f"COMMIT_EXITOSO tx={tx_id} índice={copia['_estado']['indice']} confirmados={confirmados}")
            return True, "Operación confirmada por consenso.", resultado


if __name__ == "__main__":
    from cli_app import main
    main()
