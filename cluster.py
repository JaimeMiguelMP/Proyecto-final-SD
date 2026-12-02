"""Núcleo de red, tolerancia a fallas, exclusión mutua centralizada, elección Bully y consenso (3/4).

Cada instancia representa una sucursal del clúster que:
- Escucha mensajes JSON delimitados por salto de línea en el puerto TCP 5000.
- Elige al nodo maestro mediante el algoritmo Bully (mayor ID = mayor capacidad).
- Monitorea la salud del clúster por heartbeats periódicos.
- Gestiona la exclusión mutua centralizada por timestamps en el maestro (MUTEX_REQUEST/GRANT/RELEASE).
- Coordina escrituras distribuidas exigiendo mayoría de votos (quórum >= 3/4).
- Registra toda la bitácora de elecciones, exclusión mutua, votos y commits en consenso.log (fuera de SQLite).
"""

import json
import os
import socket
import sys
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
MUTEX_LEASE_SEGUNDOS = 25.0
MUTEX_ESPERA_MAX = 30.0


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
    """Administra la comunicación TCP, elección Bully, exclusión mutua, monitoreo y consenso de una sucursal."""

    def __init__(self, config_file=CONFIG_FILE, log_file=CONSENSO_LOG, callbacks=None):
        """Carga el directorio de nodos, identifica el ID local e inicializa locks de concurrencia."""
        self.log_file = log_file
        self.io_lock = threading.Lock()
        self.estado_lock = threading.Lock()
        # Serializa las escrituras en el maestro para evitar condiciones de carrera entre propuestas.
        self.consenso_lock = threading.RLock()
        self.detener = threading.Event()

        # Estado de exclusión mutua centralizada por timestamps en el coordinador (Tanenbaum, sec. 6.3.1).
        self.mutex_cond = threading.Condition(threading.Lock())
        self.mutex_dueno = None
        self.mutex_cola = []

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
        # Registro en memoria de propuestas votadas (tx_id -> (maestro, operacion, payload))
        # para rechazar cualquier COMMIT que no corresponda a una votación previa del maestro.
        self.propuestas_validadas = {}
        self.replicas_pendientes = set()
        self.commit_sin_quorum = False
        self.sincronizando = False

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
        """Agrega un evento con timestamp legible (YYYY-MM-DD HH:MM:SS) y nodo emisor a consenso.log."""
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
    # Exclusión Mutua Centralizada por Timestamps (Coordinador)
    # ------------------------------------------------------------------
    def _expirar_mutex_si_vencido(self):
        """Libera la sección crítica si el titular excedió su tiempo máximo de tenencia (lease)."""
        if self.mutex_dueno is not None and time.monotonic() >= self.mutex_dueno["expira"]:
            expirado = self.mutex_dueno
            self.mutex_dueno = None
            self.log_consenso(
                f"MUTEX_LEASE_EXPIRADO token={expirado['token']} nodo={expirado['nodo_id']} "
                f"op={expirado['operacion']}"
            )
            self.mutex_cond.notify_all()

    def _reiniciar_mutex(self):
        """Limpia el estado del coordinador de exclusión mutua cuando este nodo deja de ser maestro."""
        with self.mutex_cond:
            self.mutex_dueno = None
            self.mutex_cola.clear()
            self.mutex_cond.notify_all()

    def _liberar_mutex_por_caida(self, nid):
        """Revoca el permiso y descarta solicitudes en cola si una sucursal se detecta caída."""
        with self.mutex_cond:
            cambio = False
            if self.mutex_dueno is not None and self.mutex_dueno["nodo_id"] == nid:
                expirado = self.mutex_dueno
                self.mutex_dueno = None
                cambio = True
                self.log_consenso(
                    f"MUTEX_LIBERADO_CAIDA token={expirado['token']} nodo={nid} "
                    f"op={expirado['operacion']}"
                )
            antes = len(self.mutex_cola)
            self.mutex_cola = [item for item in self.mutex_cola if item[1] != nid]
            if len(self.mutex_cola) != antes:
                cambio = True
            if cambio:
                self.mutex_cond.notify_all()

    def _validar_dueno_mutex(self, nodo_id, token):
        """Comprueba que el emisor posea el permiso vigente de exclusión mutua antes de escribir."""
        with self.mutex_cond:
            self._expirar_mutex_si_vencido()
            return (
                self.mutex_dueno is not None
                and self.mutex_dueno["nodo_id"] == nodo_id
                and self.mutex_dueno["token"] == token
            )

    def _atender_mutex_request(self, origen, datos):
        """Encola la solicitud ordenada por (timestamp, nodo_id) y concede MUTEX_GRANT en turno."""
        if origen not in self.directorio:
            return {"tipo": "MUTEX_DENIED", "detalle": "Nodo no reconocido en el directorio."}
        if not self.soy_maestro or self.sincronizando:
            return {"tipo": "MUTEX_DENIED", "detalle": "Este nodo no es un maestro disponible."}

        token = datos.get("token") or f"mtx-{uuid.uuid4().hex[:8]}"
        operacion = datos.get("operacion", "OPERACION")
        ts_legible = str(datos.get("timestamp") or obtener_timestamp())
        try:
            ts_orden = float(datos.get("timestamp_orden"))
        except (TypeError, ValueError):
            ts_orden = time.time()

        entrada = (ts_orden, origen, token, ts_legible, operacion)
        limite = time.monotonic() + MUTEX_ESPERA_MAX

        with self.mutex_cond:
            self._expirar_mutex_si_vencido()
            self.mutex_cola.append(entrada)
            self.mutex_cola.sort(key=lambda item: (item[0], item[1], item[2]))
            self.log_consenso(
                f"MUTEX_REQUEST token={token} nodo={origen} op={operacion} ts={ts_legible}"
            )
            if self.mutex_dueno is not None:
                self.log_consenso(
                    f"MUTEX_EN_COLA token={token} nodo={origen} "
                    f"ocupado_por=Nodo {self.mutex_dueno['nodo_id']} cola={len(self.mutex_cola)}"
                )

            while True:
                if self.detener.is_set() or not self.soy_maestro or self.sincronizando:
                    if entrada in self.mutex_cola:
                        self.mutex_cola.remove(entrada)
                    return {"tipo": "MUTEX_DENIED", "token": token, "detalle": "Cambio de maestro durante la espera."}

                if entrada not in self.mutex_cola:
                    return {"tipo": "MUTEX_DENIED", "token": token, "detalle": "Solicitud cancelada por el coordinador."}

                self._expirar_mutex_si_vencido()

                if self.mutex_dueno is None and self.mutex_cola[0] == entrada:
                    self.mutex_cola.pop(0)
                    self.mutex_dueno = {
                        "nodo_id": origen,
                        "token": token,
                        "operacion": operacion,
                        "ts": ts_legible,
                        "expira": time.monotonic() + MUTEX_LEASE_SEGUNDOS,
                    }
                    self.log_consenso(
                        f"MUTEX_GRANT token={token} nodo={origen} op={operacion} ts={ts_legible}"
                    )
                    return {
                        "tipo": "MUTEX_GRANT",
                        "token": token,
                        "origen_id": self.mi_id,
                    }

                restante = limite - time.monotonic()
                if restante <= 0:
                    if entrada in self.mutex_cola:
                        self.mutex_cola.remove(entrada)
                    self.log_consenso(f"MUTEX_TIMEOUT token={token} nodo={origen} op={operacion}")
                    return {
                        "tipo": "MUTEX_DENIED",
                        "token": token,
                        "detalle": "Tiempo de espera agotado para entrar a la sección crítica.",
                    }

                espera = min(0.5, restante)
                if self.mutex_dueno is not None:
                    espera = min(espera, max(0.05, self.mutex_dueno["expira"] - time.monotonic()))
                self.mutex_cond.wait(timeout=espera)

    def _atender_mutex_release(self, origen, token):
        """Libera la sección crítica si coincide el titular y despierta al siguiente en la cola."""
        with self.mutex_cond:
            if (
                self.mutex_dueno is not None
                and self.mutex_dueno["nodo_id"] == origen
                and self.mutex_dueno["token"] == token
            ):
                op = self.mutex_dueno["operacion"]
                self.mutex_dueno = None
                self.log_consenso(f"MUTEX_RELEASE token={token} nodo={origen} op={op}")
                self.mutex_cond.notify_all()
            return {"tipo": "MUTEX_RELEASE_ACK", "token": token, "origen_id": self.mi_id}

    def _adquirir_mutex(self, maestro_id, operacion):
        """Solicita permiso de exclusión mutua al maestro con timestamp legible y de ordenamiento."""
        ahora = datetime.now()
        ts_legible = ahora.strftime("%Y-%m-%d %H:%M:%S")
        ts_orden = ahora.timestamp()
        token = f"mtx-{uuid.uuid4().hex[:8]}"
        datos = {
            "token": token,
            "operacion": operacion,
            "timestamp": ts_legible,
            "timestamp_orden": ts_orden,
        }

        if maestro_id == self.mi_id:
            resp = self._atender_mutex_request(self.mi_id, datos)
        else:
            self.log_consenso(
                f"MUTEX_REQUEST_ENVIADO token={token} op={operacion} ts={ts_legible} maestro=Nodo {maestro_id}"
            )
            resp = self.enviar_paquete(
                maestro_id,
                {"tipo": "MUTEX_REQUEST", "datos": datos},
                timeout=MUTEX_ESPERA_MAX + 5.0,
            )

        if resp and resp.get("tipo") == "MUTEX_GRANT" and resp.get("token") == token:
            if maestro_id != self.mi_id:
                self.log_consenso(
                    f"MUTEX_GRANT_RECIBIDO token={token} op={operacion} maestro=Nodo {maestro_id}"
                )
            return True, token, "OK"

        detalle = (
            resp.get("detalle", "Permiso de exclusión mutua denegado.")
            if resp
            else "Sin respuesta del maestro al solicitar exclusión mutua."
        )
        return False, None, detalle

    def _liberar_mutex(self, maestro_id, token):
        """Notifica al maestro la salida de la sección crítica para conceder el turno al siguiente nodo."""
        if not token:
            return
        if maestro_id == self.mi_id:
            self._atender_mutex_release(self.mi_id, token)
        else:
            self.enviar_paquete(
                maestro_id,
                {"tipo": "MUTEX_RELEASE", "datos": {"token": token}},
                timeout=3.0,
            )
            self.log_consenso(f"MUTEX_RELEASE_ENVIADO token={token} maestro=Nodo {maestro_id}")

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
            if not self._sincronizar_con_maestro(maestro_detectado):
                raise RuntimeError("No se pudo sincronizar con el maestro. Vuelve a iniciar este nodo.")
            caidos_bd = self._consultar_caidos_bd()
            yo_estaba_caido = self.mi_id in caidos_bd
            self.nodos_caidos.update(caidos_bd - {self.mi_id})

            # En Bully estricto, un nodo recuperado con mayor ID reclama el liderazgo tras sincronizarse.
            if self.mi_id > maestro_detectado:
                self.iniciar_eleccion_bully()
                # Si este nodo figuraba como CAIDA antes de retomar el liderazgo, dispara su retorno de stock.
                if self.soy_maestro and yo_estaba_caido:
                    cb_rec = self.callbacks.get("on_nodo_recuperado")
                    if cb_rec:
                        cb_rec(self.mi_id)
        else:
            self.iniciar_eleccion_bully()
            if not self.soy_maestro and not self._sincronizar_con_maestro(self.maestro_id):
                raise RuntimeError("No se pudo sincronizar con el maestro. Vuelve a iniciar este nodo.")

        threading.Thread(target=self._hilo_heartbeat, daemon=True).start()

    def detener_nodo(self):
        """Señaliza a los hilos de red y monitoreo para terminar ordenadamente."""
        self.detener.set()
        self._reiniciar_mutex()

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
        paquete = None
        respuesta = None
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
                # Si se concedió MUTEX_GRANT pero el solicitante cerró el socket antes de recibirlo, se libera.
                if respuesta and respuesta.get("tipo") == "MUTEX_GRANT" and paquete:
                    self._atender_mutex_release(paquete.get("origen_id"), respuesta.get("token"))

    def _procesar_paquete(self, paquete):
        """Despacha cada tipo de mensaje definido en contract_json.md."""
        tipo = paquete.get("tipo")
        origen = paquete.get("origen_id")
        datos = paquete.get("datos", {})

        if tipo == "HEARTBEAT":
            return {
                "tipo": "HEARTBEAT_ACK", "origen_id": self.mi_id,
                "es_maestro": self.soy_maestro, "sincronizado": not self.sincronizando,
            }

        if tipo == "QUIEN_ES_MAESTRO":
            return {"tipo": "MAESTRO_ACTUAL", "origen_id": self.mi_id, "maestro_id": self.maestro_id}

        if tipo == "ELECCION":
            return self.eleccion_maestro.recibir_eleccion(origen)

        if tipo == "COORDINADOR":
            resp = self.eleccion_maestro.recibir_coordinador(origen, datos.get("maestro_id"))
            if not self.soy_maestro:
                self._reiniciar_mutex()
            return resp

        if tipo == "MUTEX_REQUEST":
            return self._atender_mutex_request(origen, datos)

        if tipo == "MUTEX_RELEASE":
            return self._atender_mutex_release(origen, datos.get("token"))

        if tipo == "SOLICITUD_OPERACION":
            if not self.soy_maestro:
                return {"tipo": "RESULTADO_OPERACION", "exito": False, "detalle": "Este nodo no es maestro"}
            token = datos.get("mutex_token")
            if not self._validar_dueno_mutex(origen, token):
                self.log_consenso(
                    f"OPERACION_SIN_MUTEX nodo={origen} op={datos.get('operacion')} token={token}"
                )
                return {
                    "tipo": "RESULTADO_OPERACION",
                    "exito": False,
                    "detalle": "Permiso de exclusión mutua inválido o expirado. Intenta de nuevo.",
                    "resultado": None,
                }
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
        """Serializa votos, aplicación de cambios e importación en cada réplica."""
        if tipo == "APLICAR_SYNC":
            if origen != self.maestro_id:
                return {"tipo": "SYNC_ERROR", "origen_id": self.mi_id}
            importar_fn = self.callbacks.get("importar_bd")
            if not importar_fn:
                return {"tipo": "SYNC_ERROR", "origen_id": self.mi_id}
            try:
                importar_fn(datos["tablas"])
            except Exception as exc:
                self.sincronizando = True
                self.log_consenso(f"SYNC_ERROR error={exc}")
                return {"tipo": "SYNC_ERROR", "origen_id": self.mi_id}
            self.propuestas_validadas.clear()
            self.replicas_pendientes.clear()
            self.commit_sin_quorum = False
            self.sincronizando = False
            self.log_consenso(f"SYNC_RECIBIDA desde Maestro Nodo {origen}")
            return {"tipo": "SYNC_ACK", "origen_id": self.mi_id}

        if tipo == "PROPUESTA_CONSENSO":
            tx_id = datos.get("tx_id")
            operacion = datos.get("operacion")
            payload = datos.get("payload")
            if origen != self.maestro_id or self.sincronizando:
                self.log_consenso(f"VOTO_RECHAZO tx={tx_id} op={operacion} motivo=origen_no_maestro")
                return {
                    "tipo": "VOTO_RECHAZO",
                    "tx_id": tx_id,
                    "motivo": "El emisor no es el maestro actual o la réplica se está sincronizando",
                    "origen_id": self.mi_id,
                }
            validar_fn = self.callbacks.get("validar_operacion")
            valido, motivo = validar_fn(operacion, payload) if validar_fn else (True, "OK")
            if valido:
                with self.estado_lock:
                    self.propuestas_validadas[tx_id] = (origen, operacion, payload)
                self.log_consenso(f"VOTO_OK tx={tx_id} op={operacion}")
                return {"tipo": "VOTO_OK", "tx_id": tx_id, "origen_id": self.mi_id}
            self.log_consenso(f"VOTO_RECHAZO tx={tx_id} op={operacion} motivo={motivo}")
            return {"tipo": "VOTO_RECHAZO", "tx_id": tx_id, "motivo": motivo, "origen_id": self.mi_id}

        if tipo == "COMMIT":
            tx_id = datos.get("tx_id")
            operacion = datos.get("operacion")
            payload = datos.get("payload")
            with self.estado_lock:
                esperada = self.propuestas_validadas.pop(tx_id, None)
            if self.sincronizando or origen != self.maestro_id or esperada != (origen, operacion, payload):
                self.log_consenso(f"COMMIT_RECHAZADO tx={tx_id} op={operacion} origen={origen}")
                return {
                    "tipo": "COMMIT_ERROR",
                    "tx_id": tx_id,
                    "detalle": "COMMIT sin propuesta previa del maestro",
                    "origen_id": self.mi_id,
                }
            aplicar_fn = self.callbacks.get("aplicar_operacion")
            if aplicar_fn:
                try:
                    aplicar_fn(operacion, payload)
                except Exception as exc:
                    self.log_consenso(f"COMMIT_ERROR tx={tx_id} op={operacion} error={exc}")
                    return {"tipo": "COMMIT_ERROR", "tx_id": tx_id, "detalle": str(exc), "origen_id": self.mi_id}
            self.log_consenso(f"COMMIT_APLICADO tx={tx_id} op={operacion}")
            return {"tipo": "COMMIT_ACK", "tx_id": tx_id, "origen_id": self.mi_id}

    # ------------------------------------------------------------------
    # Algoritmo Bully (Elección de Maestro)
    # ------------------------------------------------------------------
    def _descubrir_maestro_existente(self):
        """Consulta a los demás nodos (de mayor a menor ID) si ya existe un maestro activo."""
        for nid in sorted(self.directorio.keys(), reverse=True):
            if nid == self.mi_id:
                continue
            resp = self.enviar_paquete(nid, {"tipo": "QUIEN_ES_MAESTRO"}, timeout=1.5)
            if resp and resp.get("maestro_id") is not None:
                return resp["maestro_id"]
        return None

    def _sincronizar_con_maestro(self, maestro_id):
        """Pide al maestro que envíe e importe la copia antes de reabrir las escrituras."""
        with self.consenso_lock:
            self.sincronizando = True
        # No mantener el lock local: el maestro debe poder devolver APLICAR_SYNC.
        resp = self.enviar_paquete(maestro_id, {"tipo": "SOLICITUD_SYNC"}, timeout=5.0)
        return bool(resp and resp.get("tipo") == "SYNC_COMPLETA" and not self.sincronizando)

    def _sincronizar_replica(self, nid):
        """Copia completa bajo el mismo lock que las ventas: exportar -> importar -> ACK."""
        with self.consenso_lock:
            if not self.soy_maestro or self.sincronizando:
                return False
            self.replicas_pendientes.add(nid)
            exportar_fn = self.callbacks.get("exportar_bd")
            if not exportar_fn:
                return False
            resp = self.enviar_paquete(nid, {
                "tipo": "APLICAR_SYNC", "datos": {"tablas": exportar_fn()},
            }, timeout=5.0)
            if resp and resp.get("tipo") == "SYNC_ACK" and resp.get("origen_id") == nid:
                self.replicas_pendientes.discard(nid)
                self.log_consenso(f"SYNC_CONFIRMADA Nodo {nid}")
                return True
            return False

    def _reparar_replicas(self):
        """Reintenta las copias pendientes antes de aceptar otra escritura."""
        with self.consenso_lock:
            for nid in sorted(self.replicas_pendientes - self.nodos_caidos):
                self._sincronizar_replica(nid)

    def iniciar_eleccion_bully(self):
        """Inicia una elección de maestro desde el arranque o el monitoreo."""
        self.eleccion_maestro.iniciar()
        if not self.soy_maestro:
            self._reiniciar_mutex()

    # ------------------------------------------------------------------
    # Monitoreo de Salud (Heartbeats)
    # ------------------------------------------------------------------
    def _hilo_heartbeat(self):
        """Bucle periódico de detección de fallas: el maestro vigila sucursales; seguidores vigilan al maestro."""
        while not self.detener.is_set():
            time.sleep(HEARTBEAT_INTERVALO)
            if self.soy_maestro:
                self._reparar_replicas()
                self._verificar_sucursales()
            else:
                self._verificar_maestro()

    def _verificar_maestro(self):
        """Comprueba si el maestro responde; tras FALLOS_PARA_CAIDA inicia elección Bully."""
        if self.maestro_id is None or self.maestro_id == self.mi_id:
            return
        resp = self.enviar_paquete(self.maestro_id, {"tipo": "HEARTBEAT"}, timeout=2.0)
        if resp and resp.get("tipo") == "HEARTBEAT_ACK":
            self.fallos_consecutivos[self.maestro_id] = 0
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
        for nid in self.directorio:
            if nid == self.mi_id:
                continue
            resp = self.enviar_paquete(nid, {"tipo": "HEARTBEAT"}, timeout=2.0)
            if resp and resp.get("tipo") == "HEARTBEAT_ACK":
                self.fallos_consecutivos[nid] = 0
                if nid in self.replicas_pendientes or nid in self.nodos_caidos or not resp.get("sincronizado", True):
                    if not self._sincronizar_replica(nid):
                        continue
                if nid in self.nodos_caidos:
                    self.nodos_caidos.remove(nid)
                    self.log_consenso(f"NODO_RECUPERADO Nodo {nid}")
                    self.imprimir(f"\n[*] Nodo {nid} ha regresado al clúster.")
                    cb_rec = self.callbacks.get("on_nodo_recuperado")
                    if cb_rec:
                        cb_rec(nid)
            else:
                self.fallos_consecutivos[nid] += 1
                if self.fallos_consecutivos[nid] == FALLOS_PARA_CAIDA and nid not in self.nodos_caidos:
                    self.nodos_caidos.add(nid)
                    self._liberar_mutex_por_caida(nid)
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
        """Punto de entrada único para escrituras: adquiere exclusión mutua centralizada y ejecuta consenso."""
        if self.sincronizando:
            return False, "El nodo se está sincronizando. Intenta de nuevo al terminar.", None

        maestro_objetivo = self.maestro_id
        if maestro_objetivo is None:
            return False, "No hay maestro disponible en el clúster.", None

        ok_mutex, token, detalle_mutex = self._adquirir_mutex(maestro_objetivo, operacion)
        if not ok_mutex:
            return False, detalle_mutex, None

        try:
            if maestro_objetivo == self.mi_id:
                if not self.soy_maestro:
                    return False, "Este nodo dejó de ser maestro antes de ejecutar la operación.", None
                return self.coordinar_consenso(operacion, payload)

            resp = self.enviar_paquete(
                maestro_objetivo,
                {
                    "tipo": "SOLICITUD_OPERACION",
                    "datos": {
                        "operacion": operacion,
                        "payload": payload,
                        "mutex_token": token,
                    },
                },
                timeout=60.0,
            )
            if not resp:
                return False, "Sin respuesta del maestro.", None
            return resp.get("exito", False), resp.get("detalle", ""), resp.get("resultado")
        finally:
            self._liberar_mutex(maestro_objetivo, token)

    def coordinar_consenso(self, operacion, payload):
        """Ejecuta el protocolo de consenso por mayoría (3/4): validar -> votar -> commit."""
        with self.consenso_lock:
            if not self.soy_maestro or self.sincronizando:
                return False, "No hay un maestro listo para confirmar la operación.", None
            self._reparar_replicas()
            if self.commit_sin_quorum:
                if len(self.directorio) - len(self.replicas_pendientes) < self.quorum:
                    return False, "Hay una operación pendiente de replicar. Se esperan más nodos antes de aceptar cambios.", None
                self.commit_sin_quorum = False
            tx_id = f"tx-{uuid.uuid4().hex[:8]}"
            payload_resuelto = dict(payload)
            # El maestro fija una única fecha para que las 4 réplicas guarden registros idénticos.
            payload_resuelto.setdefault("fecha", obtener_timestamp())

            self.log_consenso(f"PROPUESTA_INICIADA tx={tx_id} op={operacion}")

            # 1. Validación local del maestro (bloqueo optimista, capacidad e integridad)
            validar_fn = self.callbacks.get("validar_operacion")
            if validar_fn:
                ok_local, motivo = validar_fn(operacion, payload_resuelto)
                if not ok_local:
                    self.log_consenso(f"ABORT_LOCAL tx={tx_id} op={operacion} motivo={motivo}")
                    return False, motivo, None

            # 2. Recolectar votos del clúster (el maestro ya aporta 1 voto a favor)
            votos_ok = 1
            participantes = []
            motivos_rechazo = []
            for nid in self.directorio:
                if nid == self.mi_id or nid in self.nodos_caidos or nid in self.replicas_pendientes:
                    continue
                resp = self.enviar_paquete(
                    nid,
                    {
                        "tipo": "PROPUESTA_CONSENSO",
                        "datos": {"tx_id": tx_id, "operacion": operacion, "payload": payload_resuelto},
                    },
                    timeout=3.0,
                )
                if resp and resp.get("tipo") == "VOTO_OK" and resp.get("tx_id") == tx_id and resp.get("origen_id") == nid:
                    votos_ok += 1
                    participantes.append(nid)
                elif resp and resp.get("tipo") == "VOTO_RECHAZO":
                    motivos_rechazo.append(resp.get("motivo", "Rechazado"))

            self.log_consenso(
                f"CONTEO_VOTOS tx={tx_id} votos={votos_ok}/{len(self.directorio)} quorum={self.quorum}"
            )

            # 3. Decisión por mayoría (requiere al menos 3 de 4 votos)
            if votos_ok < self.quorum:
                self.log_consenso(f"ABORT_SIN_QUORUM tx={tx_id} op={operacion}")
                extra = f" Motivo: {motivos_rechazo[0]}" if motivos_rechazo else ""
                return (
                    False,
                    f"Consenso fallido: solo {votos_ok} votos (se requieren {self.quorum}).{extra}",
                    None,
                )

            # 4. Aplicar COMMIT en el maestro y replicarlo a los nodos que votaron a favor
            if not self.soy_maestro:
                return False, "El maestro cambió durante la votación. Vuelve a consultar antes de continuar.", None
            aplicar_fn = self.callbacks.get("aplicar_operacion")
            try:
                resultado = aplicar_fn(operacion, payload_resuelto) if aplicar_fn else None
            except Exception as exc:
                self.log_consenso(f"ABORT_ERROR_COMMIT tx={tx_id} op={operacion} error={exc}")
                return False, f"Error al aplicar operación: {exc}", None

            self.replicas_pendientes.update(set(self.directorio) - {self.mi_id})
            for nid in participantes:
                resp = self.enviar_paquete(
                    nid,
                    {
                        "tipo": "COMMIT",
                        "datos": {"tx_id": tx_id, "operacion": operacion, "payload": payload_resuelto},
                    },
                    timeout=3.0,
                )
                if resp and resp.get("tipo") == "COMMIT_ACK" and resp.get("tx_id") == tx_id and resp.get("origen_id") == nid:
                    self.replicas_pendientes.discard(nid)

            # Una copia completa también repara un COMMIT o un ACK perdido, sin repetir la venta.
            self._reparar_replicas()
            confirmados = len(self.directorio) - len(self.replicas_pendientes)
            if confirmados < self.quorum:
                self.commit_sin_quorum = True
                self.log_consenso(f"COMMIT_PENDIENTE tx={tx_id} confirmados={confirmados}/{len(self.directorio)}")
                return False, (
                    "Resultado pendiente: la operación se guardó localmente, pero aún no tiene "
                    "confirmaciones suficientes. Consulta el resultado antes de repetirla."
                ), resultado

            self.log_consenso(f"COMMIT_EXITOSO tx={tx_id} op={operacion} confirmados={confirmados}/{len(self.directorio)}")
            return True, "Operación confirmada por consenso.", resultado


if __name__ == "__main__":
    # Modo de prueba aislado para verificar Bully, heartbeats y quórum sin el menú de inventario.
    nodo = NodoCluster()
    nodo.iniciar()
    try:
        while True:
            cmd = input(f"[{nodo.mi_alias} | Maestro={nodo.maestro_id}] Comando (estado / probar / salir): ").strip().lower()
            if cmd == "estado":
                print(f"ID: {nodo.mi_id} | Maestro: {nodo.maestro_id} | Caídos: {sorted(nodo.nodos_caidos)}")
            elif cmd == "probar":
                ok, msg, _ = nodo.solicitar_operacion("PRUEBA_PING", {"nota": "verificacion_quorum"})
                print(f"Resultado consenso -> {ok}: {msg}")
            elif cmd == "salir":
                break
    except KeyboardInterrupt:
        pass
    finally:
        nodo.detener_nodo()
        sys.exit(0)