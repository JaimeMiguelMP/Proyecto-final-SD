"""
    Núcleo de red, tolerancia a fallas, elección Bully y consenso por mayoría (3/4).

    Cada instancia representa una sucursal del clúster que:
    - Escucha mensajes JSON delimitados por salto de línea en el puerto TCP 5000.
    - Elige al nodo maestro mediante el algoritmo Bully (mayor ID = mayor capacidad).
    - Monitorea la disponibilidad del clúster por heartbeats periódicos.
    - Coordina escrituras distribuidas exigiendo mayoría de votos (quórum >= 3/4).
    - Registra toda la bitácora de elecciones, votos y commits en consenso.log.
"""

import json
import os
import socket
import sys
import threading
import time
import uuid
from datetime import datetime

from ricart_agrawala import RicartAgrawala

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
    """Genera una marca de tiempo legible para bitácoras y BD."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class NodoCluster:
    """Administra la comunicación TCP, elección Bully, monitoreo y consenso de una sucursal."""

    def __init__(self, config_file=CONFIG_FILE, log_file=CONSENSO_LOG, callbacks=None):
        """Carga el directorio de nodos, identifica el ID local e inicializa locks de concurrencia."""
        self.log_file = log_file
        self.io_lock = threading.Lock()
        self.estado_lock = threading.Lock()
        # Serializa las escrituras en el maestro para evitar condiciones de carrera.
        self.consenso_lock = threading.Lock()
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
        self.exclusion_ventas = RicartAgrawala(self.mi_id, self.directorio)
        self.fallos_consecutivos = {nid: 0 for nid in self.directorio if nid != self.mi_id}
        self.nodos_caidos = set()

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
        """Calcula la mayoría requerida para confirmar escrituras (3 de 4 nodos)."""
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

            # Bully: un nodo recuperado con mayor ID reclama el liderazgo tras sincronizarse.
            if self.mi_id > maestro_detectado:
                self.iniciar_eleccion_bully()
                # Si este nodo figuraba como CAIDA antes de retomar el liderazgo, dispara su retorno de stock.
                if self.soy_maestro and yo_estaba_caido:
                    cb_rec = self.callbacks.get("on_nodo_recuperado")
                    if cb_rec:
                        cb_rec(self.mi_id)
        else:
            self.iniciar_eleccion_bully()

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
            return {"tipo": "HEARTBEAT_ACK", "origen_id": self.mi_id, "es_maestro": self.soy_maestro}

        if tipo == "QUIEN_ES_MAESTRO":
            return {"tipo": "MAESTRO_ACTUAL", "origen_id": self.mi_id, "maestro_id": self.maestro_id}

        if tipo == "ELECCION":
            # Si un nodo con menor ID inicia elección, respondo OK y tomo el control del proceso Bully.
            if origen is not None and origen < self.mi_id:
                if not self.soy_maestro:
                    threading.Thread(target=self.iniciar_eleccion_bully, daemon=True).start()
                else:
                    threading.Thread(target=self._anunciar_coordinador, daemon=True).start()
            return {"tipo": "OK_ELECCION", "origen_id": self.mi_id}

        if tipo == "COORDINADOR":
            nuevo_maestro = datos.get("maestro_id")
            with self.estado_lock:
                self.maestro_id = nuevo_maestro
                self.en_eleccion = False
                self.nodos_caidos.discard(nuevo_maestro)
            self.log_consenso(f"NUEVO_MAESTRO reconocido: Nodo {nuevo_maestro}")
            self.imprimir(f"\n[*] Nuevo nodo maestro elegido: Nodo {nuevo_maestro}")
            return {"tipo": "ACK", "origen_id": self.mi_id}

        if tipo in ("RA_REQUEST", "RA_REPLY"):
            return self._procesar_exclusion_ventas(tipo, origen, datos)

        if tipo == "SOLICITUD_OPERACION":
            if not self.soy_maestro:
                return {"tipo": "RESULTADO_OPERACION", "exito": False, "detalle": "Este nodo no es maestro"}
            exito, detalle, res = self.coordinar_consenso(datos["operacion"], datos["payload"])
            return {"tipo": "RESULTADO_OPERACION", "exito": exito, "detalle": detalle, "resultado": res}

        if tipo == "PROPUESTA_CONSENSO":
            tx_id = datos.get("tx_id")
            operacion = datos.get("operacion")
            payload = datos.get("payload")
            validar_fn = self.callbacks.get("validar_operacion")
            valido, motivo = validar_fn(operacion, payload) if validar_fn else (True, "OK")
            if valido:
                self.log_consenso(f"VOTO_OK tx={tx_id} op={operacion}")
                return {"tipo": "VOTO_OK", "tx_id": tx_id, "origen_id": self.mi_id}
            self.log_consenso(f"VOTO_RECHAZO tx={tx_id} op={operacion} motivo={motivo}")
            return {"tipo": "VOTO_RECHAZO", "tx_id": tx_id, "motivo": motivo, "origen_id": self.mi_id}

        if tipo == "COMMIT":
            tx_id = datos.get("tx_id")
            operacion = datos.get("operacion")
            payload = datos.get("payload")
            aplicar_fn = self.callbacks.get("aplicar_operacion")
            if aplicar_fn:
                try:
                    aplicar_fn(operacion, payload)
                except Exception as exc:
                    self.log_consenso(f"COMMIT_ERROR tx={tx_id} op={operacion} error={exc}")
                    return {"tipo": "COMMIT_ERROR", "tx_id": tx_id, "detalle": str(exc), "origen_id": self.mi_id}
            self.log_consenso(f"COMMIT_APLICADO tx={tx_id} op={operacion}")
            return {"tipo": "COMMIT_ACK", "tx_id": tx_id, "origen_id": self.mi_id}

        if tipo == "SOLICITUD_SYNC":
            exportar_fn = self.callbacks.get("exportar_bd")
            tablas = exportar_fn() if exportar_fn else {}
            self.log_consenso(f"SYNC_ENVIADA hacia Nodo {origen}")
            return {"tipo": "SYNC_DATA", "tablas": tablas, "origen_id": self.mi_id}

        return {"tipo": "ERROR", "detalle": f"Tipo desconocido: {tipo}"}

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
        """Solicita una copia completa de las 5 tablas al maestro actual y la importa localmente."""
        resp = self.enviar_paquete(maestro_id, {"tipo": "SOLICITUD_SYNC"}, timeout=5.0)
        if resp and resp.get("tipo") == "SYNC_DATA":
            importar_fn = self.callbacks.get("importar_bd")
            if importar_fn:
                importar_fn(resp.get("tablas", {}))
            self.log_consenso(f"SYNC_RECIBIDA desde Maestro Nodo {maestro_id}")

    def iniciar_eleccion_bully(self):
        """Ejecuta el algoritmo Bully: consulta a nodos de mayor ID; si ninguno responde, asume liderazgo."""
        with self.estado_lock:
            if self.en_eleccion:
                return
            self.en_eleccion = True

        self.log_consenso("ELECCION_BULLY iniciada")
        mayores = [nid for nid in self.directorio if nid > self.mi_id]
        alguien_respondio = False

        for nid in mayores:
            resp = self.enviar_paquete(nid, {"tipo": "ELECCION"}, timeout=2.0)
            if resp and resp.get("tipo") == "OK_ELECCION":
                alguien_respondio = True

        if not alguien_respondio:
            with self.estado_lock:
                self.maestro_id = self.mi_id
                self.en_eleccion = False
                self.nodos_caidos.update(self._consultar_caidos_bd() - {self.mi_id})
            self.log_consenso(f"ELEGIDO_MAESTRO Nodo {self.mi_id}")
            self.imprimir(f"\n[*] Asumiendo rol de MAESTRO (Nodo {self.mi_id})")
            self._anunciar_coordinador()
        else:
            # Un nodo superior respondió OK; esperar su anuncio COORDINADOR o reintentar si cayó.
            time.sleep(3.0)
            with self.estado_lock:
                still_waiting = self.en_eleccion
                self.en_eleccion = False
            if still_waiting:
                self.iniciar_eleccion_bully()

    def _anunciar_coordinador(self):
        """Notifica a todas las demás sucursales que este nodo es el nuevo maestro."""
        for nid in self.directorio:
            if nid != self.mi_id:
                self.enviar_paquete(
                    nid,
                    {"tipo": "COORDINADOR", "datos": {"maestro_id": self.mi_id}},
                    timeout=2.0,
                )

    # ------------------------------------------------------------------
    # Monitoreo (Heartbeats)
    # ------------------------------------------------------------------
    def _hilo_heartbeat(self):
        """Bucle periódico de detección de fallas: el maestro vigila sucursales; sucursales vigilan al maestro."""
        while not self.detener.is_set():
            time.sleep(HEARTBEAT_INTERVALO)
            if self.soy_maestro:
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
        """El maestro sondea a cada sucursal e inicia redistribución o devolución ante cambios de estado."""
        for nid in self.directorio:
            if nid == self.mi_id:
                continue
            resp = self.enviar_paquete(nid, {"tipo": "HEARTBEAT"}, timeout=2.0)
            if resp and resp.get("tipo") == "HEARTBEAT_ACK":
                self.fallos_consecutivos[nid] = 0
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
                    self.log_consenso(f"FALLA_DETECTADA Sucursal Nodo {nid}")
                    self.imprimir(f"\n[!] Sucursal Nodo {nid} caída. Iniciando redistribución...")
                    cb_caida = self.callbacks.get("on_nodo_caido")
                    if cb_caida:
                        cb_caida(nid)

    # ------------------------------------------------------------------
    # Consenso por Mayoría (API que llaman CLI y Lógica de Inventario)
    # ------------------------------------------------------------------
    def solicitar_operacion(self, operacion, payload):
        """Punto de entrada único para escrituras: coordina localmente si es maestro o reenvía al maestro."""
        if self.soy_maestro:
            return self.coordinar_consenso(operacion, payload)

        if self.maestro_id is None:
            return False, "No hay maestro disponible en el clúster.", None

        resp = self.enviar_paquete(
            self.maestro_id,
            {"tipo": "SOLICITUD_OPERACION", "datos": {"operacion": operacion, "payload": payload}},
            timeout=10.0,
        )
        if not resp:
            return False, "Sin respuesta del maestro.", None
        return resp.get("exito", False), resp.get("detalle", ""), resp.get("resultado")

    def coordinar_consenso(self, operacion, payload):
        """Ejecuta el protocolo de consenso por mayoría (3/4): validar -> votar -> commit."""
        if operacion != "COMPRAR_UNIDAD":
            return self._coordinar_consenso(operacion, payload)

        try:
            return self.exclusion_ventas.ejecutar(
                uuid.uuid4().hex, self._pedir_permiso_venta, self._enviar_permiso_venta,
                lambda: self._coordinar_compra(payload), espera=10.0,
            )
        except TimeoutError as exc:
            return False, str(exc), None

    def _coordinar_compra(self, payload):
        if not self.soy_maestro:
            return False, "El nodo dejó de ser maestro antes de coordinar la compra", None
        return self._coordinar_consenso("COMPRAR_UNIDAD", payload)

    def _procesar_exclusion_ventas(self, tipo, origen, datos):
        reloj = datos.get("reloj")
        solicitud = datos.get("solicitud")
        if (origen not in self.exclusion_ventas.vecinos or type(reloj) is not int
                or reloj < 0 or not isinstance(solicitud, str) or not solicitud):
            return {"tipo": "ERROR", "detalle": "Mensaje de exclusión mutua inválido"}

        if tipo == "RA_REPLY":
            self.exclusion_ventas.recibir_permiso(origen, reloj, solicitud)
            return {"tipo": "ACK"}

        reloj_permiso = self.exclusion_ventas.recibir_solicitud(origen, reloj, solicitud)
        if reloj_permiso is None:
            return {"tipo": "RA_DIFERIDO", "solicitud": solicitud}
        return {"tipo": "RA_REPLY", "solicitud": solicitud, "reloj": reloj_permiso}

    def _pedir_permiso_venta(self, destino, reloj, solicitud):
        respuesta = self.enviar_paquete(destino, {
            "tipo": "RA_REQUEST", "datos": {"reloj": reloj, "solicitud": solicitud},
        })
        if not respuesta or respuesta.get("solicitud") != solicitud:
            return False
        if respuesta.get("tipo") == "RA_DIFERIDO":
            return True
        if respuesta.get("tipo") == "RA_REPLY":
            return self._procesar_exclusion_ventas("RA_REPLY", destino, respuesta)["tipo"] == "ACK"
        return False

    def _enviar_permiso_venta(self, destino, reloj, solicitud):
        self.enviar_paquete(destino, {
            "tipo": "RA_REPLY", "datos": {"reloj": reloj, "solicitud": solicitud},
        })

    def _coordinar_consenso(self, operacion, payload):
        with self.consenso_lock:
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
                if nid == self.mi_id or nid in self.nodos_caidos:
                    continue
                resp = self.enviar_paquete(
                    nid,
                    {
                        "tipo": "PROPUESTA_CONSENSO",
                        "datos": {"tx_id": tx_id, "operacion": operacion, "payload": payload_resuelto},
                    },
                    timeout=3.0,
                )
                if resp and resp.get("tipo") == "VOTO_OK":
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
            aplicar_fn = self.callbacks.get("aplicar_operacion")
            try:
                resultado = aplicar_fn(operacion, payload_resuelto) if aplicar_fn else None
            except Exception as exc:
                self.log_consenso(f"ABORT_ERROR_COMMIT tx={tx_id} op={operacion} error={exc}")
                return False, f"Error al aplicar operación: {exc}", None

            for nid in participantes:
                self.enviar_paquete(
                    nid,
                    {
                        "tipo": "COMMIT",
                        "datos": {"tx_id": tx_id, "operacion": operacion, "payload": payload_resuelto},
                    },
                    timeout=3.0,
                )

            self.log_consenso(f"COMMIT_EXITOSO tx={tx_id} op={operacion}")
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
