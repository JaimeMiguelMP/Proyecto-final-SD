"""Descubrimiento IPv4 multicast y transferencia de registros certificados.

El multicast sólo proporciona destinos. Las firmas, el ancla local del clúster
y los certificados PBFT deciden qué identidades tienen derecho a votar.
La incorporación automática supone una LAN de laboratorio administrada.
"""
import copy
import json
import socket
import socketserver
import threading
import time
import uuid
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from comun import codificar, enviar, recibir, resumen

GRUPO = "239.255.42.99"
PUERTO = 45454
CONTROL = 5001


def guardar_json(ruta, datos):
    ruta = Path(ruta)
    ruta.parent.mkdir(parents=True, exist_ok=True)
    tmp = ruta.with_suffix(".tmp")
    tmp.write_text(json.dumps(datos, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(ruta)


def detectar_ip(grupo=GRUPO):
    # Una ruta multicast local funciona sin Internet y respeta la máscara real.
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect((grupo, PUERTO))
        ip = sock.getsockname()[0]
    if ip == "0.0.0.0" or ip.startswith("127."):
        raise ValueError("No se encontró una interfaz IPv4 de red; revisa el adaptador de la VM")
    return ip


def identidad_local(datos):
    """Nunca tomar la IP como identidad ni copiar una clave privada a otra VM."""
    datos = Path(datos)
    datos.mkdir(parents=True, exist_ok=True)
    ruta = datos / "identidad.key"
    if not ruta.exists():
        previa = datos / "mi_nodo.json"
        if previa.exists():
            nid = json.loads(previa.read_text(encoding="utf-8"))["id"]
            contenido = (datos / f"nodo{nid}" / "privada.key").read_bytes()
        else:
            clave = Ed25519PrivateKey.generate()
            contenido = clave.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw,
                                             serialization.NoEncryption())
        # 'xb' evita sobrescribir una identidad si se intenta arrancar dos veces.
        with ruta.open("xb") as archivo:
            archivo.write(contenido)
        ruta.chmod(0o600)
    clave = Ed25519PrivateKey.from_private_bytes(ruta.read_bytes())
    publica = clave.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw).hex()
    return clave, publica


def sobre(clave, datos):
    publica = clave.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw).hex()
    return {"publica": publica, "datos": datos, "firma": clave.sign(codificar(datos)).hex()}


def verificar_sobre(mensaje, publica=None):
    try:
        if not isinstance(mensaje["datos"], dict):
            return False
        if publica and publica != mensaje["publica"]:
            return False
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(mensaje["publica"])).verify(
            bytes.fromhex(mensaje["firma"]), codificar(mensaje["datos"]))
        return True
    except (KeyError, ValueError, TypeError, InvalidSignature):
        return False


class Control(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class Peticion(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(4)
        try:
            respuesta = self.server.red.atender(recibir(self.rfile))
            self.wfile.write(codificar(respuesta)+b"\n")
        except (OSError, ValueError, KeyError, TypeError):
            pass


class RedLocal:
    def __init__(self, datos, clave, ip=None, puerto=PUERTO, control=CONTROL, grupo=GRUPO, negocio=5000):
        self.datos, self.clave = Path(datos), clave
        self.publica = sobre(clave, {})["publica"]
        self.ip, self.puerto, self.control, self.grupo = ip or detectar_ip(grupo), puerto, control, grupo
        self.negocio = negocio
        self.nodo = None
        self.fin, self.lock = threading.Event(), threading.RLock()
        self.peers, self.ingresos = {}, {}
        self.contador = 0
        cache = self.datos / "rutas.json"
        if cache.exists():
            self.peers = json.loads(cache.read_text(encoding="utf-8"))
        self.sesion = uuid.uuid4().hex
        self.sock = self.servidor = None
        self.hilos = []
        self.iniciada = False

    def iniciar(self):
        self.servidor = Control(("0.0.0.0", self.control), Peticion)
        self.servidor.red = self
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.sock.bind(("", self.puerto))
            self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP,
                                 socket.inet_aton(self.grupo)+socket.inet_aton(self.ip))
            self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(self.ip))
            self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
            self.sock.settimeout(0.5)
        except OSError:
            self.servidor.server_close()
            if self.sock:
                self.sock.close()
            raise
        for funcion in (self.servidor.serve_forever, self.escuchar, self.anunciar):
            hilo = threading.Thread(target=funcion, daemon=True)
            self.hilos.append(hilo)
            hilo.start()
        self.iniciada = True

    def conectar(self, nodo):
        with self.lock:
            self.nodo = nodo
            self.aplicar_rutas()

    def aplicar_rutas(self):
        if not self.nodo:
            return
        for info in list(self.nodo.directorio.values()):
            ruta = self.peers.get(info["publica"])
            if ruta and ruta["datos"].get("cluster") == self.nodo.config["cluster"]:
                info["host"] = ruta["datos"]["host"]
        self.nodo.directorio[self.nodo.id]["host"] = self.ip

    def anunciar(self):
        while not self.fin.is_set():
            try:
                with self.lock:
                    self.contador += 1
                    nodo = self.nodo
                    d = {"servicio": "inventario-sd-v2", "host": self.ip, "puerto": self.control,
                         "sesion": self.sesion, "contador": self.contador,
                         "cluster": nodo.config["cluster"] if nodo else None}
                    mensaje = sobre(self.clave, d)
                    self.aplicar_rutas()
                self.sock.sendto(codificar(mensaje), (self.grupo, self.puerto))
            except OSError:
                if self.fin.is_set():
                    break
            self.fin.wait(1)

    def registrar(self, mensaje, origen):
        if not verificar_sobre(mensaje) or mensaje["publica"] == self.publica:
            return False
        d = mensaje["datos"]
        if (d.get("servicio") != "inventario-sd-v2" or d.get("host") != origen
                or type(d.get("puerto")) is not int or not 1 <= d["puerto"] <= 65535
                or type(d.get("contador")) is not int or d["contador"] <= 0
                or not isinstance(d.get("sesion"), str)):
            return False
        with self.lock:
            anterior = self.peers.get(mensaje["publica"])
            if (anterior and anterior["datos"]["sesion"] == d["sesion"]
                    and anterior["datos"]["contador"] >= d["contador"]):
                return False
            # Las rutas sólo cambian al superar el reto TCP firmado (escuchar()).
        return True

    def escuchar(self):
        while not self.fin.is_set():
            try:
                contenido, origen = self.sock.recvfrom(8192)
                mensaje = json.loads(contenido)
                if self.registrar(mensaje, origen[0]):
                    # Un anuncio viejo, aunque tenga firma, no debe redirigirnos a
                    # una dirección que ya no tiene la clave: reto nuevo por TCP.
                    respuesta = self.descargar(mensaje, tipo="COMPROBAR")
                    if respuesta:
                        with self.lock:
                            self.peers[mensaje["publica"]] = mensaje
                            self.aplicar_rutas()
                            guardar_json(self.datos / "rutas.json", self.peers)
                        if self.nodo and mensaje["publica"] not in {
                                i["publica"] for i in list(self.nodo.directorio.values())}:
                            self.recuperar_desde(mensaje)
            except (OSError, ValueError, KeyError, TypeError):
                continue

    def fuentes(self):
        with self.lock:
            return [copy.deepcopy(p) for p in self.peers.values() if p["datos"].get("cluster")]

    def recuperar_desde(self, peer):
        """Una réplica antigua puede descubrir miembros que aún no conoce.

        No confiamos en sus claves por aparecer en multicast: verificamos su
        historial completo con NUESTRO génesis antes de incorporarlas.
        """
        nodo = self.nodo
        if not nodo or peer["datos"].get("cluster") != nodo.config["cluster"]:
            return
        estado = self.descargar(peer)
        if estado:
            with nodo.pbft.lock:
                nodo.pbft.sincronizar(estado["historial"])
            with self.lock:
                self.aplicar_rutas()

    def descargar(self, peer, tipo="DESCARGAR"):
        reto = uuid.uuid4().hex
        respuesta = enviar(peer["datos"], {"tipo": tipo, "reto": reto}, 1.5)
        if (not respuesta or not verificar_sobre(respuesta, peer["publica"])
                or respuesta["datos"].get("reto") != reto):
            return None
        if respuesta["datos"].get("cluster") != peer["datos"].get("cluster"):
            return None
        return respuesta["datos"]

    def atender(self, mensaje):
        if not isinstance(mensaje, dict):
            raise ValueError("Petición de control inválida")
        nodo = self.nodo
        if mensaje.get("tipo") in ("DESCARGAR", "COMPROBAR"):
            datos = {"reto": mensaje["reto"], "cluster": None}
            if nodo:
                with nodo.pbft.lock:
                    datos["cluster"] = nodo.config["cluster"]
                    if mensaje["tipo"] == "DESCARGAR":
                        datos.update(genesis=nodo.pbft.iniciales, historial=nodo.db.historial())
            return sobre(self.clave, datos)
        if mensaje.get("tipo") == "INCORPORAR" and nodo:
            from cliente import crear_solicitud
            from membresia import incorporar
            with nodo.pbft.lock:
                datos = {"id": max(nodo.pbft.ids)+1, "ingreso": mensaje["ingreso"]}
                incorporar(nodo.pbft.epocas[-1], datos, nodo.config["cluster"], nodo.pbft.hashes)
                if nodo.id != nodo.pbft.coordinador() or nodo.pbft.estado["cambiando"]:
                    return sobre(self.clave, {"esperar": True})
                publica = datos["ingreso"]["datos"]["publica"]
                # Un alta pendiente por época; repetir la petición es idempotente.
                clave = (nodo.pbft.epoca, publica)
                solicitud = self.ingresos.get(clave)
                if solicitud is None:
                    solicitud = crear_solicitud(nodo.firmas, "INCORPORAR_NODO", datos)
                    self.ingresos[clave] = solicitud
                nodo.aceptar(solicitud)
                nodo.difundir(solicitud)
                return sobre(self.clave, {"esperar": True})
        return sobre(self.clave, {"esperar": True})

    def cerrar(self):
        self.fin.set()
        if self.sock:
            self.sock.close()
        if self.servidor:
            if self.iniciada:
                self.servidor.shutdown()
            self.servidor.server_close()
        for hilo in self.hilos:
            hilo.join(timeout=5)


def auditar(estado):
    """Verifica TODA la cadena desde el génesis, con las claves de cada época."""
    from almacen import Almacen
    from comun import Firmas
    from consenso import PBFT
    if not isinstance(estado.get("genesis"), dict) or not estado["genesis"]:
        raise ValueError("Falta el génesis del clúster")
    iniciales = {int(k): v for k, v in estado["genesis"].items()}
    config = {"cluster": estado["cluster"], "nodos": copy.deepcopy(iniciales), "genesis": iniciales}
    db = Almacen(":memory:", config)
    try:
        pbft = PBFT(0, config, db, Firmas(config), lambda _: None)
        epocas, hashes = pbft.contextos(estado["historial"])
        return epocas[-1], hashes
    finally:
        db.cerrar()


def configurar(base, red, preguntar=input):
    """Primer arranque: crear una red o incorporarse a la que ya está activa."""
    datos = Path(base) / "datos"
    config_path = datos / "directorio.json"
    mi_archivo = datos / "mi_nodo.json"
    if mi_archivo.exists():
        config = json.loads(config_path.read_text(encoding="utf-8"))
        config.setdefault("genesis", copy.deepcopy(config["nodos"]))
        config["automatico"] = True
        guardar_json(config_path, config)
        return json.loads(mi_archivo.read_text(encoding="utf-8"))["id"], config_path, None

    print("Buscando el clúster en la red local...")
    for _ in range(4):
        if red.fuentes():
            break
        if red.fin.wait(1):
            raise KeyboardInterrupt
    estado = None
    crear = False
    ancla_path = datos / "ancla.json"
    ancla = json.loads(ancla_path.read_text(encoding="utf-8")) if ancla_path.exists() else None
    if not red.fuentes() and not ancla:
        print("Si ésta es la primera VM, crea el clúster. En las demás elige unirse.")
        crear = preguntar("¿Crear un clúster nuevo? [s/N]: ").strip().lower() in ("s", "si", "sí")
        if crear:
            iniciales = {1: {"alias": "Sucursal 1", "host": red.ip, "puerto": red.negocio,
                             "capacidad": 10, "publica": red.publica}}
            config = {"cluster": resumen({"inicio": uuid.uuid4().hex, "nodos": iniciales}),
                      "genesis": iniciales, "nodos": iniciales, "automatico": True}
            nid = 1
        else:
            print("Esperando a la primera VM... Ctrl+C cancela sin borrar la identidad.")
    if not crear:
        print("La nueva sucursal sincronizará el historial antes de obtener voto.")
        while not red.fin.wait(1):
            fuentes = red.fuentes()
            respuestas = []
            for peer in fuentes:
                recibido = red.descargar(peer)
                if recibido and recibido.get("cluster"):
                    respuestas.append((peer, recibido))
            clusters = {r["cluster"] for _, r in respuestas}
            if len(clusters) > 1:
                raise ValueError("Hay varios clústeres en esta LAN. Aísla el laboratorio; no se fusionan historiales")
            for peer, recibido in respuestas:
                candidata = [recibido["cluster"], resumen(recibido["genesis"])]
                if ancla is not None and ancla != candidata:
                    continue
                try:
                    miembros, hashes = auditar(recibido)
                except (ValueError, KeyError, TypeError):
                    continue
                if ancla is None:
                    ancla = candidata
                    guardar_json(ancla_path, ancla)
                propios = [nid for nid, info in miembros.items() if info["publica"] == red.publica]
                if propios:
                    nid = propios[0]
                    estado = recibido
                    config = {"cluster": recibido["cluster"], "genesis": recibido["genesis"],
                              "nodos": miembros, "automatico": True}
                    break
                d = {"cluster": recibido["cluster"], "publica": red.publica, "host": red.ip,
                     "puerto": red.negocio, "capacidad": 10, "secuencia": max(hashes), "anterior": hashes[max(hashes)]}
                ingreso = {"datos": d, "firma": red.clave.sign(codificar(d)).hex()}
                enviar(peer["datos"], {"tipo": "INCORPORAR", "ingreso": ingreso}, 1.5)
            if estado:
                break
        else:
            raise KeyboardInterrupt
    carpeta = datos / f"nodo{nid}"
    carpeta.mkdir(parents=True, exist_ok=True)
    privada = carpeta / "privada.key"
    contenido = red.clave.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw,
                                       serialization.NoEncryption())
    if privada.exists() and privada.read_bytes() != contenido:
        raise ValueError("Ya existe otra clave para este ID; se conserva sin sobrescribir")
    if not privada.exists():
        privada.write_bytes(contenido)
        privada.chmod(0o600)
    guardar_json(config_path, config)
    # Se escribe al final: reiniciar un ingreso incompleto vuelve a pedir el mismo ID por clave.
    guardar_json(mi_archivo, {"id": nid, "publica": red.publica, "ip": red.ip})
    return nid, config_path, estado
