"""TCP + JSON por línea, como el primer entregable, y firmas Ed25519."""
import hashlib
import json
import socket
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey, Ed25519PublicKey,
)

BASE = Path(__file__).resolve().parent
CONFIG = BASE / "laboratorio" / "directorio.json"
LIMITE = 8 * 1024 * 1024


def codificar(valor):
    return json.dumps(valor, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def resumen(valor):
    return hashlib.sha256(codificar(valor)).hexdigest()


def cargar_config(ruta):
    config = json.loads(Path(ruta).read_text(encoding="utf-8"))
    config["nodos"] = {int(k): v for k, v in config["nodos"].items()}
    cantidad = len(config["nodos"])
    if cantidad < 1:
        raise ValueError("Falta el grupo inicial")
    if "genesis" in config:
        config["genesis"] = {int(k): v for k, v in config["genesis"].items()}
    if any(int(n["capacidad"]) <= 0 for n in config["nodos"].values()):
        raise ValueError("La capacidad debe ser positiva")
    return config


class Firmas:
    def __init__(self, config, nodo_id=None, privada=None):
        self.cluster = config["cluster"]
        self.nodo_id = nodo_id
        self.privada = (Ed25519PrivateKey.from_private_bytes(Path(privada).read_bytes())
                        if privada else None)
        self.publicas = {}
        self.actualizar(config["nodos"])
        if self.privada and (self.privada.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw).hex()
                             != config["nodos"][nodo_id]["publica"]):
            raise ValueError("La clave privada no corresponde a este nodo")

    def actualizar(self, nodos):
        for nid, info in nodos.items():
            self.publicas[nid] = Ed25519PublicKey.from_public_bytes(bytes.fromhex(info["publica"]))

    def firmar(self, tipo, datos):
        mensaje = {"cluster": self.cluster, "origen": self.nodo_id,
                   "tipo": tipo, "datos": datos}
        return {**mensaje, "firma": self.privada.sign(codificar(mensaje)).hex()}

    def verificar(self, mensaje, tipo=None):
        try:
            contenido = {k: mensaje[k] for k in ("cluster", "origen", "tipo", "datos")}
            if (type(contenido["origen"]) is not int or not isinstance(contenido["datos"], dict)
                    or not isinstance(contenido["tipo"], str)):
                return False
            if contenido["cluster"] != self.cluster or (tipo and contenido["tipo"] != tipo):
                return False
            self.publicas[contenido["origen"]].verify(
                bytes.fromhex(mensaje["firma"]), codificar(contenido))
            return True
        except (KeyError, TypeError, ValueError, InvalidSignature):
            return False


def recibir(stream):
    linea = stream.readline(LIMITE + 1)
    if not linea or len(linea) > LIMITE or not linea.endswith(b"\n"):
        raise ValueError("Mensaje vacío, incompleto o demasiado grande")
    return json.loads(linea)


def enviar(destino, mensaje, timeout=1.0):
    """Una conexión, una petición, una respuesta. No modifica el mensaje."""
    try:
        with socket.create_connection((destino["host"], destino["puerto"]), timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(codificar(mensaje) + b"\n")
            with sock.makefile("rb") as stream:
                return recibir(stream)
    except (OSError, ValueError):
        return None
