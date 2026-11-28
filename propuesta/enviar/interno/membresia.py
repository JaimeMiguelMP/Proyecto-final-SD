"""Composición del clúster por épocas. El historial, nunca un HELLO, concede votos.

Sólo incorporamos miembros: una caída no reduce el quórum. Cada alta cierra
una época en una secuencia certificada y la siguiente empieza en la secuencia
posterior. Las claves de las épocas anteriores se conservan para auditar el log.
"""
import copy
import ipaddress

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from comun import codificar


def parametros(n):
    f = (n - 1) // 3
    # Para 5 o 6 réplicas, 2f+1 no garantiza intersección honesta.
    return f, n - f


def genesis(config):
    nodos = config.get("genesis", config["nodos"])
    return {int(n): copy.deepcopy(info) for n, info in nodos.items()}


def verificar_ingreso(ingreso, cluster):
    """Prueba de posesión de la clave nueva, ligada a un clúster concreto."""
    try:
        datos = ingreso["datos"]
        if datos["cluster"] != cluster:
            return False
        ip = ipaddress.IPv4Address(datos["host"])
        if ip.is_unspecified or ip.is_multicast:
            return False
        if type(datos["puerto"]) is not int or not 1 <= datos["puerto"] <= 65535:
            return False
        if type(datos["capacidad"]) is not int or not 1 <= datos["capacidad"] <= 1000000:
            return False
        if type(datos["secuencia"]) is not int or datos["secuencia"] < 0:
            return False
        if not isinstance(datos["anterior"], str):
            return False
        clave = Ed25519PublicKey.from_public_bytes(bytes.fromhex(datos["publica"]))
        clave.verify(bytes.fromhex(ingreso["firma"]), codificar(datos))
        return True
    except (KeyError, TypeError, ValueError, InvalidSignature):
        return False


def incorporar(nodos, datos, cluster, hashes):
    """Valida el alta antes de votar; devuelve un directorio nuevo sin mutaciones."""
    if set(datos) != {"id", "ingreso"}:
        raise ValueError("Campos de incorporación inválidos")
    ingreso = datos.get("ingreso", {})
    if not verificar_ingreso(ingreso, cluster):
        raise ValueError("Solicitud de incorporación inválida")
    d = ingreso["datos"]
    nid = datos.get("id")
    if type(nid) is not int or nid != max(nodos) + 1:
        raise ValueError("El ID nuevo debe seguir al último miembro acordado")
    if d["publica"] in {n["publica"] for n in nodos.values()}:
        raise ValueError("Esta identidad ya pertenece al clúster")
    if hashes.get(d["secuencia"]) != d["anterior"]:
        raise ValueError("La máquina nueva debe sincronizar un historial certificado")
    nuevos = copy.deepcopy(nodos)
    nuevos[nid] = {"alias": f"Sucursal {nid}", "host": d["host"], "puerto": d["puerto"],
                   "capacidad": d["capacidad"], "publica": d["publica"]}
    return nuevos
