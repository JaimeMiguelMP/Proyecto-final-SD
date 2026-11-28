"""Herramientas del PC: preparar pruebas y generar la carpeta para las VMs.

No se envía este módulo a Debian. Cada VM genera y conserva su propia identidad.
"""
import ipaddress
import json
import shutil
from pathlib import Path

from arrancar import ARCHIVOS_INTERNOS, BASE, INTERNO


def crear_directorio(topologia, salida):
    """Configuración de confianza: se hace una vez, fuera de los nodos de ejecución."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from comun import resumen
    import uuid

    salida = Path(salida)
    if salida.exists():
        raise ValueError("La carpeta ya existe; no se regeneran claves ni se borran datos")
    nodos = json.loads(Path(topologia).read_text(encoding="utf-8"))
    if len(nodos) < 4 or (len(nodos)-1) % 3:
        raise ValueError("Configura 3f+1 nodos: 4, 7, 10...")
    destinos = set()
    for nid, info in nodos.items():
        if str(int(nid)) != nid or int(nid) <= 0:
            raise ValueError("Los ID deben ser enteros positivos")
        ipaddress.ip_address(info["host"])
        if type(info["puerto"]) is not int or not 1 <= info["puerto"] <= 65535:
            raise ValueError("Puerto inválido")
        if type(info["capacidad"]) is not int or info["capacidad"] <= 0:
            raise ValueError("Capacidad inválida")
        destino = info["host"], info["puerto"]
        if destino in destinos:
            raise ValueError("Dos nodos tienen la misma dirección y puerto")
        destinos.add(destino)
    salida.mkdir(parents=True)
    for nid, info in nodos.items():
        privada = Ed25519PrivateKey.generate()
        carpeta = salida / f"nodo{nid}"
        carpeta.mkdir()
        clave = privada.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw,
                                       serialization.NoEncryption())
        (carpeta / "privada.key").write_bytes(clave)
        (carpeta / "privada.key").chmod(0o600)
        info["publica"] = privada.public_key().public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw).hex()
    config = {"cluster": resumen({"id": uuid.uuid4().hex, "nodos": nodos}), "nodos": nodos}
    directorio = salida / "directorio.json"
    directorio.write_text(json.dumps(config, indent=2, ensure_ascii=False), encoding="utf-8")
    return directorio


def crear_paquetes(directorio, salida):
    """Copia sólo ejecución + identidad. Las guías, pruebas y preparación quedan en el PC."""
    directorio, salida = Path(directorio), Path(salida)
    config = json.loads(directorio.read_text(encoding="utf-8"))
    if salida.exists():
        raise ValueError("Los paquetes ya existen; se conservan")
    for nombre in ARCHIVOS_INTERNOS:
        if not (INTERNO / nombre).is_file():
            raise ValueError(f"Falta interno/{nombre}")
    for nid in sorted(config["nodos"], key=int):
        paquete = salida / f"nodo{nid}"
        (paquete / "interno").mkdir(parents=True)
        identidad = paquete / "datos" / f"nodo{nid}"
        identidad.mkdir(parents=True)
        shutil.copy2(BASE / "arrancar.py", paquete / "arrancar.py")
        for nombre in ARCHIVOS_INTERNOS:
            shutil.copy2(INTERNO / nombre, paquete / "interno" / nombre)
        shutil.copy2(directorio, paquete / "datos" / "directorio.json")
        shutil.copy2(directorio.parent / f"nodo{nid}" / "privada.key", identidad / "privada.key")
        (paquete / "datos" / "mi_nodo.json").write_text(json.dumps({"id": int(nid)}), encoding="utf-8")
        (identidad / "privada.key").chmod(0o600)
    return salida


def crear_universal(salida):
    """Generar la misma carpeta de código visible para todas las VMs.

    Sólo se copian módulos de ejecución. Nunca se copian datos ni claves.
    Se conservan los datos locales si se vuelve a generar sobre una copia usada.
    """
    salida = Path(salida)
    internos = salida / "interno"
    internos.mkdir(parents=True, exist_ok=True)
    for nombre in ARCHIVOS_INTERNOS:
        shutil.copy2(INTERNO / nombre, internos / nombre)
    shutil.copy2(BASE / "arrancar.py", internos / "entrada.py")
    lanzador = '''"""Arranque del nodo: python3 arrancar.py. Requiere la carpeta interno/."""
import sys
from pathlib import Path

sys.dont_write_bytecode = True
BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE / "interno"))
from entrada import main

if __name__ == "__main__":
    try:
        main(BASE, automatico=True)
    except (KeyboardInterrupt, EOFError):
        print("\\nFinalizado. Los datos se conservan.")
    except (OSError, ValueError, KeyError) as error:
        print(f"No se pudo iniciar: {error}", file=sys.stderr)
        raise SystemExit(1)
'''
    destino = salida / "arrancar.py"
    destino.write_text(lanzador, encoding="utf-8")
    return destino
