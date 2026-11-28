"""Entrada única: python3 arrancar.py. La lógica está en interno/."""
import json
import os
import subprocess
import sys
from pathlib import Path

sys.dont_write_bytecode = True
BASE = Path(__file__).resolve().parent
INTERNO = BASE / "interno"
ARCHIVOS_INTERNOS = ("almacen.py", "cliente.py", "comun.py", "consenso.py", "nodo.py", "esquema.sql",
                     "interfaz.py", "validacion.py", "membresia.py", "descubrimiento.py")
sys.path.insert(0, str(INTERNO))


def dependencias():
    """Debian usa su paquete del sistema; nunca se copia un venv de Windows."""
    try:
        import cryptography
        return
    except ImportError:
        python = BASE / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        if python.is_file() and Path(sys.prefix).resolve() != (BASE / ".venv").resolve():
            comando = [str(python), str(BASE / "arrancar.py")]
            if os.name == "nt":
                raise SystemExit(subprocess.run(comando).returncode)
            os.execv(str(python), comando)
        raise ValueError("Falta cryptography. En Debian, como root ejecuta: apt install python3-cryptography. "
                         "Después vuelve a usar: python3 arrancar.py")


# Estas utilidades sólo se importan al preparar el entregable o las pruebas
# en el PC. El programa de Debian no depende del módulo empaquetar.py.
def crear_directorio(topologia, salida):
    from empaquetar import crear_directorio as preparar
    return preparar(topologia, salida)


def crear_paquetes(directorio, salida):
    from empaquetar import crear_paquetes as exportar
    return exportar(directorio, salida)


def crear_universal(salida):
    from empaquetar import crear_universal as exportar
    return exportar(salida)


def arranque_automatico(base):
    from descubrimiento import RedLocal, configurar, guardar_json, identidad_local
    from nodo import Nodo, consola
    clave, _ = identidad_local(base / "datos")
    red = RedLocal(base / "datos", clave)
    nodo = None
    try:
        red.iniciar()
        nid, config, estado = configurar(base, red)
        nodo = Nodo(nid, config)
        if estado:
            nodo.pbft.sincronizar(estado["historial"])
        red.conectar(nodo)
        if nodo.id not in nodo.pbft.ids:
            nodo.recuperar()
            if nodo.id not in nodo.pbft.ids:
                raise ValueError("No se pudo recuperar el alta certificada; inicia otra vez cuando haya conexión")
        guardar_json(base / "datos" / "mi_nodo.json",
                     {"id": nid, "publica": red.publica, "ip": red.ip})
        nodo.iniciar()
        consola(nodo)
    finally:
        red.cerrar()
        if nodo:
            nodo.cerrar()


def main(base=None, automatico=None):
    global BASE, INTERNO
    if base is not None:
        BASE, INTERNO = Path(base), Path(base) / "interno"
    if sys.version_info < (3, 11):
        raise ValueError("Se necesita Python 3.11 o posterior")
    dependencias()
    if automatico is None:
        previa = BASE / "datos" / "directorio.json"
        automatico = not previa.exists() or json.loads(previa.read_text(encoding="utf-8")).get("automatico", False)
    if automatico:
        arranque_automatico(BASE)
        return
    identidad = BASE / "datos" / "mi_nodo.json"
    if not identidad.is_file():
        raise ValueError("Falta la identidad del paquete antiguo; usa el arranque automático")
    nid = json.loads(identidad.read_text(encoding="utf-8"))["id"]
    if type(nid) is not int:
        raise ValueError("La identidad local no contiene un ID entero")
    config = BASE / "datos" / "directorio.json"
    if not config.is_file() or not (config.parent / f"nodo{nid}" / "privada.key").is_file():
        raise ValueError("El paquete está incompleto: faltan el directorio o la clave de este nodo")
    from nodo import main as iniciar_nodo
    iniciar_nodo(["--id", str(nid), "--config", str(config)])


if __name__ == "__main__":
    try:
        main()
    except (KeyboardInterrupt, EOFError):
        print("\nFinalizado. Los datos se conservan.")
    except (OSError, ValueError, KeyError) as error:
        print(f"No se pudo iniciar: {error}", file=sys.stderr)
        raise SystemExit(1)
