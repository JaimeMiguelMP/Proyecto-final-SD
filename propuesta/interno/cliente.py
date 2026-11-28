"""Cliente: difunde una solicitud y exige f+1 respuestas firmadas coincidentes."""
import argparse
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from comun import CONFIG, Firmas, cargar_config, enviar, resumen


def crear_solicitud(firmas, operacion, datos=None, solicitud_id=None):
    return firmas.firmar("SOLICITUD", {
        "id": solicitud_id or uuid.uuid4().hex, "operacion": operacion,
        "datos": datos or {}, "fecha": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })


def ejecutar(config, firmas, solicitud, timeout=20):
    """El mismo sobre se reutiliza en TODOS los reintentos."""
    limite = time.monotonic()+timeout
    consulta = firmas.firmar("RESULTADO", {"id": solicitud["datos"]["id"]})
    with ThreadPoolExecutor(max_workers=16) as pool:
        ultima_difusion = 0
        while time.monotonic() < limite:
            ids = list(config.get("votantes", config["nodos"]))
            esperadas = (len(ids)-1)//3 + 1
            nodos = [(nid, dict(config["nodos"][nid])) for nid in ids]
            if time.monotonic()-ultima_difusion >= 1:
                list(pool.map(lambda par: enviar(par[1], solicitud, 0.6), nodos))
                ultima_difusion = time.monotonic()
            respuestas = list(pool.map(lambda par: enviar(par[1], consulta, 0.6), nodos))
            grupos = {}
            for (nid, _), respuesta in zip(nodos, respuestas):
                if not respuesta or not firmas.verificar(respuesta, "RESPUESTA") or respuesta["origen"] != nid:
                    continue
                datos = respuesta["datos"]
                if datos.get("id") != solicitud["datos"]["id"] or datos.get("hash") != resumen(solicitud):
                    continue
                if "resultado" not in datos:
                    continue
                clave = resumen(datos["resultado"])
                grupo = grupos.setdefault(clave, {"nodos": set(), "resultado": datos["resultado"]})
                grupo["nodos"].add(nid)
                if len(grupo["nodos"]) >= esperadas:
                    return grupo["resultado"]
            time.sleep(0.08)
    raise TimeoutError(f"Sin {esperadas} respuestas coincidentes. Estado INDETERMINADO; "
                       f"reintenta el MISMO sobre, id={solicitud['datos']['id']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operacion", nargs="?", default="INVENTARIO")
    parser.add_argument("--datos", default="{}", help="Objeto JSON")
    parser.add_argument("--nodo", type=int, default=1, help="Identidad de la sucursal cliente")
    parser.add_argument("--config", type=Path, default=CONFIG)
    parser.add_argument("--timeout", type=float, default=20)
    parser.add_argument("--sobre", type=Path, help="Guarda/reutiliza la solicitud para reintentos seguros")
    args = parser.parse_args()
    try:
        config = cargar_config(args.config)
        firmas = Firmas(config, args.nodo, args.config.parent / f"nodo{args.nodo}" / "privada.key")
        if args.sobre and args.sobre.exists():
            solicitud = json.loads(args.sobre.read_text(encoding="utf-8"))
            if not firmas.verificar(solicitud, "SOLICITUD"):
                raise ValueError("El archivo no contiene una solicitud válida de este clúster")
        else:
            solicitud = crear_solicitud(firmas, args.operacion.upper(), json.loads(args.datos))
            # Siempre conservar una petición antes de enviarla, incluso sin --sobre.
            sobre = args.sobre or args.config.parent / f"nodo{args.nodo}" / "ultima_solicitud.json"
            sobre.write_text(json.dumps(solicitud, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(ejecutar(config, firmas, solicitud, args.timeout), ensure_ascii=False, indent=2))
    except (OSError, ValueError, TimeoutError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
