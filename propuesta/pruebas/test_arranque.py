"""El usuario sólo ejecuta arrancar.py, sin argumentos ni otros scripts."""
import json
import os
import socket
import subprocess
import sys
import sysconfig
import tempfile
import unittest
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
sys.path.insert(0, str(RAIZ / "interno"))
from arrancar import ARCHIVOS_INTERNOS, crear_directorio, crear_paquetes
from comun import Firmas, cargar_config


class ArranqueTest(unittest.TestCase):
    def setUp(self):
        self.temporal = tempfile.TemporaryDirectory(prefix="entrada-unica-sd-")
        self.raiz = Path(self.temporal.name)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            puerto = sock.getsockname()[1]
        self.topologia = self.raiz / "topologia.json"
        self.nodos = {str(n): {"alias": f"Sucursal {n}", "host": "127.0.0.1",
                              "puerto": puerto if n == 2 else n + 10000, "capacidad": 10}
                      for n in range(1, 5)}
        self.topologia.write_text(json.dumps(self.nodos), encoding="utf-8")

    def tearDown(self):
        self.temporal.cleanup()

    def paquetes(self):
        directorio = crear_directorio(self.topologia, self.raiz / "preparacion")
        return crear_paquetes(directorio, self.raiz / "paquetes")

    def test_solo_se_exporta_ejecucion_y_una_identidad(self):
        paquetes = self.paquetes()
        directorios = set()
        for n in range(1, 5):
            paquete = paquetes / f"nodo{n}"
            self.assertEqual({p.name for p in paquete.iterdir()}, {"arrancar.py", "interno", "datos"})
            self.assertEqual({p.name for p in (paquete / "interno").iterdir()}, set(ARCHIVOS_INTERNOS))
            self.assertEqual(list(paquete.rglob("*.md")), [])
            self.assertEqual(list(paquete.rglob("test_*.py")), [])
            claves = list(paquete.rglob("privada.key"))
            self.assertEqual(len(claves), 1)
            self.assertEqual(claves[0].parent.name, f"nodo{n}")
            config = paquete / "datos" / "directorio.json"
            directorios.add(config.read_bytes())
            firmas = Firmas(cargar_config(config), n, claves[0])
            self.assertTrue(firmas.verificar(firmas.firmar("PING", {})))
        self.assertEqual(len(directorios), 1)

    def test_python_arrancar_sin_argumentos_crea_y_reabre_el_nodo(self):
        paquete = self.paquetes() / "nodo2"
        entorno = dict(os.environ)
        entorno["PYTHONPATH"] = sysconfig.get_paths()["purelib"]
        interprete = getattr(sys, "_base_executable", sys.executable)
        for _ in range(2):
            proceso = subprocess.run([interprete, str(paquete / "arrancar.py")],
                                     cwd=self.raiz, input="estado\n\nsalir\n", text=True,
                                     capture_output=True, timeout=15, env=entorno)
            self.assertEqual(proceso.returncode, 0, proceso.stderr)
            self.assertIn("[N2]", proceso.stdout)
            self.assertIn("Vista acordada=", proceso.stdout)
            self.assertTrue((paquete / "datos" / "nodo2" / "estado.db").is_file())
        self.assertFalse((paquete / "interno" / "__pycache__").exists())

    def test_la_preparacion_no_sobrescribe_claves_y_rechaza_endpoints_duplicados(self):
        self.paquetes()
        archivo = self.raiz / "preparacion" / "nodo1" / "privada.key"
        anterior = archivo.read_bytes()
        with self.assertRaises(ValueError):
            crear_directorio(self.topologia, self.raiz / "preparacion")
        self.assertEqual(archivo.read_bytes(), anterior)
        self.nodos["3"]["puerto"] = self.nodos["4"]["puerto"]
        self.topologia.write_text(json.dumps(self.nodos), encoding="utf-8")
        with self.assertRaises(ValueError):
            crear_directorio(self.topologia, self.raiz / "invalido")
        self.assertFalse((self.raiz / "invalido").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
