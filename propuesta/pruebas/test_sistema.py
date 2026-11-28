"""Pruebas con TCP real, cuatro bases independientes y claves individuales."""
import copy
import json
import os
import socket
import sqlite3
import subprocess
import sys
import sysconfig
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "interno"))
from cliente import crear_solicitud, ejecutar
from comun import Firmas, cargar_config, enviar
from comun import BASE
from nodo import Nodo
from arrancar import crear_directorio as preparar


def esperar(condicion, segundos=15):
    limite = time.monotonic()+segundos
    while time.monotonic() < limite:
        if condicion():
            return
        time.sleep(0.05)
    raise AssertionError("No se cumplió la condición dentro del plazo")


class Laboratorio:
    def __init__(self, salud=False):
        self.temporal = tempfile.TemporaryDirectory(prefix="inventario-pbft-")
        self.ruta = Path(self.temporal.name)
        sockets = [socket.socket() for _ in range(4)]
        try:
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            topologia = {str(i): {"alias": f"Sucursal {i}", "host": "127.0.0.1",
                                  "puerto": sock.getsockname()[1], "capacidad": 10}
                         for i, sock in enumerate(sockets, 1)}
        finally:
            for sock in sockets:
                sock.close()
        archivo = self.ruta / "topologia.json"
        archivo.write_text(json.dumps(topologia), encoding="utf-8")
        self.config_path = preparar(archivo, self.ruta / "datos")
        self.config = cargar_config(self.config_path)
        self.firmas = {i: Firmas(self.config, i, self.config_path.parent / f"nodo{i}" / "privada.key")
                       for i in range(1, 5)}
        self.nodos, self.salud, self.mensajes = {}, salud, []
        for i in range(1, 5):
            self.arrancar(i)

    def arrancar(self, nid):
        nodo = Nodo(nid, self.config_path, espera=2.5, salud=self.salud, anunciar=self.mensajes.append)
        self.nodos[nid] = nodo
        nodo.iniciar()
        return nodo

    def detener(self, nid):
        self.nodos.pop(nid).cerrar()

    def pedir(self, op, datos=None, origen=2, timeout=18, solicitud=None):
        solicitud = solicitud or crear_solicitud(self.firmas[origen], op, datos)
        return ejecutar(self.config, self.firmas[origen], solicitud, timeout)

    def iguales(self):
        esperar(lambda: len({n.db.estado_hash() for n in self.nodos.values()}) == 1)

    def cerrar(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda n: n.cerrar(), self.nodos.values()))
        self.temporal.cleanup()


CLIENTE = {"nombre": "Ana", "correo": "ana@example.test", "telefono": "555", "direccion": "Calle 1"}
ARTICULO = {"nombre": "Teclado", "categoria": "Equipo", "precio": "125.50",
            "series": [f"SERIE{i}" for i in range(1, 9)]}


class SistemaTest(unittest.TestCase):
    def setUp(self):
        self.lab = Laboratorio(salud=self._testMethodName == "test_redistribucion_automatica")

    def tearDown(self):
        self.lab.cerrar()

    def test_n2_con_vista_muy_adelantada_recupera_el_grupo_sin_borrar_datos(self):
        lab = self.lab
        self.assertTrue(lab.pedir("CREAR_CLIENTE", CLIENTE)["exito"])
        lab.iguales()
        clave = (lab.config_path.parent / "nodo2" / "privada.key").read_bytes()
        lab.nodos[2].modo = "omitir"
        lab.nodos[2].pbft.iniciar_cambio(100)
        lab.detener(2)
        lab.detener(4)
        lab.arrancar(2)
        esperar(lambda: len({n.pbft.vista for n in lab.nodos.values()}) == 1
                and all(not n.pbft.estado["cambiando"] for n in lab.nodos.values()), 12)
        self.assertTrue(all(n.pbft.vista >= 100 for n in lab.nodos.values()))
        self.assertTrue(lab.pedir("CLIENTES")["exito"])
        self.assertEqual(lab.nodos[2].db.filas("SELECT nombre FROM cliente"), [{"nombre": "Ana"}])
        self.assertEqual((lab.config_path.parent / "nodo2" / "privada.key").read_bytes(), clave)

    def test_sin_quorum_los_temporizadores_no_adelantan_vistas_indefinidamente(self):
        lab = self.lab
        lab.detener(1)
        lab.detener(4)
        for nodo in lab.nodos.values():
            nodo.espera = 0.2
            nodo.pbft.iniciar_cambio(1)
        time.sleep(3)
        self.assertTrue(all(n.pbft.vista == 1 and n.pbft.estado["cambiando"] for n in lab.nodos.values()))
        self.assertTrue(all(n.db.ultimo()[0] == 0 for n in lab.nodos.values()))

    def test_ayuda_de_recuperacion_no_sustituye_quorum_y_limita_vistas_futuras(self):
        lab = self.lab
        for nodo in lab.nodos.values():
            nodo.modo = "omitir"  # Aislar los votos; PING/ESTADO siguen disponibles.
        pbft = lab.nodos[1].pbft
        def cambio(vista):
            return lab.firmas[2].firmar("CAMBIO_VISTA", {
                "epoca": 0, "vista": vista, "historial": [], "preparado": None})
        falso = cambio(4)
        falso["firma"] = "00"*64
        self.assertFalse(pbft.ayudar_recuperacion(2, {"base": 0, "cambio": falso}))
        self.assertEqual(pbft.vista, 0)
        self.assertTrue(pbft.ayudar_recuperacion(2, {"base": 0, "cambio": cambio(4)}))
        self.assertTrue(pbft.estado["cambiando"])
        self.assertEqual(pbft.votos_cambio(), 2)
        self.assertEqual(pbft.db.ultimo()[0], 0)
        incompleta = lab.firmas[1].firmar("NUEVA_VISTA", {
            "epoca": 0, "vista": 4, "cambios": list(pbft.cambios[4].values())})
        with self.assertRaises(ValueError):
            pbft.instalar_vista(incompleta)
        self.assertFalse(pbft.ayudar_recuperacion(2, {"base": 4, "cambio": cambio(8)}))
        for vista in range(5, 45):
            pbft.recibir_cambio(cambio(vista))
        self.assertEqual(pbft.vista, 4)
        self.assertLessEqual(len(pbft.cambios), 2)

    def test_recuperacion_adelantada_conserva_operacion_preparada(self):
        lab = self.lab
        for nodo in lab.nodos.values():
            original = nodo.pbft.difundir
            def filtrar(mensaje, original=original):
                if mensaje["tipo"] != "COMMIT" or mensaje["datos"]["vista"] != 0:
                    original(mensaje)
            nodo.pbft.difundir = filtrar
        solicitud = crear_solicitud(lab.firmas[2], "CREAR_CLIENTE", CLIENTE)
        for destino in lab.config["nodos"].values():
            enviar(destino, solicitud)
        esperar(lambda: all(n.pbft.estado["preparado"] for n in lab.nodos.values()), 3)
        lab.nodos[2].pbft.iniciar_cambio(100)
        self.assertTrue(lab.pedir("CREAR_CLIENTE", solicitud=solicitud)["exito"])
        lab.iguales()
        self.assertEqual(len(lab.nodos[2].db.filas("SELECT * FROM cliente")), 1)
        self.assertTrue(all(n.pbft.vista >= 100 for n in lab.nodos.values()))

    def test_caida_de_n2_coordinador_con_tres_nodos_y_su_retorno(self):
        lab = self.lab
        for nodo in list(lab.nodos.values()):
            nodo.pbft.iniciar_cambio(1)
        esperar(lambda: all(n.pbft.vista == 1 and not n.pbft.estado["cambiando"]
                            for n in lab.nodos.values()))
        self.assertTrue(lab.pedir("CLIENTES")["exito"])
        lab.detener(2)
        esperar(lambda: all(n.pbft.vista >= 2 and not n.pbft.estado["cambiando"]
                            and n.pbft.coordinador() == 3 for n in lab.nodos.values()), 20)
        self.assertTrue(lab.pedir("CREAR_CLIENTE", CLIENTE, origen=3)["exito"])
        lab.iguales()
        recuperado = lab.arrancar(2)
        esperar(lambda: recuperado.pbft.vista >= 2 and not recuperado.pbft.estado["cambiando"])
        self.assertTrue(lab.pedir("CLIENTES", origen=2)["exito"])
        lab.iguales()

    def test_negocio_concurrencia_acid_y_reintentos(self):
        lab = self.lab
        alta = lab.pedir("AGREGAR_ARTICULO", ARTICULO)
        self.assertTrue(alta["exito"], alta)
        destinos = list(alta["datos"]["asignacion"].values())
        self.assertEqual([destinos.count(n) for n in range(1, 5)], [2, 2, 2, 2])
        sobre = crear_solicitud(lab.firmas[2], "CREAR_CLIENTE", CLIENTE)
        cliente = lab.pedir("CREAR_CLIENTE", solicitud=sobre)
        self.assertEqual(cliente, lab.pedir("CREAR_CLIENTE", solicitud=sobre))
        self.assertEqual(cliente["datos"]["cliente"], 1)
        editado = lab.pedir("ACTUALIZAR_CLIENTE", {**CLIENTE, "nombre": "Ana editada", "cliente": 1, "version": 1})
        self.assertTrue(editado["exito"])
        viejo = lab.pedir("ACTUALIZAR_CLIENTE", {**CLIENTE, "cliente": 1, "version": 1})
        self.assertFalse(viejo["exito"])
        # Si falla el INSERT de venta (FK cliente), tampoco se descuenta inventario.
        invalida = lab.pedir("COMPRAR", {"unidad": 1, "cliente": 999})
        self.assertFalse(invalida["exito"])
        with ThreadPoolExecutor(max_workers=2) as pool:
            ventas = list(pool.map(lambda origen: lab.pedir("COMPRAR", {"unidad": 1, "cliente": 1}, origen), (2, 3)))
        self.assertEqual(sum(v["exito"] for v in ventas), 1, ventas)
        guia = next(v["datos"]["guia"] for v in ventas if v["exito"])
        self.assertEqual(guia, "1-SERIE1-1-1")
        self.assertEqual(len(lab.pedir("INVENTARIO")["datos"]), 7)
        self.assertEqual(len(lab.pedir("GUIAS")["datos"]), 1)
        lab.iguales()

    def test_capacidad_y_serie_duplicada_no_dejan_altas_parciales(self):
        lab = self.lab
        mala = lab.pedir("AGREGAR_ARTICULO", {**ARTICULO, "series": ["DUP", "DUP"]})
        self.assertFalse(mala["exito"])
        grande = lab.pedir("AGREGAR_ARTICULO", {**ARTICULO, "series": [f"X{i}" for i in range(41)]})
        self.assertFalse(grande["exito"])
        buena = lab.pedir("AGREGAR_ARTICULO", ARTICULO)
        self.assertEqual(buena["datos"]["articulo"], 1)
        self.assertEqual(len(lab.pedir("INVENTARIO")["datos"]), 8)
        lab.iguales()

    def test_votos_contradictorios_y_respuesta_falsa(self):
        lab = self.lab
        lab.nodos[4].modo = "equivocar"
        self.assertTrue(lab.pedir("CREAR_CLIENTE", CLIENTE)["exito"])
        lab.nodos[4].modo = "mentir"
        resultado = lab.pedir("CLIENTES")
        self.assertTrue(resultado["exito"])
        self.assertEqual(resultado["datos"][0]["nombre"], "Ana")
        lab.iguales()

    def test_coordinador_altera_solicitud_cambio_de_vista(self):
        lab = self.lab
        lab.nodos[1].modo = "alterar"
        resultado = lab.pedir("CREAR_CLIENTE", CLIENTE)
        self.assertTrue(resultado["exito"], resultado)
        self.assertGreaterEqual(lab.nodos[2].pbft.vista, 1)
        self.assertEqual(len(lab.pedir("CLIENTES")["datos"]), 1)
        lab.iguales()

    def test_coordinador_responde_ping_pero_omite_consenso(self):
        lab = self.lab
        lab.nodos[1].modo = "omitir"
        self.assertTrue(lab.pedir("CREAR_CLIENTE", CLIENTE)["exito"])
        self.assertGreaterEqual(lab.nodos[2].pbft.vista, 1)
        self.assertEqual(lab.pedir("CLIENTES")["datos"][0]["nombre"], "Ana")

    def test_sin_quorum_no_se_confirma_ni_modifica(self):
        lab = self.lab
        lab.detener(3)
        lab.detener(4)
        with self.assertRaises(TimeoutError):
            lab.pedir("CREAR_CLIENTE", CLIENTE, timeout=3)
        for nodo in lab.nodos.values():
            self.assertEqual(nodo.db.ultimo()[0], 0)
            self.assertEqual(nodo.db.filas("SELECT * FROM cliente"), [])

    def test_recuperacion_desde_historial_firmado(self):
        lab = self.lab
        lab.detener(4)
        self.assertTrue(lab.pedir("CREAR_CLIENTE", CLIENTE)["exito"])
        self.assertTrue(lab.pedir("AGREGAR_ARTICULO", ARTICULO)["exito"])
        lab.arrancar(4)
        lab.iguales()
        self.assertEqual(lab.nodos[4].db.ultimo()[0], 2)

    def test_reinicio_repara_datos_alterados_fuera_del_protocolo(self):
        lab = self.lab
        self.assertTrue(lab.pedir("CREAR_CLIENTE", CLIENTE)["exito"])
        lab.iguales()
        lab.detener(4)
        ruta = lab.config_path.parent / "nodo4" / "estado.db"
        with closing(sqlite3.connect(ruta)) as db:
            with db:
                db.execute("UPDATE cliente SET nombre='ALTERADO' WHERE id=1")
        nodo = lab.arrancar(4)
        self.assertEqual(nodo.db.filas("SELECT nombre FROM cliente")[0]["nombre"], "Ana")
        lab.iguales()

    def test_redistribucion_automatica(self):
        lab = self.lab
        self.assertTrue(lab.pedir("AGREGAR_ARTICULO", ARTICULO)["exito"])
        lab.detener(1)
        esperar(lambda: all(n.db.sucursales()[0]["activa"] == 0 for n in lab.nodos.values()), 25)
        inventario = lab.pedir("INVENTARIO")["datos"]
        self.assertEqual(len(inventario), 8)
        self.assertTrue(all(u["sucursal"] != 1 for u in inventario))
        lab.arrancar(1)
        esperar(lambda: all(n.db.sucursales()[0]["activa"] == 1 for n in lab.nodos.values()), 25)
        lab.iguales()

    def test_firma_falsa_votos_repetidos_y_historial_corrupto(self):
        lab = self.lab
        solicitud = crear_solicitud(lab.firmas[2], "CREAR_CLIENTE", CLIENTE)
        falsa = copy.deepcopy(solicitud)
        falsa["datos"]["datos"]["nombre"] = "Intruso"
        respuesta = enviar(lab.config["nodos"][1], falsa)
        self.assertEqual(respuesta["tipo"], "ERROR")
        self.assertTrue(lab.pedir("CREAR_CLIENTE", solicitud=solicitud)["exito"])
        lab.iguales()
        certificado = lab.nodos[1].db.historial()[0]
        repetido = copy.deepcopy(certificado)
        repetido["commits"] = [repetido["commits"][0]] * 3
        self.assertFalse(lab.nodos[2].pbft.decidido_valido(repetido))
        corrupto = copy.deepcopy(certificado)
        corrupto["propuesta"]["datos"]["solicitud"]["datos"]["datos"]["nombre"] = "Intruso"
        with self.assertRaises(ValueError):
            lab.nodos[2].pbft.sincronizar([corrupto])

    def test_preparado_sobrevive_reinicio_y_cambio_de_vista(self):
        lab = self.lab
        originales = {}
        # Interrumpir la fase COMMIT de la vista 0: hay prepare, todavía no venta confirmada.
        for nid, nodo in lab.nodos.items():
            originales[nid] = nodo.pbft.difundir
            original = nodo.pbft.difundir
            def filtrar(mensaje, original=original):
                if mensaje["tipo"] == "COMMIT" and mensaje["datos"]["vista"] == 0:
                    return
                original(mensaje)
            nodo.pbft.difundir = filtrar
        solicitud = crear_solicitud(lab.firmas[2], "CREAR_CLIENTE", CLIENTE)
        for info in lab.config["nodos"].values():
            enviar(info, solicitud)
        esperar(lambda: all(n.pbft.estado["preparado"] for n in lab.nodos.values()), 2)
        self.assertTrue(all(n.db.ultimo()[0] == 0 for n in lab.nodos.values()))
        lab.detener(4)
        recuperado = lab.arrancar(4)
        self.assertIsNotNone(recuperado.pbft.estado["preparado"])
        for nid in (1, 2, 3):
            lab.nodos[nid].pbft.iniciar_cambio(1)
        resultado = lab.pedir("CREAR_CLIENTE", solicitud=solicitud)
        self.assertTrue(resultado["exito"])
        self.assertEqual(len(lab.pedir("CLIENTES")["datos"]), 1)
        lab.iguales()

    def test_cuatro_procesos_y_caida_abrupta_del_coordinador(self):
        lab = self.lab
        for nid in list(lab.nodos):
            lab.detener(nid)
        procesos, logs = {}, []
        def arrancar(nid):
            archivo = (lab.ruta / f"proceso{nid}-{len(logs)}.log").open("w", encoding="utf-8")
            logs.append(archivo)
            # En Windows el python.exe del venv es un lanzador. Usar el intérprete
            # real permite terminar exactamente el proceso que tiene SQLite abierto.
            entorno = dict(os.environ)
            entorno["PYTHONPATH"] = sysconfig.get_paths()["purelib"]
            interprete = getattr(sys, "_base_executable", sys.executable)
            procesos[nid] = subprocess.Popen([
                interprete, "-u", str(BASE / "nodo.py"), "--id", str(nid),
                "--config", str(lab.config_path), "--sin-consola",
            ], stdin=subprocess.DEVNULL, stdout=archivo, stderr=subprocess.STDOUT,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), env=entorno)
        try:
            for nid in range(1, 5):
                arrancar(nid)
            ping = lab.firmas[2].firmar("PING", {})
            esperar(lambda: all(enviar(info, ping, 0.3) for info in lab.config["nodos"].values()), 12)
            self.assertTrue(lab.pedir("CREAR_CLIENTE", CLIENTE)["exito"])
            self.assertTrue(lab.pedir("AGREGAR_ARTICULO", ARTICULO)["exito"])
            compra = crear_solicitud(lab.firmas[2], "COMPRAR", {"unidad": 1, "cliente": 1})
            venta = lab.pedir("COMPRAR", solicitud=compra)
            self.assertTrue(venta["exito"])
            caido = procesos.pop(1)
            caido.kill()  # Sin finally del nodo: simula caída abrupta.
            caido.wait(timeout=5)
            self.assertIsNone(enviar(lab.config["nodos"][1], ping, 0.3))
            self.assertEqual(len(lab.pedir("INVENTARIO", timeout=25)["datos"]), 7)
            arrancar(1)
            self.assertEqual(lab.pedir("COMPRAR", solicitud=compra), venta)
            consulta = lab.firmas[2].firmar("ESTADO", {})
            def convergieron():
                estados = [enviar(info, consulta, 0.4) for info in lab.config["nodos"].values()]
                return all(estados) and len({e["datos"]["hash_estado"] for e in estados}) == 1
            esperar(convergieron, 20)
        finally:
            for proceso in procesos.values():
                proceso.terminate()
            for proceso in procesos.values():
                try:
                    proceso.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proceso.kill()
                    proceso.wait(timeout=5)
            for archivo in logs:
                archivo.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
