"""Ediciones y compras concurrentes con cuatro réplicas, TCP y SQLite reales."""
import io
import json
import sqlite3
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest.mock import patch

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "interno"))
from almacen import Almacen
from cliente import crear_solicitud, ejecutar
from interfaz import Consola
from test_sistema import ARTICULO, CLIENTE, Laboratorio

EDICION = {"articulo": 1, "version": 1, "nombre": "Teclado nuevo",
           "categoria": "Periféricos", "precio": "200.00"}


class ProductosTest(unittest.TestCase):
    def setUp(self):
        self.lab = Laboratorio()
        self.nodo = self.lab.nodos[2]
        self.nodo.operacion("CREAR_CLIENTE", {**CLIENTE, "telefono": "5512345678"})
        self.nodo.operacion("AGREGAR_ARTICULO", ARTICULO)

    def tearDown(self):
        self.lab.cerrar()

    def compra(self, unidad):
        return {"unidad": unidad["unidad"], "cliente": 1, "version": unidad["version"],
                "version_cliente": 1, "version_articulo": unidad["version_articulo"]}

    def interfaz(self, entradas):
        salida = io.StringIO()
        with patch("builtins.input", side_effect=entradas), redirect_stdout(salida):
            Consola(self.nodo).ejecutar()
        return salida.getvalue()

    def test_editar_producto_desde_consola_conserva_unidades_y_replicas(self):
        salida = self.interfaz(["editar_producto", "1", "Teclado nuevo", "", "200.00", "s", "", "salir"])
        self.assertIn("actualizado y confirmado", salida)
        productos = self.nodo.operacion("ARTICULOS")["datos"]
        self.assertEqual((productos[0]["nombre"], productos[0]["categoria"], productos[0]["precio_centavos"],
                          productos[0]["version"], productos[0]["disponibles"]),
                         ("Teclado nuevo", "Equipo", 20000, 2, 8))
        self.lab.iguales()
        self.lab.detener(4)
        self.lab.arrancar(4)
        self.lab.iguales()

    def test_producto_cambia_despues_del_resumen_compra_no_se_confirma(self):
        respuestas = iter(["comprar", "1", "1", "s", "", "salir"])
        def responder(_):
            respuesta = next(respuestas)
            if respuesta == "s":
                self.assertTrue(self.lab.nodos[3].operacion("ACTUALIZAR_ARTICULO", EDICION)["exito"])
            return respuesta
        salida = self.interfaz(responder)
        self.assertIn("producto o su precio cambiaron", salida)
        self.assertNotIn("VENTA CONFIRMADA", salida)
        self.assertEqual(self.nodo.db.filas("SELECT * FROM venta"), [])
        self.assertEqual(len(self.nodo.operacion("INVENTARIO")["datos"]), 8)
        self.assertFalse(self.nodo.pendiente.exists())

    def test_edicion_y_compra_simultaneas_respetan_el_orden_del_consenso(self):
        unidad = self.nodo.operacion("INVENTARIO")["datos"][0]
        barrera = threading.Barrier(2)
        def editar():
            barrera.wait(timeout=5)
            return self.lab.nodos[3].operacion("ACTUALIZAR_ARTICULO", EDICION)
        def comprar():
            barrera.wait(timeout=5)
            return self.nodo.operacion("COMPRAR", self.compra(unidad))
        with ThreadPoolExecutor(max_workers=2) as pool:
            futura_edicion, futura_compra = pool.submit(editar), pool.submit(comprar)
            edicion, compra = futura_edicion.result(), futura_compra.result()
        self.assertTrue(edicion["exito"])
        if compra["exito"]:
            self.assertEqual(compra["datos"]["precio_centavos"], 12550)
            self.assertEqual(compra["datos"]["nombre"], "Teclado")
            guias = self.nodo.operacion("GUIAS")["datos"]
            self.assertEqual(guias[0]["precio_centavos"], 12550)
        else:
            self.assertIn("cambiaron", compra["detalle"])
            self.assertEqual(self.nodo.db.filas("SELECT * FROM venta"), [])
        fresca = self.lab.nodos[4].operacion("INVENTARIO")["datos"][0]
        nueva = self.lab.nodos[4].operacion("COMPRAR", self.compra(fresca))
        self.assertTrue(nueva["exito"])
        self.assertEqual(nueva["datos"]["precio_centavos"], 20000)
        self.lab.iguales()

    def test_dos_ediciones_simultaneas_no_pierden_actualizaciones(self):
        barrera = threading.Barrier(2)
        def editar(nid, precio):
            barrera.wait(timeout=5)
            return self.lab.nodos[nid].operacion("ACTUALIZAR_ARTICULO", {**EDICION, "precio": precio})
        with ThreadPoolExecutor(max_workers=2) as pool:
            futuros = [pool.submit(editar, 2, "150.00"), pool.submit(editar, 3, "175.00")]
            resultados = [f.result() for f in futuros]
        self.assertEqual(sum(r["exito"] for r in resultados), 1)
        producto = self.nodo.operacion("ARTICULOS")["datos"][0]
        self.assertEqual(producto["version"], 2)
        self.assertIn(producto["precio_centavos"], (15000, 17500))
        self.lab.iguales()

    def test_venta_anterior_y_reintento_no_cambian_al_editar_producto_agotado(self):
        unidad = self.nodo.operacion("INVENTARIO")["datos"][0]
        compra = self.nodo.operacion("COMPRAR", self.compra(unidad))
        sobre = json.loads((self.nodo.carpeta / "ultima_solicitud.json").read_text(encoding="utf-8"))
        self.nodo.operacion("ACTUALIZAR_ARTICULO", EDICION)
        self.assertEqual(ejecutar(self.nodo.config, self.nodo.firmas, sobre), compra)
        guia = self.nodo.operacion("GUIAS")["datos"][0]
        self.assertEqual((guia["nombre"], guia["precio_centavos"]), ("Teclado", 12550))
        # El catálogo permite editar también un artículo sin unidades disponibles.
        for unidad in self.nodo.operacion("INVENTARIO")["datos"]:
            self.assertTrue(self.nodo.operacion("COMPRAR", self.compra(unidad))["exito"])
        self.assertEqual(self.nodo.operacion("ARTICULOS")["datos"][0]["disponibles"], 0)
        self.assertTrue(self.nodo.operacion("ACTUALIZAR_ARTICULO", {**EDICION, "version": 2, "precio": "210.00"})["exito"])
        self.assertEqual(self.nodo.operacion("GUIAS")["datos"][0]["precio_centavos"], 12550)

    def test_cancelacion_validacion_y_no_cambio_no_modifican_producto(self):
        self.interfaz(["editar_producto", "1", "cancelar", "salir"])
        self.interfaz(["editar_producto", "1", "", "", "", "", "salir"])
        with self.assertRaises(ValueError):
            self.nodo.operacion("ACTUALIZAR_ARTICULO", {**EDICION, "precio": "-10"})
        with self.assertRaises(ValueError):
            self.nodo.operacion("COMPRAR", {"unidad": 1, "cliente": 1})
        self.assertFalse(self.nodo.pendiente.exists())
        self.assertEqual(self.nodo.operacion("ARTICULOS")["datos"][0]["version"], 1)

    def test_historial_formato_anterior_y_guia_legada_se_conservan(self):
        inventario_viejo = crear_solicitud(self.nodo.firmas, "INVENTARIO", {"_formato": 2})
        original = ejecutar(self.nodo.config, self.nodo.firmas, inventario_viejo)
        self.assertNotIn("version_articulo", original["datos"][0])
        # Una venta del primer formato no tenía instantánea de comprobante.
        venta = self.lab.pedir("COMPRAR", {"unidad": 1, "cliente": 1})
        self.assertTrue(venta["exito"])
        self.assertEqual(self.nodo.db.filas("SELECT * FROM comprobante"), [])
        self.assertTrue(self.nodo.operacion("ACTUALIZAR_ARTICULO", EDICION)["exito"])
        self.assertTrue(self.nodo.operacion("ACTUALIZAR_ARTICULO", {**EDICION, "version": 2, "precio": "250.00"})["exito"])
        self.assertEqual(self.nodo.operacion("GUIAS")["datos"][0]["precio_centavos"], 12550)
        self.lab.iguales()
        self.lab.detener(4)
        reabierto = self.lab.arrancar(4)
        self.lab.iguales()
        self.assertEqual(ejecutar(reabierto.config, reabierto.firmas, inventario_viejo), original)

    def test_consola_misma_vm_protege_archivo_pendiente_entre_hilos(self):
        inicio, terminar = threading.Event(), threading.Event()
        def demora(*_):
            inicio.set()
            if not terminar.wait(5):
                raise AssertionError("La operación de prueba no se liberó")
            raise TimeoutError("Simular pérdida de respuesta")
        with ThreadPoolExecutor(max_workers=1) as pool, patch("nodo.ejecutar", side_effect=demora):
            futuro = pool.submit(self.nodo.operacion, "ACTUALIZAR_ARTICULO", EDICION)
            try:
                self.assertTrue(inicio.wait(3))
                guardada = self.nodo.pendiente.read_bytes()
                with self.assertRaisesRegex(ValueError, "pendiente"):
                    self.nodo.operacion("ACTUALIZAR_ARTICULO", {**EDICION, "precio": "300.00"})
                self.assertEqual(self.nodo.pendiente.read_bytes(), guardada)
            finally:
                terminar.set()
            with self.assertRaises(TimeoutError):
                futuro.result()


class MigracionProductoTest(unittest.TestCase):
    def test_base_antigua_se_migra_sin_perder_producto(self):
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal) / "vieja.db"
            with closing(sqlite3.connect(ruta)) as db:
                db.execute("CREATE TABLE articulo(id INTEGER PRIMARY KEY,nombre TEXT,categoria TEXT,precio_centavos INTEGER)")
                db.execute("INSERT INTO articulo VALUES(1,'Anterior','Equipo',500)")
                db.commit()
            config = {"cluster": "migracion", "nodos": {1: {"alias": "N1", "capacidad": 10}}}
            almacen = Almacen(ruta, config)
            try:
                self.assertEqual(almacen.filas("SELECT nombre,version FROM articulo"), [{"nombre": "Anterior", "version": 1}])
                almacen.migrar_esquema()  # La segunda ejecución conserva el mismo esquema.
            finally:
                almacen.cerrar()


if __name__ == "__main__":
    unittest.main(verbosity=2)
