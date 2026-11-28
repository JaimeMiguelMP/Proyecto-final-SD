"""Flujos del vendedor: validación, cancelación, confirmación y comprobante."""
import io
import json
import queue
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "interno"))
from cliente import crear_solicitud, ejecutar
from interfaz import Consola
from validacion import correo, entero, precio, series, telefono
from test_sistema import ARTICULO, CLIENTE, Laboratorio

CLIENTE_VALIDO = {**CLIENTE, "telefono": "5512345678"}


class FormulariosTest(unittest.TestCase):
    def setUp(self):
        self.temporal = tempfile.TemporaryDirectory(prefix="formularios-sd-")
        self.nodo = SimpleNamespace(id=2, modo="normal", avisos=queue.Queue(),
            pendiente=Path(self.temporal.name)/"pendiente.json",
            pbft=SimpleNamespace(estado={"cambiando": False}, coordinador=lambda: 1, vista=0, quorum=3),
            db=SimpleNamespace(ultimo=lambda: (0, "INICIO")),
            operacion=Mock(return_value={"exito": True, "datos": {"cliente": 7}}))

    def tearDown(self):
        self.temporal.cleanup()

    def test_formulario_repite_entradas_invalidas_y_explica_comando(self):
        entradas = ["crear", "", "Ana", "sin-arroba", "ANA@example.test", "abc", "5512345678",
                    "", "Calle 1", "", "salir"]
        salida = io.StringIO()
        with patch("builtins.input", side_effect=entradas), redirect_stdout(salida):
            Consola(self.nodo).ejecutar()
        self.nodo.operacion.assert_called_once_with("CREAR_CLIENTE", CLIENTE_VALIDO)
        self.assertGreaterEqual(salida.getvalue().count("Dato inválido"), 4)
        self.assertIn("VENTAS", salida.getvalue().upper())
        self.assertIn("Registra nombre", salida.getvalue())
        self.assertNotIn('"exito"', salida.getvalue())

    def test_validaciones_de_precio_series_ids_y_contacto(self):
        casos = [(precio, "-1"), (precio, "0"), (precio, "NaN"), (precio, "10.123"),
                 (entero, "0"), (entero, "1.5"), (entero, True),
                 (series, "A1,A1"), (series, "A1,,A2"), (series, "A 1"),
                 (correo, "sin-arroba"), (telefono, "abc1234567")]
        for validar, dato in casos:
            with self.subTest(dato=dato), self.assertRaises(ValueError):
                validar(dato)
        self.assertEqual(precio("125,50"), "125.50")
        self.assertEqual(series(" A1, A2 "), ["A1", "A2"])

    def test_listados_paginados_y_menu_recuperable_sin_ips(self):
        salida = io.StringIO()
        with patch("builtins.input", side_effect=["n", "p", ""]), redirect_stdout(salida):
            Consola(self.nodo).lista("CLIENTES", [{"id": i} for i in range(20)], [("id", "ID", 5)])
        self.assertIn("Página 2/", salida.getvalue())
        self.assertNotIn("192.168", salida.getvalue())
        with patch("builtins.input", side_effect=["1", "return", "salir"]), redirect_stdout(salida):
            Consola(self.nodo).ejecutar()
        self.assertIn("MENÚ PRINCIPAL", salida.getvalue())
        self.nodo.operacion.assert_not_called()

    def test_paginacion_solo_muestra_las_direcciones_disponibles(self):
        consola = Consola(self.nodo)
        consola.por_pagina = 3
        salida = io.StringIO()
        capturas, posicion = [], 0
        entradas = iter(["n", "n", "p", ""])
        def contestar(_):
            nonlocal posicion
            capturas.append(salida.getvalue()[posicion:])
            posicion = len(salida.getvalue())
            return next(entradas)
        with patch("builtins.input", side_effect=contestar), redirect_stdout(salida):
            consola.lista("CLIENTES", [{"id": i} for i in range(1, 8)], [("id", "ID", 5)])
        self.assertIn("n: siguiente", capturas[0])
        self.assertNotIn("p: anterior", capturas[0])
        self.assertIn("n: siguiente", capturas[1])
        self.assertIn("p: anterior", capturas[1])
        self.assertNotIn("n: siguiente", capturas[2])
        self.assertIn("p: anterior", capturas[2])
        self.assertIn("Página 2/3", capturas[3])

    def test_una_pagina_no_ofrece_paginacion_y_seleccion_repite_sin_pausa_extra(self):
        salida = io.StringIO()
        with patch("builtins.input", return_value="") as entrada, redirect_stdout(salida):
            Consola(self.nodo).lista("CLIENTES", [{"id": 1}], [("id", "ID", 5)])
        self.assertEqual(entrada.call_count, 1)
        self.assertNotIn("siguiente", salida.getvalue())
        self.assertNotIn("anterior", salida.getvalue())
        self.assertNotIn("Página 1/1", salida.getvalue())
        self.assertNotIn("ID: seleccionar", salida.getvalue())
        salida = io.StringIO()
        with patch("builtins.input", side_effect=["99", "1"]) as entrada, redirect_stdout(salida):
            elegida = Consola(self.nodo).lista("CLIENTE", [{"id": 1}], [("id", "ID", 5)], "id")
        self.assertEqual(elegida, {"id": 1})
        self.assertEqual(entrada.call_count, 2)
        self.assertIn("Enter: cancelar", salida.getvalue())
        self.assertNotIn("Enter para seguir", salida.getvalue())

    def test_cancelar_formulario_regresa_sin_pedir_otro_enter(self):
        salida = io.StringIO()
        with patch("builtins.input", side_effect=["crear", "cancelar", "salir"]) as entrada, redirect_stdout(salida):
            Consola(self.nodo).ejecutar()
        self.assertEqual(entrada.call_count, 3)
        self.nodo.operacion.assert_not_called()
        self.assertIn("Operación cancelada.", salida.getvalue())
        self.assertIn("Detener este nodo (salir)", salida.getvalue())

    def test_estado_distingue_candidato_de_coordinador_acordado(self):
        self.nodo.pbft.estado["cambiando"] = True
        self.nodo.pbft.coordinador = lambda: 4
        self.nodo.pbft.vista = 3
        self.nodo.pbft.votos_cambio = lambda: 1
        self.nodo.visibles = {2, 3, 4}
        salida = io.StringIO()
        with patch("builtins.input", return_value=""), redirect_stdout(salida):
            Consola(self.nodo).accion("estado")
        self.assertIn("Candidato: N4", salida.getvalue())
        self.assertIn("Vista solicitada=3", salida.getvalue())
        self.assertIn("1/3", salida.getvalue())
        self.assertNotIn("Coordinador: N4", salida.getvalue())

    def test_encabezado_cambia_durante_la_entrada_sin_borrar_formulario(self):
        class Terminal(io.StringIO):
            encoding = "utf-8"
            def isatty(self):
                return True
            def fileno(self):
                return 17
        salida, entrada = Terminal(), Terminal()
        canonico = SimpleNamespace(ICANON=2, tcgetattr=lambda _: [0, 0, 0, 2])
        consola = Consola(self.nodo)
        self.nodo.pbft.estado["cambiando"] = True
        veces = 0
        def esperar_tecla(*_):
            nonlocal veces
            veces += 1
            if veces == 1:
                self.nodo.pbft.estado["cambiando"] = False
                self.nodo.pbft.coordinador = lambda: 3
                return [], [], []
            return [entrada], [], []
        with patch("sys.stdin", entrada), patch("sys.stdout", salida), \
                patch("interfaz.os.name", "posix"), patch.dict(sys.modules, {"termios": canonico}), \
                patch("interfaz.select.select", side_effect=esperar_tecla), \
                patch("interfaz.os.read", return_value="Muñoz\n".encode("utf-8")), \
                patch("builtins.input") as bloqueante:
            consola.pantalla("EDITAR CLIENTE")
            escrito = consola.entrada("Nombre: ")
        self.assertEqual(escrito, "Muñoz")
        self.assertIn("Elección en curso", salida.getvalue())
        self.assertIn("\0337\033[1;1H\033[2K", salida.getvalue())
        self.assertIn("Coordinador N3\0338", salida.getvalue())
        self.assertEqual(salida.getvalue().count("\033[2J"), 1)
        self.assertEqual(salida.getvalue().count("Nombre: "), 1)
        bloqueante.assert_not_called()

    def test_encabezado_sin_cambios_no_reimprime_y_tuberia_conserva_input(self):
        consola = Consola(self.nodo)
        salida = io.StringIO()
        with redirect_stdout(salida):
            consola.pantalla("CLIENTES")
            antes = salida.getvalue()
            with patch.object(salida, "isatty", return_value=True):
                consola.actualizar_encabezado()
            self.assertEqual(salida.getvalue(), antes)
            with patch("builtins.input", return_value="2") as leer:
                self.assertEqual(consola.entrada("N2> "), "2")
                leer.assert_called_once_with("N2> ")


class VentaInterfazTest(unittest.TestCase):
    def setUp(self):
        self.lab = Laboratorio()
        self.lab.pedir("CREAR_CLIENTE", CLIENTE_VALIDO)
        self.lab.pedir("AGREGAR_ARTICULO", ARTICULO)
        self.nodo = self.lab.nodos[2]

    def tearDown(self):
        self.lab.cerrar()

    def consola(self, entradas):
        salida = io.StringIO()
        with patch("builtins.input", side_effect=entradas), redirect_stdout(salida):
            Consola(self.nodo).ejecutar()
        return salida.getvalue()

    def test_cancelar_resumen_no_vende_ni_genera_guia(self):
        salida = self.consola(["comprar", "1", "1", "n", "", "salir"])
        self.assertIn("RESUMEN ANTES DE COMPRAR", salida)
        self.assertIn("Operación cancelada", salida)
        self.assertNotIn("VENTA CONFIRMADA", salida)
        self.assertEqual(self.nodo.db.filas("SELECT * FROM venta"), [])
        self.assertEqual(self.nodo.db.db.execute("SELECT COUNT(*) FROM unidad WHERE vendida=0").fetchone()[0], 8)
        self.assertFalse(self.nodo.pendiente.exists())

    def test_confirmacion_comprobante_stock_y_direccion_guardada(self):
        salida = self.consola(["comprar", "1", "1", "s", "", "salir"])
        self.assertLess(salida.index("RESUMEN ANTES DE COMPRAR"), salida.index("VENTA CONFIRMADA"))
        self.assertIn("TOTAL: $125.50", salida)
        self.assertIn("GUÍA GUARDADA: 1-SERIE1-1-1", salida)
        self.assertIn("7 unidades en el inventario general", salida)
        self.assertNotIn('"precio_centavos"', salida)
        self.nodo.operacion("ACTUALIZAR_CLIENTE", {**CLIENTE_VALIDO, "cliente": 1, "version": 1,
                                                  "direccion": "Dirección nueva"})
        guias = self.nodo.operacion("GUIAS")["datos"]
        self.assertEqual(guias[0]["direccion"], "Calle 1")
        self.assertEqual(len(guias), 1)
        self.lab.iguales()
        self.lab.detener(4)
        self.lab.arrancar(4)
        self.lab.iguales()

    def test_cliente_cambia_despues_del_resumen_no_se_vende(self):
        entradas = iter(["comprar", "1", "1", "s", "", "salir"])
        def contestar(_):
            opcion = next(entradas)
            if opcion == "s":
                self.lab.nodos[3].operacion("ACTUALIZAR_CLIENTE", {**CLIENTE_VALIDO, "cliente": 1,
                    "version": 1, "direccion": "Otra dirección"})
            return opcion
        salida = self.consola(contestar)
        self.assertIn("Los datos del cliente cambiaron", salida)
        self.assertNotIn("VENTA CONFIRMADA", salida)
        self.assertEqual(self.nodo.db.filas("SELECT * FROM venta"), [])

    def test_reintentar_pendiente_sobrevive_consultas_y_no_duplica_venta(self):
        with patch("nodo.ejecutar", side_effect=TimeoutError()), self.assertRaises(TimeoutError):
            self.nodo.operacion("COMPRAR", {"unidad": 1, "cliente": 1, "version": 1,
                                            "version_cliente": 1, "version_articulo": 1})
        guardada = json.loads(self.nodo.pendiente.read_text(encoding="utf-8"))
        self.nodo.operacion("INVENTARIO")
        self.assertTrue(self.nodo.pendiente.exists())
        with self.assertRaises(ValueError):
            self.nodo.operacion("COMPRAR", {"unidad": 2, "cliente": 1})
        operacion, respuesta = self.nodo.reintentar()
        self.assertEqual(operacion, "COMPRAR")
        self.assertTrue(respuesta["exito"])
        self.assertFalse(self.nodo.pendiente.exists())
        repetida = ejecutar(self.lab.config, self.lab.firmas[2], guardada)
        self.assertEqual(respuesta, repetida)
        self.assertEqual(len(self.nodo.db.filas("SELECT * FROM venta")), 1)

    def test_entrada_remota_invalida_no_entra_a_fifo_y_historial_antiguo_se_conserva(self):
        datos = {**CLIENTE_VALIDO, "correo": "invalido", "_formato": 2}
        falsa = crear_solicitud(self.lab.firmas[4], "CREAR_CLIENTE", datos)
        for nodo in self.lab.nodos.values():
            self.assertEqual(nodo.atender(falsa)["tipo"], "ERROR")
        with self.assertRaises(ValueError):
            self.nodo.operacion("CREAR_CLIENTE", datos)
        self.assertFalse(self.nodo.pendiente.exists())
        # Un cliente anterior a esta interfaz puede tener un correo mal formado:
        # reproducir su historial no debe borrar ese registro ni desplazar sus ID.
        viejo = {**CLIENTE_VALIDO, "correo": "correo-antiguo", "telefono": "123"}
        self.assertTrue(self.lab.pedir("CREAR_CLIENTE", viejo)["exito"])
        self.lab.iguales()
        self.lab.detener(4)
        recuperado = self.lab.arrancar(4)
        self.lab.iguales()
        self.assertEqual(len(recuperado.db.filas("SELECT * FROM cliente")), 2)
        self.assertEqual(recuperado.db.filas("SELECT correo FROM cliente WHERE id=2")[0]["correo"], "correo-antiguo")


if __name__ == "__main__":
    unittest.main(verbosity=2)
