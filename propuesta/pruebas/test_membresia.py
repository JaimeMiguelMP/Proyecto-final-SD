"""Altas reales con TCP, épocas, recuperación y anuncios no confiables."""
import copy
import json
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "interno"))
from arrancar import ARCHIVOS_INTERNOS, crear_universal
from cliente import crear_solicitud, ejecutar
from comun import codificar, resumen
from descubrimiento import Control, Peticion, RedLocal, auditar, configurar, identidad_local, sobre
from membresia import parametros
from nodo import Nodo
from test_sistema import Laboratorio, esperar


def puerto_libre():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class PaqueteYRedTest(unittest.TestCase):
    def test_entrega_visible_identica_sin_claves_y_con_identidad_local_persistente(self):
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal)
            a = crear_universal(ruta / "a")
            b = crear_universal(ruta / "b")
            def archivos(carpeta):
                return {str(p.relative_to(carpeta)): p.read_bytes() for p in carpeta.rglob("*") if p.is_file()}
            self.assertEqual(archivos(a.parent), archivos(b.parent))
            self.assertEqual({p.name for p in a.parent.iterdir()}, {"arrancar.py", "interno"})
            self.assertEqual({p.name for p in (a.parent / "interno").iterdir()}, set(ARCHIVOS_INTERNOS) | {"entrada.py"})
            self.assertFalse(list(a.parent.rglob("*.key")))
            self.assertFalse((a.parent / "datos").exists())
            for archivo in a.parent.rglob("*.py"):
                compile(archivo.read_text(encoding="utf-8"), str(archivo), "exec")
            _, p1 = identidad_local(ruta / "vm1")
            _, p2 = identidad_local(ruta / "vm2")
            self.assertNotEqual(p1, p2)
            self.assertEqual(identidad_local(ruta / "vm1")[1], p1)

    def test_entregable_ejecutable_usa_modulos_visibles_y_explica_dependencia(self):
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal)
            entrega = crear_universal(ruta)
            # Python aislado, sin paquetes instalados: no se inicia ninguna red.
            interprete = getattr(sys, "_base_executable", sys.executable)
            proceso = subprocess.run([interprete, "-I", "-S", str(entrega)],
                                     capture_output=True, text=True, timeout=10)
            self.assertEqual(proceso.returncode, 1, proceso.stdout)
            self.assertIn("apt install python3-cryptography", proceso.stderr)
            self.assertNotIn("Traceback", proceso.stderr)
            self.assertTrue((ruta / "interno" / "esquema.sql").exists())
            self.assertTrue((ruta / "interno" / "consenso.py").exists())
            self.assertFalse((ruta / "datos").exists())

    def test_descubrimiento_no_depende_del_prefijo_y_no_concede_votos(self):
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal)
            clave, publica = identidad_local(ruta / "emisor")
            propia, _ = identidad_local(ruta / "receptor")
            red = RedLocal(ruta / "receptor", propia, ip="192.168.144.10")
            for ip in ("192.168.144.11", "192.134.23.41"):
                mensaje = sobre(clave, {"servicio": "inventario-sd-v2", "host": ip,
                                       "puerto": 5001, "sesion": ip, "contador": 1, "cluster": "prueba"})
                self.assertTrue(red.registrar(mensaje, ip))
                self.assertNotIn(publica, red.peers)  # todavía falta el reto TCP
                self.assertFalse(red.registrar(mensaje, "192.168.144.99"))
                alterado = copy.deepcopy(mensaje)
                alterado["datos"]["host"] = "192.168.144.99"
                self.assertFalse(red.registrar(alterado, "192.168.144.99"))
            self.assertIsNone(red.nodo)

    def test_quorum_para_cualquier_cantidad(self):
        self.assertEqual([parametros(n) for n in range(1, 9)],
                         [(0, 1), (0, 2), (0, 3), (1, 3), (1, 4), (1, 5), (2, 5), (2, 6)])

    def test_multicast_real_aislado_en_loopback_y_reto_tcp(self):
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal)
            puerto = puerto_libre()
            redes = [RedLocal(ruta / str(i), identidad_local(ruta / str(i))[0],
                              ip="127.0.0.1", puerto=puerto, control=puerto_libre(), grupo="239.255.42.198")
                     for i in range(2)]
            try:
                for red in redes:
                    red.iniciar()
                esperar(lambda: redes[0].publica in redes[1].peers and redes[1].publica in redes[0].peers, 8)
                self.assertTrue((ruta / "0" / "rutas.json").exists())
                self.assertTrue((ruta / "1" / "rutas.json").exists())
                self.assertIsNone(redes[0].nodo)
            finally:
                for red in redes:
                    red.cerrar()

    def test_inicio_desde_cero_cuatro_altas_automaticas_por_control(self):
        # Los anuncios se inyectan; el control, PBFT y las bases usan TCP real.
        with tempfile.TemporaryDirectory() as temporal:
            raiz = Path(temporal)
            nodos, servidores, redes = [], [], []
            try:
                base = raiz / "vm1"
                clave, _ = identidad_local(base / "datos")
                red = RedLocal(base / "datos", clave, ip="127.0.0.1", negocio=puerto_libre())
                nid, config, estado = configurar(base, red, preguntar=lambda _: "s")
                self.assertEqual(nid, 1)
                self.assertIsNone(estado)
                nodo = Nodo(nid, config, salud=False, anunciar=lambda _: None)
                nodo.iniciar()
                nodos.append(nodo)
                red.conectar(nodo)
                redes.append(red)
                servidor = Control(("127.0.0.1", 0), Peticion)
                servidor.red = red
                servidores.append(servidor)
                threading.Thread(target=servidor.serve_forever, daemon=True).start()
                peer = sobre(clave, {"cluster": nodo.config["cluster"], "host": "127.0.0.1",
                                     "puerto": servidor.server_address[1]})
                for nid in (2, 3, 4):
                    base = raiz / f"vm{nid}"
                    clave, _ = identidad_local(base / "datos")
                    red = RedLocal(base / "datos", clave, ip="127.0.0.1", negocio=puerto_libre())
                    red.peers[peer["publica"]] = peer
                    actual, config, estado = configurar(base, red, preguntar=lambda _: self.fail("No debe pedir IP"))
                    self.assertEqual(actual, nid)
                    nodo = Nodo(nid, config, salud=False, anunciar=lambda _: None)
                    nodo.pbft.sincronizar(estado["historial"])
                    nodo.iniciar()
                    nodos.append(nodo)
                esperar(lambda: all(n.pbft.ids == [1, 2, 3, 4] for n in nodos))
                self.assertTrue(nodos[3].operacion("CLIENTES")["exito"])
                esperar(lambda: len({n.db.estado_hash() for n in nodos}) == 1)
            finally:
                for servidor in servidores:
                    servidor.shutdown()
                    servidor.server_close()
                for nodo in nodos:
                    nodo.cerrar()


class MembresiaTest(unittest.TestCase):
    def setUp(self):
        self.lab = Laboratorio()
        self.extras = []

    def tearDown(self):
        for nodo in self.extras:
            nodo.cerrar()
        self.lab.cerrar()

    def incorporar(self):
        origen = self.lab.nodos[2]
        nid = max(origen.pbft.ids)+1
        ruta = self.lab.ruta / f"vm{nid}"
        clave, publica = identidad_local(ruta)
        secuencia, anterior = origen.db.ultimo()
        d = {"cluster": origen.config["cluster"], "publica": publica, "host": "127.0.0.1",
             "puerto": puerto_libre(), "capacidad": 12, "secuencia": secuencia, "anterior": anterior}
        ingreso = {"datos": d, "firma": clave.sign(codificar(d)).hex()}
        solicitud = crear_solicitud(origen.firmas, "INCORPORAR_NODO", {"id": nid, "ingreso": ingreso})
        resultado = ejecutar(origen.config, origen.firmas, solicitud, timeout=20)
        self.assertTrue(resultado["exito"], resultado)
        esperar(lambda: all(nid in n.pbft.ids for n in self.lab.nodos.values()))
        estado = {"cluster": origen.config["cluster"], "genesis": origen.pbft.iniciales,
                  "historial": origen.db.historial()}
        miembros, _ = auditar(estado)
        self.assertIn(nid, miembros)
        config = {"cluster": origen.config["cluster"], "genesis": origen.pbft.iniciales, "nodos": miembros}
        config_path = ruta / "directorio.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        carpeta = ruta / f"nodo{nid}"
        carpeta.mkdir()
        shutil.copyfile(ruta / "identidad.key", carpeta / "privada.key")
        nuevo = Nodo(nid, config_path, salud=False, espera=3, anunciar=self.lab.mensajes.append)
        nuevo.pbft.sincronizar(estado["historial"])
        nuevo.iniciar()
        self.extras.append(nuevo)
        return nuevo

    def pedir(self, nodo, operacion="CLIENTES", datos=None):
        solicitud = crear_solicitud(nodo.firmas, operacion, datos)
        return ejecutar(nodo.config, nodo.firmas, solicitud, timeout=25)

    def test_recuperacion_de_vista_adelantada_con_siete_votantes(self):
        for _ in range(3):
            nuevo = self.incorporar()
        grupo = [*self.lab.nodos.values(), *self.extras]
        self.lab.nodos[2].pbft.iniciar_cambio(1000)
        esperar(lambda: len({n.pbft.vista for n in grupo}) == 1
                and all(not n.pbft.estado["cambiando"] for n in grupo), 15)
        self.assertTrue(self.pedir(nuevo)["exito"])
        self.assertTrue(all(n.pbft.vista >= 1000 for n in grupo))

    def test_dos_altas_simultaneas_no_detienen_el_coordinador(self):
        coordinador = self.lab.nodos[1]
        red_maestro = RedLocal(self.lab.ruta, coordinador.firmas.privada, ip="127.0.0.1")
        red_maestro.conectar(coordinador)
        servidor = Control(("127.0.0.1", 0), Peticion)
        servidor.red = red_maestro
        threading.Thread(target=servidor.serve_forever, daemon=True).start()
        peer = sobre(coordinador.firmas.privada, {"cluster": coordinador.config["cluster"],
                     "host": "127.0.0.1", "puerto": servidor.server_address[1]})
        esperando = []
        def entrar(numero):
            base = self.lab.ruta / f"paralela{numero}"
            clave, _ = identidad_local(base / "datos")
            red = RedLocal(base / "datos", clave, ip="127.0.0.1", negocio=puerto_libre())
            esperando.append(red)
            red.peers[peer["publica"]] = peer
            nid, config, estado = configurar(base, red, preguntar=lambda _: self.fail("Ya existe clúster"))
            nodo = Nodo(nid, config, salud=False, espera=3, anunciar=self.lab.mensajes.append)
            nodo.pbft.sincronizar(estado["historial"])
            nodo.iniciar()
            self.extras.append(nodo)
            return nodo
        pool = ThreadPoolExecutor(max_workers=2)
        try:
            futuros = [pool.submit(entrar, n) for n in (1, 2)]
            nuevos = [f.result(timeout=30) for f in futuros]
            self.assertEqual({n.id for n in nuevos}, {5, 6})
            self.assertTrue(self.pedir(nuevos[1])["exito"])
            esperar(lambda: all(not n.pendientes for n in [*self.lab.nodos.values(), *self.extras]), 6)
            self.assertTrue(coordinador.hilos[1].is_alive())
        finally:
            for red in esperando:
                red.fin.set()
            pool.shutdown(wait=True, cancel_futures=True)
            servidor.shutdown()
            servidor.server_close()

    def test_retorno_descubre_miembros_nuevos_con_el_genesis_local(self):
        self.lab.detener(3)
        nuevo = self.incorporar()
        red_nueva = RedLocal(self.lab.ruta, nuevo.firmas.privada, ip="127.0.0.1")
        red_nueva.conectar(nuevo)
        servidor = Control(("127.0.0.1", 0), Peticion)
        servidor.red = red_nueva
        threading.Thread(target=servidor.serve_forever, daemon=True).start()
        antiguo = Nodo(3, self.lab.config_path, salud=False, anunciar=self.lab.mensajes.append)
        self.lab.nodos[3] = antiguo  # Sin servidor ni monitor: la recuperación debe venir del control.
        try:
            self.assertEqual(antiguo.pbft.ids, [1, 2, 3, 4])
            red_antigua = RedLocal(self.lab.ruta, antiguo.firmas.privada, ip="127.0.0.1")
            red_antigua.conectar(antiguo)
            peer = sobre(nuevo.firmas.privada, {"cluster": nuevo.config["cluster"], "host": "127.0.0.1",
                                               "puerto": servidor.server_address[1]})
            red_antigua.recuperar_desde(peer)
            self.assertEqual(antiguo.pbft.ids, [1, 2, 3, 4, 5])
            self.assertEqual(antiguo.db.estado_hash(), nuevo.db.estado_hash())
        finally:
            servidor.shutdown()
            servidor.server_close()

    def test_altas_cinco_seis_siete_todos_votan_y_conservan_historial(self):
        for cantidad in (5, 6, 7):
            nuevo = self.incorporar()
            self.assertEqual(len(nuevo.pbft.ids), cantidad)
            self.lab.nodos[4].modo = "omitir"
            if cantidad == 7:
                self.lab.nodos[3].modo = "omitir"
            resultado = self.pedir(nuevo)
            self.lab.nodos[4].modo = self.lab.nodos[3].modo = "normal"
            self.assertTrue(resultado["exito"])
            esperar(lambda: all(n.db.ultimo() == nuevo.db.ultimo()
                                for n in [*self.lab.nodos.values(), *self.extras]))
            certificado = nuevo.db.historial()[-1]
            self.assertIn(nuevo.id, {v["origen"] for v in certificado["prepares"] + certificado["commits"]})
            self.assertEqual(certificado["propuesta"]["datos"]["epoca"], cantidad-4)
            for nodo in [*self.lab.nodos.values(), *self.extras]:
                self.assertTrue(nodo.pbft.historial_valido(nuevo.db.historial()))
                self.assertEqual(nodo.db.estado_hash(), nuevo.db.estado_hash())
        # Siete miembros: dos pueden fallar y el quórum sigue siendo cinco.
        self.lab.detener(1)
        self.lab.detener(4)
        self.assertTrue(self.pedir(nuevo)["exito"])
        self.assertNotEqual(nuevo.pbft.coordinador(), 1)
        self.assertEqual(nuevo.pbft.quorum, 5)

    def test_epoca_cerrada_no_decide_y_reinicio_recupera_miembros(self):
        nuevo = self.incorporar()
        self.assertTrue(self.pedir(nuevo)["exito"])
        origen = self.lab.nodos[2]
        historia = origen.db.historial()
        # Falsificar la época de un certificado rompe su firma y su quórum histórico.
        falso = copy.deepcopy(historia)
        falso[-1]["propuesta"]["datos"]["epoca"] = 0
        self.assertFalse(origen.pbft.historial_valido(falso))
        secuencia, anterior = origen.db.ultimo()
        peticion = crear_solicitud(origen.firmas, "CLIENTES")
        propuesta = self.lab.firmas[1].firmar("PROPUESTA", {
            "epoca": 0, "vista": 0, "secuencia": secuencia+1, "anterior": anterior, "solicitud": peticion})
        viejos = [self.lab.firmas[i] for i in (1, 2, 3)]
        papeleta = origen.pbft.papeleta(propuesta)
        certificado = {"propuesta": propuesta,
                       "prepares": [f.firmar("PREPARE", papeleta) for f in viejos],
                       "commits": [f.firmar("COMMIT", papeleta) for f in viejos]}
        self.assertTrue(origen.pbft.decidido_valido(certificado))  # firmas históricas correctas
        with self.assertRaisesRegex(ValueError, "cerrada"):
            origen.pbft.aplicar(certificado)
        self.assertEqual(origen.db.ultimo()[0], secuencia)
        self.lab.detener(3)
        reabierto = self.lab.arrancar(3)
        self.assertEqual(reabierto.pbft.ids, [1, 2, 3, 4, 5])
        self.assertEqual(reabierto.pbft.epoca, 1)
        esperar(lambda: reabierto.db.ultimo() == origen.db.ultimo())
        from almacen import TABLAS
        self.assertEqual({t: reabierto.db.filas(f"SELECT * FROM {t} ORDER BY id") for t in TABLAS},
                         {t: origen.db.filas(f"SELECT * FROM {t} ORDER BY id") for t in TABLAS})


if __name__ == "__main__":
    unittest.main(verbosity=2)
