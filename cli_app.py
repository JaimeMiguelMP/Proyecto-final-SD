"""
    Interfaz de consola interactiva y punto de entrada principal de cada sucursal.

    Ejecutar en cada máquina virtual con:
        python3 /home/jaime-mp/proyecto/cli_app.py

    Todas las escrituras pasan por NodoCluster.solicitar_operacion() para validarse
    por consenso (quórum 3/4), mientras que las consultas leen la réplica SQLite local.
"""

import json
import os
import sys
from textwrap import wrap

from cluster import BASE_DIR, CONFIG_FILE, CONSENSO_LOG, NodoCluster
from db_manager import BaseLocal
from init_db import DEFAULT_DB
from logica_inventario import LogicaInventario
from validaciones import (
    validar_correo, validar_entero, validar_precio, validar_series,
    validar_telefono, validar_texto,
)


class Cancelado(Exception):
    """Excepción interna para abortar un formulario y regresar al menú principal."""


# ----------------------------------------------------------------------
# Validadores y utilidades de formato en consola
# ----------------------------------------------------------------------
def leer_texto(etiqueta, actual=None, maximo=80):
    """Solicita un texto no vacío; permite conservar el valor actual con Enter o cancelar."""
    pista = f" [{actual}]" if actual is not None else ""
    while True:
        valor = input(f"{etiqueta}{pista}: ").strip()
        if valor.lower() in ("cancelar", "volver"):
            raise Cancelado()
        if not valor and actual is not None:
            valor = str(actual)
        try:
            return validar_texto(valor, etiqueta, maximo)
        except ValueError as exc:
            print(f"  -> {exc}")


def leer_correo(actual=None):
    """Solicita y valida sintácticamente un correo electrónico."""
    while True:
        valor = leer_texto("Correo electrónico", actual, maximo=120)
        try:
            return validar_correo(valor)
        except ValueError as exc:
            print(f"  -> {exc}")


def leer_telefono(actual=None):
    """Vuelve a pedir el teléfono hasta que sea válido; permite conservarlo o cancelar."""
    while True:
        valor = leer_texto("Teléfono (7 a 15 dígitos, '+' opcional)", actual)
        try:
            return validar_telefono(valor)
        except ValueError as exc:
            print(f"  -> {exc}")


def leer_precio(actual=None):
    """Solicita un importe numérico positivo con hasta dos decimales."""
    while True:
        raw = leer_texto("Precio unitario (ej. 125.50)", actual, maximo=20)
        try:
            return validar_precio(raw)
        except ValueError as exc:
            print(f"  -> {exc}")


def leer_series():
    """Lee una lista de números de serie únicos separados por coma (define la cantidad de unidades)."""
    while True:
        raw = leer_texto("Series separadas por coma (ej. S1,S2,S3,S4)", maximo=12000)
        try:
            return validar_series(raw.split(","))
        except ValueError as exc:
            print(f"  -> {exc}")


def leer_entero(etiqueta):
    """Solicita un ID entero positivo o cancela si se presiona Enter."""
    while True:
        raw = input(f"{etiqueta} (Enter para cancelar): ").strip()
        if not raw or raw.lower() in ("cancelar", "volver"):
            raise Cancelado()
        try:
            return validar_entero(raw, etiqueta)
        except ValueError as exc:
            print(f"  -> {exc}")


def confirmar(mensaje):
    """Pide confirmación explícita [s/N] antes de enviar una escritura al consenso."""
    while True:
        resp = input(f"{mensaje} [s/N]: ").strip().lower()
        if resp in ("s", "si", "sí"):
            return True
        if resp in ("", "n", "no", "cancelar", "volver"):
            return False
        print("  -> Responde 's' para confirmar o 'n' para cancelar.")


def imprimir_tabla(filas, columnas):
    """Imprime una lista de diccionarios como tabla alineada en texto plano."""
    if not filas:
        print("\n  (Sin registros)")
        return
    # Limitar el ancho de cada celda; envolver los textos largos sin perderlos.
    textos = [[" ".join(str(f.get(clave, "")).split()) for clave, _, _ in columnas] for f in filas]
    anchos = []
    for i, (_, titulo, ancho_min) in enumerate(columnas):
        max_dato = max(len(fila[i]) for fila in textos)
        anchos.append(min(32, max(ancho_min, len(titulo), max_dato)))

    encabezado = " | ".join(titulo.ljust(a) for (_, titulo, _), a in zip(columnas, anchos))
    separador = "-+-".join("-" * a for a in anchos)
    print(f"\n{encabezado}")
    print(separador)
    for fila in textos:
        celdas = [wrap(texto, width=ancho) or [""] for texto, ancho in zip(fila, anchos)]
        for linea in range(max(len(celda) for celda in celdas)):
            print(" | ".join(
                (celda[linea] if linea < len(celda) else "").ljust(ancho)
                for celda, ancho in zip(celdas, anchos)
            ))


# ----------------------------------------------------------------------
# Aplicación de consola
# ----------------------------------------------------------------------
def paginar_tabla(filas, columnas, clave_id=None):
    """Muestra ocho registros por página y permite seleccionar un ID en formularios."""
    if not filas:
        imprimir_tabla(filas, columnas)
        return None
    tamano = 8
    paginas = (len(filas) + tamano - 1) // tamano
    pagina = 0
    while True:
        inicio = pagina * tamano
        imprimir_tabla(filas[inicio:inicio + tamano], columnas)
        print(f"Página {pagina + 1}/{paginas} | {len(filas)} registro(s)")
        # Una consulta corta no necesita controles ni una pausa adicional.
        if paginas == 1 and clave_id is None:
            return None
        opciones = []
        if pagina + 1 < paginas:
            opciones.append("s: siguiente")
        if pagina > 0:
            opciones.append("a: anterior")
        if clave_id:
            opciones.append("ID: seleccionar")
        opciones.append("Enter: cancelar" if clave_id else "Enter: terminar listado")
        respuesta = input(" | ".join(opciones) + "\nOpción: ").strip().lower()
        if respuesta in ("", "cancelar", "volver"):
            return None
        if respuesta == "s" and pagina + 1 < paginas:
            pagina += 1
        elif respuesta == "a" and pagina > 0:
            pagina -= 1
        elif clave_id:
            try:
                seleccionado = validar_entero(respuesta, "ID")
            except ValueError:
                print("  -> Escribe un ID válido o usa los controles mostrados.")
                continue
            fila = next((f for f in filas if f[clave_id] == seleccionado), None)
            if fila is not None:
                return fila
            print("  -> Ese ID no pertenece a este listado.")
        else:
            print("  -> Usa los controles mostrados para esta página.")


class AplicacionCLI:
    """Controla los menús, formularios y vistas de la sucursal en consola."""

    def __init__(self, nodo, logica):
        self.nodo = nodo
        self.logica = logica

    def encabezado(self):
        """Muestra el estado vigente del nodo, rol, maestro actual, quórum y nodos caídos."""
        # Se consulta SQLite (estado consensuado) para que incluso los esclavos muestren los nodos caidos.
        caidos = sorted(self.logica.obtener_nodos_caidos())
        caidos_txt = ", ".join(f"N{n}" for n in caidos) if caidos else "Ninguno"
        rol = "MAESTRO" if self.nodo.soy_maestro else "SUCURSAL"
        print("\n" + "=" * 72)
        print(
            f" SISTEMA DE INVENTARIO DISTRIBUIDO | Nodo {self.nodo.mi_id} ({self.nodo.mi_alias}) [{rol}]"
        )
        print(
            f" Maestro actual: Nodo {self.nodo.maestro_id} | Quórum: {self.nodo.quorum}/{len(self.nodo.directorio)} | Caídos: {caidos_txt}"
        )
        print("=" * 72)

    def mostrar_sucursales(self):
        """Despliega capacidad, ocupación, espacio libre y estado de las 4 sucursales."""
        filas = self.logica.listar_sucursales()
        paginar_tabla(
            filas,
            [
                ("id_sucursal", "ID", 3),
                ("alias", "Sucursal", 8),
                ("ip", "IP", 13),
                ("capacidad_max", "Capacidad", 9),
                ("ocupados", "Ocupados", 8),
                ("libres", "Libres", 6),
                ("estado", "Estado", 6),
            ],
        )

    def mostrar_resumen_productos(self, solo_sucursal=None):
        """Muestra la tabla agregada de cantidad disponible, vendida y total por producto."""
        filas = self.logica.listar_resumen_productos(solo_sucursal)
        for f in filas:
            f["precio_fmt"] = f"${f['precio']:,.2f}"
        titulo = (
            f"--- CANTIDAD POR PRODUCTO (Sucursal {solo_sucursal}) ---"
            if solo_sucursal is not None
            else "--- CANTIDAD POR PRODUCTO (GLOBAL) ---"
        )
        print(f"\n{titulo}")
        paginar_tabla(
            filas,
            [
                ("id_articulo", "ID Art.", 7),
                ("nombre", "Producto", 18),
                ("categoria", "Categoría", 11),
                ("precio_fmt", "Precio", 10),
                ("disponibles", "Disponibles", 11),
                ("vendidas", "Vendidas", 8),
                ("total", "Total", 5),
            ],
        )

    def mostrar_inventario(self, solo_sucursal=None, seleccionar=False):
        """Muestra el detalle de cada unidad disponible, su sucursal original/actual y versión."""
        filas = self.logica.listar_inventario(solo_sucursal)
        if seleccionar:
            filas = [f for f in filas if f["estado_sucursal"] == "ACTIVA"]
            if not filas:
                print("\n  -> No hay unidades en sucursales activas para vender.")
                return None
            print("\n--- SELECCIONAR UNIDAD ---")
        for f in filas:
            f["precio_fmt"] = f"${f['precio']:,.2f}"
        elegida = paginar_tabla(
            filas,
            [
                ("id_unidad", "ID Unidad", 9),
                ("nombre", "Artículo", 16),
                ("categoria", "Categoría", 11),
                ("serie", "Serie", 6),
                ("precio_fmt", "Precio", 10),
                ("id_sucursal_origen", "S. Original", 17),
                ("id_sucursal_actual", "S. Actual", 15),
                ("estado_sucursal", "Estado Sucursal", 15),
                ("version", "Versión", 7),
            ],
            clave_id="id_unidad" if seleccionar else None,
        )
        return elegida if seleccionar else filas

    def mostrar_clientes(self, seleccionar=False):
        """Despliega la tabla de clientes con su versión de control optimista."""
        filas = self.logica.listar_clientes()
        if seleccionar:
            if not filas:
                print("\n  -> No hay clientes. Registra uno antes de continuar.")
                return None
            print("\n--- SELECCIONAR CLIENTE ---")
        elegido = paginar_tabla(
            filas,
            [
                ("id_cliente", "ID", 3),
                ("nombre", "Nombre", 18),
                ("correo", "Correo", 20),
                ("telefono", "Teléfono", 10),
                ("direccion", "Dirección", 18),
                ("version", "Ver", 3),
            ],
            clave_id="id_cliente" if seleccionar else None,
        )
        return elegido if seleccionar else filas

    def mostrar_ventas(self):
        """Despliega las ventas confirmadas junto con su código de guía y fecha."""
        filas = self.logica.listar_ventas()
        for f in filas:
            f["precio_fmt"] = f"${f['precio']:,.2f}"
        paginar_tabla(
            filas,
            [
                ("id_venta", "Venta", 5),
                ("codigo_guia", "Guía de envío", 18),
                ("articulo_nombre", "Artículo", 15),
                ("precio_fmt", "Precio", 10),
                ("cliente_nombre", "Cliente", 15),
                ("fecha_venta", "Fecha", 19),
            ],
        )

    # ------------------------------------------------------------------
    # Operaciones de escritura (vía consenso 3/4)
    # ------------------------------------------------------------------
    def op_agregar_articulo(self):
        """Captura un producto y su lista de series para darlo de alta por consenso."""
        print("\n--- AGREGAR ARTÍCULO Y UNIDADES (escribe 'cancelar' para volver) ---")
        nombre = leer_texto("Nombre del artículo")
        categoria = leer_texto("Categoría", maximo=60)
        precio = leer_precio()
        series = leer_series()

        print(f"\nSe registrarán {len(series)} unidad(es) de '{nombre}' (${precio:,.2f})")
        if not confirmar("¿Confirmar alta del producto?"):
            raise Cancelado()

        ok, detalle, res = self.nodo.solicitar_operacion(
            "AGREGAR_ARTICULO",
            {"nombre": nombre, "categoria": categoria, "precio": precio, "series": series},
        )
        if ok:
            print(f"\n[OK] {detalle}")
            print(f"  ID Artículo: {res['id_articulo']} | Asignación por sucursal: {res['sucursales']}")
        else:
            print(f"\n{'[PENDIENTE]' if res is not None else '[ERROR]'} {detalle}")

    def op_actualizar_articulo(self):
        """Selecciona un producto, muestra los cambios y envía su versión al consenso."""
        print("\n--- ACTUALIZAR PRODUCTO ---")
        articulos = self.logica.listar_articulos()
        for articulo in articulos:
            articulo["precio_fmt"] = f"${articulo['precio']:,.2f}"
        actual = paginar_tabla(articulos, [
            ("id_articulo", "ID", 3), ("nombre", "Producto", 18),
            ("categoria", "Categoría", 11), ("precio_fmt", "Precio", 10),
            ("version", "Ver", 3),
        ], clave_id="id_articulo")
        if actual is None:
            return
        print("Presiona Enter para conservar el valor actual o escribe 'cancelar'.")
        datos = {
            "id_articulo": actual["id_articulo"], "version_esperada": actual["version"],
            "nombre": leer_texto("Nombre", actual["nombre"]),
            "categoria": leer_texto("Categoría", actual["categoria"], maximo=60),
            "precio": leer_precio(actual["precio"]),
        }
        cambios = [campo for campo in ("nombre", "categoria", "precio") if datos[campo] != actual[campo]]
        if not cambios:
            print("  -> No se hicieron cambios.")
            return
        print("\nCambios a confirmar:")
        for campo in cambios:
            print(f"  {campo}: {actual[campo]} -> {datos[campo]}")
        if not confirmar("¿Confirmar actualización?"):
            raise Cancelado()
        ok, detalle, res = self.nodo.solicitar_operacion("ACTUALIZAR_ARTICULO", datos)
        if ok:
            print(f"\n[OK] Producto {res['id_articulo']} actualizado a versión {res['version']}.")
        else:
            print(f"\n{'[PENDIENTE]' if res is not None else '[ERROR]'} {detalle}")
    def op_agregar_unidades(self):
        """Agrega nuevas unidades por serie a un producto existente (incluidos agotados)."""
        print("\n--- AGREGAR STOCK A UN PRODUCTO ---")
        articulos = self.logica.listar_articulos()
        for articulo in articulos:
            articulo["precio_fmt"] = f"${articulo['precio']:,.2f}"
        actual = paginar_tabla(articulos, [
            ("id_articulo", "ID", 3), ("nombre", "Producto", 18),
            ("categoria", "Categoría", 11), ("precio_fmt", "Precio", 10),
            ("version", "Ver", 3),
        ], clave_id="id_articulo")
        if actual is None:
            return

        series = leer_series()
        print(f"\nProducto: {actual['nombre']} | Unidades a agregar: {len(series)}")
        if not confirmar(f"¿Agregar {len(series)} unidad(es) a {actual['nombre']}?"):
            raise Cancelado()

        ok, detalle, res = self.nodo.solicitar_operacion(
            "AGREGAR_UNIDADES",
            {
                "id_articulo": actual["id_articulo"],
                "version_esperada": actual["version"],
                "series": series,
            },
        )
        if ok:
            print(f"\n[OK] Stock agregado a {res['nombre']} (v{res['version']}).")
            print(f"  Asignación por sucursal: {res['sucursales']}")
        else:
            print(f"\n{'[PENDIENTE]' if res is not None else '[ERROR]'} {detalle}")

    def op_eliminar_articulo(self):
        """Desactiva un producto del catálogo y retira sus unidades disponibles."""
        print("\n--- ELIMINAR PRODUCTO ---")
        articulos = self.logica.listar_articulos()
        for articulo in articulos:
            articulo["precio_fmt"] = f"${articulo['precio']:,.2f}"
        actual = paginar_tabla(articulos, [
            ("id_articulo", "ID", 3), ("nombre", "Producto", 18),
            ("categoria", "Categoría", 11), ("precio_fmt", "Precio", 10),
            ("version", "Ver", 3),
        ], clave_id="id_articulo")
        if actual is None:
            return

        print(f"\nProducto seleccionado: {actual['nombre']} (ID {actual['id_articulo']})")
        print("Se retirarán sus unidades disponibles y se conservará el historial de ventas.")
        if not confirmar(f"¿Eliminar {actual['nombre']} del catálogo?"):
            raise Cancelado()

        ok, detalle, res = self.nodo.solicitar_operacion(
            "ELIMINAR_ARTICULO",
            {
                "id_articulo": actual["id_articulo"],
                "version_esperada": actual["version"],
            },
        )
        if ok:
            print(
                f"\n[OK] Producto '{res['nombre']}' eliminado del catálogo "
                f"(unidades retiradas: {res['unidades_retiradas']}, "
                f"ventas conservadas: {res['ventas_conservadas']})."
            )
        else:
            print(f"\n{'[PENDIENTE]' if res is not None else '[ERROR]'} {detalle}")

    def op_crear_cliente(self):
        """Registra un nuevo cliente en las 4 réplicas."""
        print("\n--- REGISTRAR CLIENTE (escribe 'cancelar' para volver) ---")
        datos = {
            "nombre": leer_texto("Nombre completo"),
            "correo": leer_correo(),
            "telefono": leer_telefono(),
            "direccion": leer_texto("Dirección de envío", maximo=200),
        }
        ok, detalle, res = self.nodo.solicitar_operacion("CREAR_CLIENTE", datos)
        if ok:
            print(f"\n[OK] Cliente registrado con ID {res['id_cliente']} (v{res['version']}).")
        else:
            print(f"\n{'[PENDIENTE]' if res is not None else '[ERROR]'} {detalle}")

    def op_actualizar_cliente(self):
        """Edita los datos de un cliente enviando su version_esperada para bloqueo optimista."""
        print("\n--- ACTUALIZAR CLIENTE ---")
        actual = self.mostrar_clientes(seleccionar=True)
        if actual is None:
            return
        cid = actual["id_cliente"]

        print("Presiona Enter para conservar el valor actual o escribe 'cancelar'.")
        datos = {
            "id_cliente": cid,
            "version_esperada": actual["version"],
            "nombre": leer_texto("Nombre", actual["nombre"]),
            "correo": leer_correo(actual["correo"]),
            "telefono": leer_telefono(actual["telefono"]),
            "direccion": leer_texto("Dirección", actual["direccion"], maximo=200),
        }
        ok, detalle, res = self.nodo.solicitar_operacion("ACTUALIZAR_CLIENTE", datos)
        if ok:
            print(f"\n[OK] Cliente {res['id_cliente']} actualizado a versión {res['version']}.")
        else:
            print(f"\n{'[PENDIENTE]' if res is not None else '[ERROR]'} {detalle}")

    def op_comprar_unidad(self):
        """Flujo guiado de compra con resumen previo, bloqueo optimista y despliegue de guía."""
        print("\n--- COMPRAR UNIDAD ---")
        unidad = self.mostrar_inventario(seleccionar=True)
        if unidad is None:
            return
        cliente = self.mostrar_clientes(seleccionar=True)
        if cliente is None:
            return

        print("\n--- RESUMEN DE COMPRA ---")
        print(f"  Artículo : {unidad['nombre']} (Serie: {unidad['serie']})")
        print(f"  Sucursal : Nodo {unidad['id_sucursal_actual']} (Origen: Nodo {unidad['id_sucursal_origen']})")
        print(f"  Precio   : ${unidad['precio']:,.2f}")
        print(f"  Cliente  : {cliente['nombre']} (ID {cliente['id_cliente']})")
        print(f"  Envío a  : {cliente['direccion']}")
        if not confirmar("¿Confirmar venta?"):
            raise Cancelado()

        ok, detalle, res = self.nodo.solicitar_operacion(
            "COMPRAR_UNIDAD",
            {
                "id_unidad": unidad["id_unidad"],
                "id_cliente": cliente["id_cliente"],
                "version_esperada": unidad["version"],
                "version_cliente_esperada": cliente["version"],
            },
        )
        if ok:
            print("\n" + "*" * 50)
            print(" VENTA CONFIRMADA")
            print(f" ID Venta     : {res['id_venta']}")
            print(f" ID Unidad    : {res['id_unidad']}")
            print(f" Código Guía  : {res['codigo_guia']}")
            print("*" * 50)
        else:
            print(f"\n{'[PENDIENTE]' if res is not None else '[RECHAZADA]'} {detalle}")

    def ver_log_consenso(self):
        """Muestra las últimas 15 entradas registradas en consenso.log."""
        if not os.path.exists(self.nodo.log_file):
            print("\n  (Todavía no existe consenso.log)")
            return
        with open(self.nodo.log_file, "r", encoding="utf-8") as f:
            lineas = f.readlines()[-15:]
        print("\n--- ÚLTIMAS 15 LÍNEAS DE consenso.log ---")
        for linea in lineas:
            print(" ", linea.rstrip())

    # ------------------------------------------------------------------
    # Bucle principal de menú
    # ------------------------------------------------------------------
    def ejecutar(self):
        """Ciclo interactivo principal; Enter vacío refresca el encabezado con el estado actual."""
        while True:
            self.encabezado()
            print(" 1. Comprar una unidad")
            print(" 2. Consultar inventario disponible")
            print(" 3. Agregar artículo y unidades")
            print(" 4. Ver estado y capacidad de sucursales")
            print(" 5. Consultar clientes")
            print(" 6. Registrar cliente")
            print(" 7. Actualizar cliente")
            print(" 8. Consultar ventas y guías de envío")
            print(" 9. Probar consenso rápido (PRUEBA_PING)")
            print("10. Ver últimas líneas de consenso.log")
            print("11. Actualizar producto (nombre, categoría y precio)")
            print("12. Agregar stock (unidades) a un producto")
            print("13. Eliminar producto del catálogo")
            print(" 0. Salir (detener este nodo)")

            try:
                opcion = input(f"\n[{self.nodo.mi_alias}] Elige una opción (Enter para refrescar): ").strip()
                if not opcion:
                    continue
                if opcion == "0" or opcion.lower() == "salir":
                    break
                elif opcion == "1":
                    self.op_comprar_unidad()
                elif opcion == "2":
                    filtro = input("Filtrar por ID de sucursal (Enter para global): ").strip()
                    if not filtro:
                        sid = None
                    elif filtro.isdigit() and int(filtro) in self.nodo.directorio:
                        sid = int(filtro)
                        if sid in self.logica.obtener_nodos_caidos():
                            print(
                                f"\n[!] Aviso: La sucursal {sid} está CAÍDA "
                                "(sus unidades disponibles fueron redistribuidas)."
                            )
                    else:
                        validos = ", ".join(str(k) for k in sorted(self.nodo.directorio))
                        print(f"  -> Entrada inválida. Indica un solo ID ({validos}) o presiona Enter para global.")
                        continue
                    self.mostrar_resumen_productos(sid)
                    print("\n--- DETALLE DE UNIDADES DISPONIBLES ---")
                    self.mostrar_inventario(sid)
                elif opcion == "3":
                    self.op_agregar_articulo()
                elif opcion == "4":
                    self.mostrar_sucursales()
                elif opcion == "5":
                    self.mostrar_clientes()
                elif opcion == "6":
                    self.op_crear_cliente()
                elif opcion == "7":
                    self.op_actualizar_cliente()
                elif opcion == "8":
                    self.mostrar_ventas()
                elif opcion == "9":
                    ok, msg, _ = self.nodo.solicitar_operacion("PRUEBA_PING", {"nota": "demo"})
                    print(f"\nResultado consenso -> {ok}: {msg}")
                elif opcion == "10":
                    self.ver_log_consenso()
                elif opcion == "11":
                    self.op_actualizar_articulo()
                elif opcion == "12":
                    self.op_agregar_unidades()
                elif opcion == "13":
                    self.op_eliminar_articulo()
                else:
                    print("  -> Opción no reconocida.")
            except Cancelado:
                print("  -> Operación cancelada.")
            except (KeyboardInterrupt, EOFError):
                break
            except Exception as exc:
                print(f"\n[ERROR] No se pudo completar la acción: {exc}")


def main():
    """Inicializa la base local, conecta los callbacks de negocio y arranca el nodo y su consola."""
    with open(CONFIG_FILE, "r", encoding="utf-8") as f:
        directorio = {int(k): v for k, v in json.load(f).items()}

    base = BaseLocal(DEFAULT_DB, directorio)
    logica = LogicaInventario(base)
    nodo = NodoCluster(config_file=CONFIG_FILE, log_file=CONSENSO_LOG, callbacks=logica.callbacks())
    logica.conectar_nodo(nodo)

    nodo.iniciar()
    try:
        AplicacionCLI(nodo, logica).ejecutar()
    finally:
        nodo.detener_nodo()
        print("\n[*] Nodo detenido correctamente.")


if __name__ == "__main__":
    main()
