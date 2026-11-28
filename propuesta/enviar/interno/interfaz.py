"""Consola breve por tareas. Sin dependencias gráficas ni cambios directos a la BD."""
import json
import os
import queue
import select
import shutil
import sys
import textwrap
from datetime import datetime
from decimal import Decimal
from difflib import get_close_matches
from contextlib import nullcontext

import validacion as v

AYUDA = {
    "comprar": "Vende una unidad de cualquier sucursal a un cliente registrado. Muestra el resumen y pide confirmación.",
    "guias": "Consulta ventas y guías guardadas. Selecciona una venta para ver sus detalles.",
    "clientes": "Consulta la lista compartida de clientes y sus datos de contacto.",
    "crear": "Registra nombre, correo, teléfono y dirección de un cliente. El correo debe ser único.",
    "editar": "Selecciona un cliente y actualiza sus datos. Enter conserva un campo; se comprueba su versión automáticamente.",
    "inventario": "Consulta unidades disponibles, precio y sucursal. Las unidades pendientes de reasignación se identifican.",
    "agregar": "Registra un artículo y una serie única por unidad. Se reparte automáticamente según el espacio disponible.",
    "productos": "Consulta productos, precios y unidades disponibles, incluidos los productos agotados.",
    "editar_producto": "Actualiza nombre, categoría o precio de un producto. Enter conserva un campo; las ventas anteriores mantienen su comprobante.",
    "sucursales": "Consulta capacidad, ocupación y estado de las sucursales, sin direcciones IP.",
    "estado": "Muestra coordinador, vista, secuencia aplicada y modo de prueba de esta sucursal.",
    "pruebas": "Simula una falla en este nodo. Usa sólo un nodo defectuoso a la vez y vuelve a normal al terminar.",
    "reintentar": "Consulta o completa la última solicitud con su mismo ID. Una compra pendiente no se registra dos veces.",
    "ayuda": "Escribe ayuda comprar, ayuda agregar, etc., o elige un apartado por su número.",
    "volver": "Regresa al menú principal. También puedes escribir menu, inicio o 0 en un submenú.",
    "salir": "Detiene esta sucursal conservando los datos. Los demás nodos detectarán su desconexión.",
}
MENUS = {
    "inicio": ("MENÚ PRINCIPAL", [("ventas", "Ventas y envíos"), ("contactos", "Clientes"),
                                  ("existencias", "Inventario"), ("sistema", "Estado y pruebas")]),
    "ventas": ("VENTAS Y ENVÍOS", [("comprar", "Comprar una unidad"), ("guias", "Consultar guías")]),
    "contactos": ("CLIENTES", [("clientes", "Consultar clientes"), ("crear", "Registrar cliente"), ("editar", "Actualizar cliente")]),
    "existencias": ("INVENTARIO", [("inventario", "Consultar unidades"), ("agregar", "Agregar artículos"),
                                  ("sucursales", "Consultar espacio por sucursal"),
                                  ("productos", "Consultar productos"), ("editar_producto", "Editar producto")]),
    "sistema": ("ESTADO Y PRUEBAS", [("estado", "Estado del clúster"), ("pruebas", "Simular falla"),
                                  ("reintentar", "Resolver solicitud pendiente")]),
}
FALLOS = {
    "normal": "Funcionamiento normal.",
    "omitir": "Responde al monitoreo pero deja de participar en el consenso.",
    "alterar": "Si es coordinador, altera una solicitud y las réplicas deben rechazarla.",
    "equivocar": "Envía votos contradictorios a otras réplicas.",
    "mentir": "Devuelve una respuesta falsa; el cliente comprueba respuestas coincidentes.",
}
INVENTARIO = [("unidad", "Unidad", 6), ("nombre", "Artículo", 21), ("serie", "Serie", 13),
              ("sucursal", "Suc.", 4), ("importe", "Precio", 12), ("situacion", "Estado", 10)]
CLIENTES = [("id", "ID", 5), ("nombre", "Nombre", 23), ("correo", "Correo", 27), ("telefono", "Teléfono", 16)]
PRODUCTOS = [("id", "ID", 5), ("nombre", "Producto", 23), ("categoria", "Categoría", 17),
             ("importe", "Precio", 12), ("disponibles", "Disponibles", 11)]


class Cancelado(Exception):
    pass


def dinero(centavos):
    return f"${Decimal(int(centavos))/100:,.2f}"


def fecha(texto):
    try:
        return datetime.fromisoformat(texto).astimezone().strftime("%d/%m/%Y %H:%M")
    except (TypeError, ValueError):
        return str(texto)


class Consola:
    def __init__(self, nodo):
        self.nodo, self.menu = nodo, "inicio"
        self.ancho = max(55, min(100, shutil.get_terminal_size((80, 24)).columns))
        self.por_pagina = max(3, min(8, shutil.get_terminal_size((80, 24)).lines-15))
        self._encabezado = None
        self.aviso = None

    def encabezado(self):
        n = self.nodo
        with getattr(n.pbft, "lock", nullcontext()):
            coordinador = ("Elección en curso" if n.pbft.estado["cambiando"]
                           else f"Coordinador N{n.pbft.coordinador()}")
            texto = f"INVENTARIO Y LOGÍSTICA | Sucursal {n.id} | {coordinador}"
        ancho = min(self.ancho, shutil.get_terminal_size((80, 24)).columns)-1
        return texto[:max(1, ancho)]

    def actualizar_encabezado(self):
        """Actualizar sólo la primera fila; conservar formulario, cursor y entrada."""
        if self._encabezado is None or not sys.stdout.isatty():
            return
        nuevo = self.encabezado()
        if nuevo != self._encabezado:
            # Guardar cursor, ir a cabecera, limpiar esa fila y restaurar cursor.
            print("\0337\033[1;1H\033[2K"+nuevo+"\0338", end="", flush=True)
            self._encabezado = nuevo

    def entrada(self, mensaje):
        """En Debian, esperar entrada sin congelar el estado mostrado arriba.

        El terminal conserva su edición y eco normales. Leer una línea canónica
        directamente evita perder líneas pegadas por mezclar select con buffers
        de input/readline. Las tuberías y otras plataformas mantienen input().
        """
        if os.name != "posix" or not sys.stdin.isatty() or not sys.stdout.isatty():
            return input(mensaje)
        import termios
        fd = sys.stdin.fileno()
        if not termios.tcgetattr(fd)[3] & termios.ICANON:
            return input(mensaje)
        print(mensaje, end="", flush=True)
        while True:
            self.actualizar_encabezado()
            disponibles, _, _ = select.select([sys.stdin], [], [], 0.2)
            if disponibles:
                linea = os.read(fd, 4096)
                if not linea:
                    raise EOFError
                return linea.decode(sys.stdin.encoding or "utf-8", errors="replace").rstrip("\r\n")

    def linea(self, texto=""):
        for parte in str(texto).splitlines() or [""]:
            parte = "".join(c if c.isprintable() else " " for c in parte)
            print(textwrap.fill(parte, self.ancho, replace_whitespace=False) if parte else "")

    def pantalla(self, titulo):
        if sys.stdout.isatty():
            print("\033[2J\033[H", end="", flush=True)
        self._encabezado = self.encabezado()
        self.linea(self._encabezado)
        self.linea("-"*self.ancho)
        self.linea(titulo)
        print()

    def leer(self, etiqueta, validador=None, anterior=None):
        while True:
            pista = " [Enter conserva]" if anterior is not None else ""
            valor = self.entrada(f"{etiqueta}{pista}: ").strip()
            if valor.lower() in ("cancelar", "volver", "menu", "return"):
                raise Cancelado()
            if not valor and anterior is not None:
                valor = str(anterior)
            try:
                return validador(valor) if validador else valor
            except ValueError as error:
                self.linea(f"Dato inválido: {error}")

    def confirmar(self, mensaje="¿Confirmar compra?"):
        while True:
            opcion = self.entrada(f"{mensaje} [s/N]: ").strip().lower()
            if opcion in ("s", "si", "sí"):
                return True
            if opcion in ("", "n", "no", "cancelar", "volver"):
                return False
            self.linea("Responde s para confirmar o n para cancelar.")

    def pausa(self):
        self.entrada("\nEnter para volver... ")

    def consultar(self, operacion):
        self.linea("Consultando al clúster...")
        resultado = self.nodo.operacion(operacion)
        if not resultado["exito"]:
            raise ValueError(resultado.get("detalle", "Consulta rechazada"))
        return resultado["datos"]

    def tabla(self, filas, columnas, pagina=0):
        # Ajustar los campos anchos mantiene la tabla dentro de la terminal.
        anchos = [c[2] for c in columnas]
        while sum(anchos)+2*(len(anchos)-1) > self.ancho:
            i = max(range(len(anchos)), key=lambda k: anchos[k])
            if anchos[i] <= 5:
                break
            anchos[i] -= 1
        def celda(valor, ancho):
            limpio = " ".join(str(valor).split())
            return (limpio if len(limpio) <= ancho else limpio[:ancho-3]+"...").ljust(ancho)
        self.linea("  ".join(celda(c[1], a) for c, a in zip(columnas, anchos)))
        self.linea("  ".join("-"*a for a in anchos))
        for fila in filas[pagina*self.por_pagina:(pagina+1)*self.por_pagina]:
            self.linea("  ".join(celda(fila.get(c[0], ""), a) for c, a in zip(columnas, anchos)))
        total = max(1, (len(filas)+self.por_pagina-1)//self.por_pagina)
        self.linea(f"Página {pagina+1}/{total} | {len(filas)} registros" if total > 1
                   else f"{len(filas)} registros")

    def lista(self, titulo, filas, columnas, clave=None):
        if not filas:
            self.pantalla(titulo)
            self.linea("No hay registros para mostrar.")
            self.pausa()
            return None
        pagina, ultima = 0, (len(filas)-1)//self.por_pagina
        aviso = None
        while True:
            self.pantalla(titulo)
            self.tabla(filas, columnas, pagina)
            if not clave and ultima == 0:
                self.pausa()
                return None
            opciones = []
            if pagina < ultima:
                opciones.append("n: siguiente")
            if pagina > 0:
                opciones.append("p: anterior")
            if clave:
                opciones.append("ID: seleccionar")
            opciones.append("Enter: cancelar" if clave else "Enter: volver")
            self.linea(" | ".join(opciones))
            if aviso:
                self.linea(aviso)
            opcion = self.entrada("Selecciona: " if clave else "Opción: ").strip()
            if opcion.lower() in ("", "0", "volver", "cancelar", "menu", "menú", "return"):
                return None
            aviso = None
            if opcion.lower() in ("n", "siguiente", "p", "anterior"):
                siguiente = opcion.lower() in ("n", "siguiente")
                if siguiente and pagina < ultima:
                    pagina += 1
                elif not siguiente and pagina > 0:
                    pagina -= 1
                else:
                    aviso = "No hay otra página en esa dirección."
                continue
            if clave:
                try:
                    ident = v.entero(opcion)
                    elegida = next((f for f in filas if f[clave] == ident), None)
                    if elegida:
                        return elegida
                    aviso = "Ese ID no está en la lista."
                except ValueError as error:
                    aviso = str(error)
            else:
                aviso = "Elige una de las opciones mostradas."

    def inventario(self, seleccionar=False):
        unidades = self.consultar("INVENTARIO")
        for u in unidades:
            u.update(importe=dinero(u["precio_centavos"]),
                     situacion="Disponible" if u.get("sucursal_activa", 1) else "Pendiente")
        if seleccionar:
            unidades = [u for u in unidades if u.get("sucursal_activa", 1)]
        return self.lista("UNIDADES DISPONIBLES" if seleccionar else "INVENTARIO GENERAL",
                          unidades, INVENTARIO, "unidad" if seleccionar else None)

    def datos_cliente(self, anterior=None):
        datos = {}
        validadores = {"nombre": lambda x: v.texto(x, "Nombre", 80), "correo": v.correo,
                       "telefono": v.telefono, "direccion": lambda x: v.texto(x, "Dirección", 200)}
        for campo, etiqueta in (("nombre", "Nombre"), ("correo", "Correo"),
                                ("telefono", "Teléfono"), ("direccion", "Dirección de envío")):
            datos[campo] = self.leer(etiqueta, validadores[campo], anterior[campo] if anterior else None)
        return datos

    def guardar_cliente(self, editar=False):
        anterior = None
        if editar:
            anterior = self.lista("SELECCIONA EL CLIENTE A EDITAR", self.consultar("CLIENTES"), CLIENTES, "id")
            if not anterior:
                return
            self.pantalla("EDITAR CLIENTE")
            for campo in ("nombre", "correo", "telefono", "direccion"):
                self.linea(f"{campo.capitalize()} actual: {anterior[campo]}")
        self.linea("Escribe cancelar para volver sin guardar.")
        datos = self.datos_cliente(anterior)
        if editar:
            datos.update(cliente=anterior["id"], version=anterior["version"])
        respuesta = self.nodo.operacion("ACTUALIZAR_CLIENTE" if editar else "CREAR_CLIENTE", datos)
        self.resultado("ACTUALIZAR_CLIENTE" if editar else "CREAR_CLIENTE", respuesta)
        self.pausa()

    def datos_articulo(self, anterior=None):
        """El alta y la edición usan los mismos campos y validadores."""
        valores = ({**anterior, "precio": f"{Decimal(anterior['precio_centavos'])/100:.2f}"}
                   if anterior else {})
        return {"nombre": self.leer("Nombre del artículo", lambda x: v.texto(x, "Nombre", 80), valores.get("nombre")),
                "categoria": self.leer("Categoría", lambda x: v.texto(x, "Categoría", 50), valores.get("categoria")),
                "precio": self.leer("Precio por unidad (ej. 125.50)", v.precio, valores.get("precio"))}

    def productos(self, seleccionar=False):
        filas = self.consultar("ARTICULOS")
        for fila in filas:
            fila["importe"] = dinero(fila["precio_centavos"])
        return self.lista("SELECCIONA EL PRODUCTO" if seleccionar else "PRODUCTOS",
                          filas, PRODUCTOS, "id" if seleccionar else None)

    def editar_producto(self):
        anterior = self.productos(seleccionar=True)
        if not anterior:
            return
        self.pantalla("EDITAR PRODUCTO")
        self.linea(f"Actual: {anterior['nombre']} | {anterior['categoria']} | {dinero(anterior['precio_centavos'])}")
        self.linea("Escribe cancelar para volver sin guardar.")
        datos = self.datos_articulo(anterior)
        if (datos["nombre"], datos["categoria"], int(Decimal(datos["precio"])*100)) == (
                anterior["nombre"], anterior["categoria"], anterior["precio_centavos"]):
            self.linea("No hay cambios para guardar.")
            self.pausa()
            return
        self.linea(f"Guardar: {datos['nombre']} | {datos['categoria']} | ${datos['precio']}")
        if not self.confirmar("¿Guardar los cambios del producto?"):
            raise Cancelado()
        datos.update(articulo=anterior["id"], version=anterior["version"])
        self.resultado("ACTUALIZAR_ARTICULO", self.nodo.operacion("ACTUALIZAR_ARTICULO", datos))
        self.pausa()

    def agregar(self):
        self.linea("Escribe cancelar para volver. Cada serie representa una unidad física.")
        datos = self.datos_articulo()
        datos["series"] = self.leer("Series separadas por coma (ej. A1,A2,A3)", v.series)
        self.linea(f"Se agregarán {len(datos['series'])} unidades; reparto automático según espacio libre.")
        if not self.confirmar("¿Agregar estas unidades?"):
            raise Cancelado()
        self.resultado("AGREGAR_ARTICULO", self.nodo.operacion("AGREGAR_ARTICULO", datos))
        self.pausa()

    def comprar(self):
        unidad = self.inventario(seleccionar=True)
        if not unidad:
            return
        cliente = self.lista("SELECCIONA EL CLIENTE", self.consultar("CLIENTES"), CLIENTES, "id")
        if not cliente:
            return
        self.pantalla("RESUMEN ANTES DE COMPRAR")
        self.linea(f"Artículo: {unidad['nombre']} | Unidad {unidad['unidad']}")
        self.linea(f"Serie: {unidad['serie']} | Sucursal de origen: N{unidad['sucursal']}")
        self.linea(f"Cliente: {cliente['nombre']} (ID {cliente['id']})")
        self.linea(f"Dirección de envío: {cliente['direccion']}")
        self.linea(f"Cantidad: 1 | TOTAL: {dinero(unidad['precio_centavos'])}")
        self.linea("Se verificará nuevamente la disponibilidad antes de confirmar la venta.")
        if not self.confirmar():
            raise Cancelado()
        self.linea("Confirmando la venta con el clúster...")
        respuesta = self.nodo.operacion("COMPRAR", {"unidad": unidad["unidad"], "cliente": cliente["id"],
            "version": unidad["version"], "version_cliente": cliente["version"],
            "version_articulo": unidad["version_articulo"]})
        self.resultado("COMPRAR", respuesta)
        self.pausa()

    def comprobante(self, datos, titulo="VENTA CONFIRMADA"):
        self.pantalla(titulo)
        self.linea(f"Venta: {datos.get('venta', '-')} | Fecha: {fecha(datos.get('fecha', ''))}")
        self.linea(f"Artículo: {datos.get('nombre', '-')} | Unidad: {datos['unidad']}")
        self.linea(f"Serie: {datos.get('serie', '-')} | Sucursal de origen: N{datos.get('sucursal', '-')}")
        self.linea(f"Cliente: {datos.get('nombre_cliente', '-')} (ID {datos.get('cliente', '-')})")
        self.linea(f"Envío a: {datos.get('direccion', '-')}")
        if "precio_centavos" in datos:
            self.linea(f"TOTAL: {dinero(datos['precio_centavos'])}")
        print()
        self.linea(f"GUÍA GUARDADA: {datos['guia']}")
        if "disponibles_general" in datos:
            self.linea("La unidad fue descontada del inventario distribuido.")
            self.linea(f"Disponible al confirmar: {datos['disponibles_articulo']} del artículo; "
                       f"{datos['disponibles_general']} unidades en el inventario general.")

    def guias(self):
        columnas = [("venta", "Venta", 6), ("unidad", "Unidad", 6), ("nombre_cliente", "Cliente", 24),
                    ("sucursal", "Suc.", 5), ("cuando", "Fecha", 18)]
        filas = self.consultar("GUIAS")
        for fila in filas:
            fila["cuando"] = fecha(fila["fecha"])
        venta = self.lista("GUÍAS GUARDADAS | Elige una venta para ver la guía completa", filas, columnas, "venta")
        if venta:
            self.comprobante(venta, "DETALLE DE LA GUÍA")
            self.pausa()

    def resultado(self, operacion, respuesta):
        if not respuesta["exito"]:
            raise ValueError(respuesta.get("detalle", "La operación fue rechazada"))
        datos = respuesta["datos"]
        if operacion == "COMPRAR":
            self.comprobante(datos)
        elif operacion in ("CREAR_CLIENTE", "ACTUALIZAR_CLIENTE"):
            self.linea(f"Cliente guardado y confirmado. ID: {datos['cliente']}.")
        elif operacion == "ACTUALIZAR_ARTICULO":
            self.linea(f"Producto {datos['articulo']} actualizado y confirmado por el clúster.")
        elif operacion == "AGREGAR_ARTICULO":
            self.linea(f"Artículo {datos['articulo']} registrado y confirmado.")
            reparto = {}
            for sucursal in datos["asignacion"].values():
                reparto[sucursal] = reparto.get(sucursal, 0)+1
            for sucursal, cantidad in sorted(reparto.items()):
                self.linea(f"Sucursal {sucursal}: {cantidad} unidades asignadas.")
        else:
            self.linea("Solicitud resuelta. Puedes consultar el resultado en su apartado.")

    def pruebas(self):
        self.linea("Se modifica sólo el modo de esta sucursal. Un nodo defectuoso a la vez.")
        for i, (modo, descripcion) in enumerate(FALLOS.items(), 1):
            self.linea(f"{i}. {modo}: {descripcion}")
        while True:
            opcion = self.leer("Modo o número (cancelar para volver)")
            modo = list(FALLOS)[int(opcion)-1] if len(opcion) <= 2 and opcion.isdigit() and 1 <= int(opcion) <= len(FALLOS) else opcion.lower()
            if modo in FALLOS:
                break
            self.linea("Elige uno de los modos mostrados.")
        if not self.confirmar(f"¿Activar {modo} en esta sucursal?"):
            raise Cancelado()
        self.nodo.modo = modo
        self.linea(f"Modo activo: {modo}.")
        self.pausa()

    def accion(self, comando):
        self.pantalla(comando.upper())
        self.linea(AYUDA[comando])
        print()
        if comando in ("crear", "editar", "agregar", "comprar", "editar_producto") and self.nodo.pendiente.exists():
            raise ValueError("Primero resuelve la operación pendiente con reintentar")
        if comando == "comprar":
            self.comprar()
        elif comando == "guias":
            self.guias()
        elif comando == "inventario":
            self.inventario()
        elif comando == "clientes":
            self.lista("CLIENTES", self.consultar("CLIENTES"), CLIENTES)
        elif comando in ("crear", "editar"):
            self.guardar_cliente(comando == "editar")
        elif comando == "agregar":
            self.agregar()
        elif comando == "productos":
            self.productos()
        elif comando == "editar_producto":
            self.editar_producto()
        elif comando == "sucursales":
            filas = self.consultar("SUCURSALES")
            for f in filas:
                f["situacion"] = "Activa" if f["activa"] else "Fuera de línea"
            self.lista("ESPACIO POR SUCURSAL", filas, [("id", "Suc.", 5), ("nombre", "Nombre", 20),
                ("capacidad", "Capacidad", 9), ("ocupadas", "Ocupadas", 8), ("libres", "Libres", 7), ("situacion", "Estado", 14)])
        elif comando == "estado":
            p = self.nodo.pbft
            rol = "Candidato" if p.estado["cambiando"] else "Coordinador"
            self.linea(f"Sucursal: N{self.nodo.id} | {rol}: N{p.coordinador()}")
            etiqueta = "Vista solicitada" if p.estado["cambiando"] else "Vista acordada"
            self.linea(f"{etiqueta}={p.vista} | Secuencia aplicada={self.nodo.db.ultimo()[0]}")
            if p.estado["cambiando"] and hasattr(p, "votos_cambio"):
                self.linea(f"Elección pendiente: {p.votos_cambio()}/{p.quorum} cambios de vista recibidos.")
                visibles = getattr(self.nodo, "visibles", set())
                self.linea(f"Nodos que respondieron al último sondeo: {len(visibles)}.")
            self.linea(f"Modo: {self.nodo.modo} | Quórum requerido: {self.nodo.pbft.quorum}")
            if hasattr(self.nodo.pbft, "epoca"):
                p = self.nodo.pbft
                self.linea(f"Época={p.epoca} | Votantes={len(p.ids)} | Fallas toleradas={p.f}")
            self.pausa()
        elif comando == "pruebas":
            self.pruebas()
        elif comando == "reintentar":
            self.linea("Se conserva el identificador original de la solicitud.")
            if not self.confirmar("¿Consultar o completar la solicitud guardada?"):
                raise Cancelado()
            operacion, respuesta = self.nodo.reintentar()
            self.resultado(operacion, respuesta)
            self.pausa()

    def ejecutar(self):
        while True:
            self.pantalla(MENUS[self.menu][0])
            for i, (comando, etiqueta) in enumerate(MENUS[self.menu][1], 1):
                self.linea(f"{i}. {etiqueta}" + (f" ({comando})" if comando in AYUDA else ""))
            self.linea("0. Detener este nodo (salir)" if self.menu == "inicio" else "0. Volver al menú principal")
            self.linea("Número o comando | ayuda <comando>")
            if self.aviso:
                self.linea(self.aviso)
                self.aviso = None
            if self.nodo.pendiente.exists():
                self.linea("AVISO: hay una operación pendiente; usa reintentar.")
            avisos = []
            while True:
                try:
                    avisos.append(self.nodo.avisos.get_nowait())
                except queue.Empty:
                    break
            for aviso in avisos[-2:]:
                self.linea(aviso)
            entrada = self.entrada(f"N{self.nodo.id}> ").strip().lower()
            if not entrada:
                continue
            if entrada == "salir" or (entrada == "0" and self.menu == "inicio"):
                return
            if entrada in ("0", "volver", "menu", "menú", "inicio", "return", "regresar", "atras", "atrás"):
                self.menu = "inicio"
                continue
            if entrada == "ayuda" or entrada.startswith("ayuda "):
                self.pantalla("AYUDA")
                comando = entrada.partition(" ")[2].strip()
                if comando:
                    self.linea(AYUDA.get(comando, "Comando desconocido. Usa comprar, clientes, inventario, etc."))
                else:
                    self.linea("Ventas: comprar | guias")
                    self.linea("Clientes: clientes | crear | editar")
                    self.linea("Inventario: inventario | productos | agregar | editar_producto | sucursales")
                    self.linea("Sistema: estado | pruebas | reintentar")
                    self.linea("Navegación: volver | salir")
                    self.linea("Para una explicación completa escribe, por ejemplo: ayuda comprar")
                self.pausa()
                continue
            opciones = MENUS[self.menu][1]
            comando = opciones[int(entrada)-1][0] if len(entrada) <= 2 and entrada.isdigit() and 1 <= int(entrada) <= len(opciones) else entrada
            if comando in MENUS:
                self.menu = comando
                continue
            if comando == "fallo":
                comando = "pruebas"
            if comando not in AYUDA or comando in ("ayuda", "volver", "salir"):
                sugerencia = get_close_matches(comando, list(AYUDA), n=1)
                self.linea("Opción no reconocida." + (f" ¿Querías decir {sugerencia[0]}?" if sugerencia else ""))
                self.pausa()
                continue
            try:
                self.accion(comando)
            except Cancelado:
                self.aviso = "Operación cancelada."
            except TimeoutError:
                if self.nodo.pendiente.exists():
                    self.linea("No llegaron suficientes respuestas. La operación quedó pendiente.")
                    self.linea("Usa reintentar; no registres otra compra para sustituirla.")
                else:
                    self.linea("Consulta no completada. Comprueba que tres sucursales puedan comunicarse.")
                self.pausa()
            except (ValueError, OSError) as error:
                self.linea(f"No se confirmó la operación: {error}")
                self.pausa()
