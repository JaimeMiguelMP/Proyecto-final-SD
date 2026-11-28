"""Validaciones compartidas por formularios y operaciones del formato 2."""
import re
from decimal import Decimal, InvalidOperation

FORMATO_ACTUAL = 3
ESCRITURAS = {"CREAR_CLIENTE", "ACTUALIZAR_CLIENTE", "AGREGAR_ARTICULO",
              "ACTUALIZAR_ARTICULO", "COMPRAR"}


def texto(valor, etiqueta="Dato", maximo=100):
    if not isinstance(valor, str) or not valor.strip():
        raise ValueError(f"{etiqueta}: no puede quedar vacío")
    valor = valor.strip()
    if len(valor) > maximo or any(not c.isprintable() for c in valor):
        raise ValueError(f"{etiqueta}: máximo {maximo} caracteres, sin saltos de línea")
    return valor


def entero(valor, etiqueta="ID"):
    if isinstance(valor, bool) or not re.fullmatch(r"[0-9]{1,18}", str(valor).strip()):
        raise ValueError(f"{etiqueta}: escribe un entero positivo")
    numero = int(valor)
    if numero <= 0:
        raise ValueError(f"{etiqueta}: debe ser mayor que cero")
    return numero


def correo(valor):
    valor = texto(valor, "Correo", 254).lower()
    if not re.fullmatch(r"[^\s@]+@[^\s@.]+(?:\.[^\s@.]+)+", valor) or ".." in valor:
        raise ValueError("Correo: usa un formato como ana@ejemplo.com")
    return valor


def telefono(valor):
    valor = texto(valor, "Teléfono", 32)
    if not re.fullmatch(r"\+?[0-9() .-]+", valor) or not 7 <= len(re.sub(r"\D", "", valor)) <= 15:
        raise ValueError("Teléfono: entre 7 y 15 dígitos; puede incluir +, espacios o guiones")
    return valor


def precio(valor):
    valor = str(valor).strip().replace(",", ".")
    if not re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,2})?", valor):
        raise ValueError("Precio: usa un importe como 125.50, sin separadores de miles")
    try:
        numero = Decimal(valor)
        if not numero.is_finite() or numero <= 0:
            raise ValueError("Precio: debe ser mayor que cero")
        return f"{numero:.2f}"
    except InvalidOperation as error:
        raise ValueError("Precio inválido") from error


def series(valor):
    elementos = valor.split(",") if isinstance(valor, str) else valor
    if not isinstance(elementos, list) or not 1 <= len(elementos) <= 1000:
        raise ValueError("Series: indica entre 1 y 1000, separadas por comas")
    resultado = [texto(s, "Serie", 64) for s in elementos]
    if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", s) for s in resultado):
        raise ValueError("Series: usa letras, números, punto, guion o guion bajo; sin espacios")
    if len(resultado) != len(set(resultado)):
        raise ValueError("Series: hay valores repetidos en la lista")
    return resultado


def validar_operacion(operacion, datos):
    if not isinstance(datos, dict):
        raise ValueError("La operación necesita sus datos")
    resultado = dict(datos)
    if operacion in ("CREAR_CLIENTE", "ACTUALIZAR_CLIENTE"):
        resultado.update(nombre=texto(datos.get("nombre"), "Nombre", 80),
                         correo=correo(datos.get("correo")), telefono=telefono(datos.get("telefono")),
                         direccion=texto(datos.get("direccion"), "Dirección", 200))
        if operacion == "ACTUALIZAR_CLIENTE":
            resultado.update(cliente=entero(datos.get("cliente"), "Cliente"),
                             version=entero(datos.get("version"), "Versión"))
    elif operacion in ("AGREGAR_ARTICULO", "ACTUALIZAR_ARTICULO"):
        resultado.update(nombre=texto(datos.get("nombre"), "Nombre", 80),
                         categoria=texto(datos.get("categoria"), "Categoría", 50),
                         precio=precio(datos.get("precio")))
        if operacion == "AGREGAR_ARTICULO":
            resultado["series"] = series(datos.get("series"))
        else:
            resultado.update(articulo=entero(datos.get("articulo"), "Artículo"),
                             version=entero(datos.get("version"), "Versión del artículo"))
    elif operacion == "COMPRAR":
        resultado.update(unidad=entero(datos.get("unidad"), "Unidad"),
                         cliente=entero(datos.get("cliente"), "Cliente"))
        for campo in ("version", "version_cliente", "version_articulo"):
            if campo in datos:
                resultado[campo] = entero(datos[campo], "Versión")
            elif datos.get("_formato") == FORMATO_ACTUAL:
                raise ValueError("Revisa el artículo y el cliente antes de confirmar la compra")
    elif operacion not in ("INVENTARIO", "CLIENTES", "GUIAS", "SUCURSALES", "ARTICULOS"):
        raise ValueError("Operación desconocida")
    return resultado
