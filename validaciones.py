"""Reglas de entrada compartidas por la consola y las operaciones entre nodos."""

import re
from decimal import Decimal


def validar_texto(valor, campo, maximo=80):
    """Exige texto visible, sin saltos de línea ni caracteres de control."""
    if not isinstance(valor, str) or not valor.strip():
        raise ValueError(f"{campo}: el campo no puede quedar vacío.")
    texto = valor.strip()
    if not texto.isprintable():
        raise ValueError(f"{campo}: no uses saltos de línea ni caracteres de control.")
    if len(texto) > maximo:
        raise ValueError(f"{campo}: usa como máximo {maximo} caracteres.")
    return texto


def validar_correo(valor):
    correo = validar_texto(valor, "Correo electrónico", 120).lower()
    if not re.fullmatch(r"[^\s@]+@[^\s@.]+\.[^\s@.]+(?:\.[^\s@.]+)*", correo):
        raise ValueError("Usa un correo válido, ej. ana@correo.com.")
    return correo


def validar_telefono(valor):
    """Acepta entre 7 y 15 dígitos y un '+' inicial opcional para la lada."""
    if not isinstance(valor, str) or not re.fullmatch(r"\+?[0-9]{7,15}", valor.strip()):
        raise ValueError("El teléfono debe tener entre 7 y 15 dígitos; puede empezar con '+'.")
    return valor.strip()


def validar_precio(valor):
    """Rechaza infinitos, exponentes y decimales de más en lugar de redondearlos."""
    texto = str(valor).strip().replace(",", ".")
    if len(texto) > 20 or not re.fullmatch(r"[0-9]+(?:\.[0-9]{1,2})?", texto):
        raise ValueError("El precio debe ser positivo y tener como máximo dos decimales.")
    numero = Decimal(texto)
    if not Decimal("0") < numero <= Decimal("999999999.99"):
        raise ValueError("El precio debe ser mayor que 0 y como máximo 999999999.99.")
    return float(numero)


def validar_series(valores):
    """No omite entradas vacías ni permite repeticiones dentro de una misma alta."""
    if not isinstance(valores, list) or not valores:
        raise ValueError("Indica al menos una serie.")
    series = []
    vistas = set()
    for valor in valores:
        if not isinstance(valor, str) or not valor.strip():
            raise ValueError("Hay una serie vacía. Revisa las comas entre las series.")
        serie = validar_texto(valor, "Serie", 40)
        if any(c.isspace() for c in serie) or "-" in serie:
            raise ValueError("La serie no debe contener espacios ni guiones.")
        if serie in vistas:
            raise ValueError(f"La serie '{serie}' está repetida en esta alta. No se agregó el artículo.")
        vistas.add(serie)
        series.append(serie)
    return series


def validar_entero(valor, campo):
    """Valida IDs y versiones positivos que SQLite pueda representar."""
    if isinstance(valor, bool) or not isinstance(valor, (str, int)):
        raise ValueError(f"{campo}: indica un entero positivo.")
    texto = str(valor).strip()
    if len(texto) > 19 or not re.fullmatch(r"[0-9]+", texto):
        raise ValueError(f"{campo}: indica un entero positivo.")
    numero = int(texto)
    if not 0 < numero <= 9223372036854775807:
        raise ValueError(f"{campo}: indica un entero positivo válido.")
    return numero
