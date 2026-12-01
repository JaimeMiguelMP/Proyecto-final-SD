"""
    Gestión atómica de ventas, exclusión mutua por bloqueo optimista y generación de guías.
    Cada venta se registra con un código de guía único en el formato:
        IDARTICULO-SERIE-SUCURSAL-IDCLIENTE
"""

from validaciones import validar_entero
from redistribucion import redistribuir_pendientes


def comprar_unidad(db, datos, fecha):
    """Marca una unidad como VENDIDO y genera su guía de envío en la misma transacción.

    Aplica exclusión mutua mediante actualización condicional sobre estado='DISPONIBLE',
    version=version_esperada y sucursal ACTIVA. Si dos sucursales intentan comprar la
    misma unidad a la vez, la segunda falla al encontrar rowcount == 0.
    """
    unidad = validar_entero(datos.get("id_unidad"), "ID de la unidad")
    cliente = validar_entero(datos.get("id_cliente"), "ID del cliente")
    version = validar_entero(datos.get("version_esperada"), "Versión de la unidad")
    version_cliente = validar_entero(
        datos.get("version_cliente_esperada"), "Versión del cliente del resumen",
    )
    comprador = db.execute("SELECT version FROM cliente WHERE id_cliente = ?", (cliente,)).fetchone()
    if comprador is None:
        raise ValueError("El cliente no existe.")
    if comprador["version"] != version_cliente:
        raise ValueError(
            "Los datos del cliente cambiaron después de consultar el resumen. "
            "Vuelve a iniciar la compra y revisa la dirección de envío."
        )
    fila = db.execute("""
        SELECT u.id_articulo, u.serie, u.id_sucursal_actual, u.version,
               a.nombre AS articulo_nombre, a.precio
        FROM unidad u JOIN articulo a ON a.id_articulo = u.id_articulo
        WHERE u.id_unidad = ?
    """, (unidad,)).fetchone()
    if fila is None:
        raise ValueError("La unidad no existe")
    actualizado = db.execute("""
        UPDATE unidad SET estado = 'VENDIDO', version = version + 1
        WHERE id_unidad = ? AND estado = 'DISPONIBLE' AND version = ?
          AND id_sucursal_actual IN (SELECT id_sucursal FROM sucursal WHERE estado = 'ACTIVA')
    """, (unidad, version))
    if actualizado.rowcount != 1:
        raise ValueError(
            "La unidad ya no está disponible o cambió de versión. "
            "Vuelve a consultar el inventario y revisar el precio."
        )
    resultado = registrar_venta(db, fila, unidad, cliente, fecha)
    redistribuir_pendientes(db)  # Aprovechar el lugar liberado si había unidades en sucursales caídas.
    return resultado


def registrar_venta(db, fila, unidad, cliente, fecha):
    """Inserta la venta y construye la guía con formato IDARTICULO-SERIE-SUCURSAL-IDCLIENTE."""
    guia = f'{fila["id_articulo"]}-{fila["serie"]}-{fila["id_sucursal_actual"]}-{cliente}'
    venta = db.execute("""
        INSERT INTO venta (id_cliente, id_unidad, codigo_guia, fecha_venta, articulo_nombre, precio_unitario)
        VALUES (?, ?, ?, ?, ?, ?)
    """, (cliente, unidad, guia, fecha, fila["articulo_nombre"], fila["precio"])).lastrowid
    return {"id_venta": venta, "id_unidad": unidad, "codigo_guia": guia}
