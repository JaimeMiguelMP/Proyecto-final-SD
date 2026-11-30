"""
    Gestión atómica de ventas, exclusión mutua por bloqueo optimista y generación de guías.
    Cada venta se registra con un código de guía único en el formato:
        IDARTICULO-SERIE-SUCURSAL-IDCLIENTE
"""


def comprar_unidad(db, datos, fecha):
    """Marca una unidad como VENDIDO y genera su guía de envío en la misma transacción.

    Aplica exclusión mutua mediante actualización condicional sobre estado='DISPONIBLE',
    version=version_esperada y sucursal ACTIVA. Si dos sucursales intentan comprar la
    misma unidad a la vez, la segunda falla al encontrar rowcount == 0.
    """
    unidad = int(datos["id_unidad"])
    cliente = int(datos["id_cliente"])
    fila = db.execute("""
        SELECT id_articulo, serie, id_sucursal_actual, version
        FROM unidad WHERE id_unidad = ?
    """, (unidad,)).fetchone()
    if fila is None:
        raise ValueError("La unidad no existe")
    version = int(datos.get("version_esperada", fila["version"]))
    actualizado = db.execute("""
        UPDATE unidad SET estado = 'VENDIDO', version = version + 1
        WHERE id_unidad = ? AND estado = 'DISPONIBLE' AND version = ?
          AND id_sucursal_actual IN (SELECT id_sucursal FROM sucursal WHERE estado = 'ACTIVA')
    """, (unidad, version))
    if actualizado.rowcount != 1:
        raise ValueError("La unidad ya no está disponible o cambió de versión")
    return registrar_venta(db, fila, unidad, cliente, fecha)


def registrar_venta(db, fila, unidad, cliente, fecha):
    """Inserta la venta y construye la guía con formato IDARTICULO-SERIE-SUCURSAL-IDCLIENTE."""
    guia = f'{fila["id_articulo"]}-{fila["serie"]}-{fila["id_sucursal_actual"]}-{cliente}'
    venta = db.execute("""
        INSERT INTO venta (id_cliente, id_unidad, codigo_guia, fecha_venta)
        VALUES (?, ?, ?, ?)
    """, (cliente, unidad, guia, fecha)).lastrowid
    return {"id_venta": venta, "id_unidad": unidad, "codigo_guia": guia}