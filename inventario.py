"""
    Operaciones de negocio sobre el catálogo de artículos y sus unidades físicas.
    Cada unidad se identifica por su número de serie y se encuentra en una sucursal.
    Al crear una unidad, se asigna a la sucursal activa con mayor porcentaje de espacio libre
"""

from asignacion_inventario import asignar_sucursal, sucursales_con_espacio
from validaciones import validar_entero, validar_precio, validar_series, validar_texto


def agregar_articulo(db, datos, fecha):
    """Registra un artículo y distribuye cada número de serie entre las sucursales activas.

    Al crear cada unidad, id_sucursal_origen e id_sucursal_actual inician con el mismo valor
    para poder restaurar su ubicación original en caso de caída y recuperación de la sucursal.
    """
    nombre = validar_texto(datos.get("nombre"), "Nombre del artículo", 80)
    categoria = validar_texto(datos.get("categoria"), "Categoría", 60)
    precio = validar_precio(datos.get("precio"))
    series = validar_series(datos.get("series"))

    # Dar un mensaje claro antes de intentar insertar las unidades.
    for serie in series:
        existente = db.execute("""
            SELECT a.nombre FROM unidad AS u
            JOIN articulo AS a ON a.id_articulo = u.id_articulo
            WHERE u.serie = ?
        """, (serie,)).fetchone()
        if existente:
            raise ValueError(
                f"La serie '{serie}' ya está en uso en el artículo '{existente[0]}'. "
                "No se agregó el artículo."
            )

    espacio = sucursales_con_espacio(db)
    destinos = [asignar_sucursal(espacio) for _ in series]
    articulo = db.execute(
        "INSERT INTO articulo (nombre, categoria, precio) VALUES (?, ?, ?)",
        (nombre, categoria, precio),
    ).lastrowid
    db.executemany("""
        INSERT INTO unidad (id_articulo, serie, id_sucursal_origen, id_sucursal_actual)
        VALUES (?, ?, ?, ?)
    """, ((articulo, serie, destino, destino) for serie, destino in zip(series, destinos)))
    return {"id_articulo": articulo, "sucursales": dict(zip(series, destinos))}


def actualizar_articulo(db, datos, fecha):
    """Edita el catálogo por versión e invalida cotizaciones de unidades sin vender."""
    articulo = validar_entero(datos.get("id_articulo"), "ID del artículo")
    version = validar_entero(datos.get("version_esperada"), "Versión del artículo")
    nombre = validar_texto(datos.get("nombre"), "Nombre del artículo", 80)
    categoria = validar_texto(datos.get("categoria"), "Categoría", 60)
    precio = validar_precio(datos.get("precio"))
    actual = db.execute(
        "SELECT * FROM articulo WHERE id_articulo = ? AND activo = 1",
        (articulo,),
    ).fetchone()
    if actual is None or actual["version"] != version:
        raise ValueError("El producto no existe, fue eliminado o cambió de versión. Vuelve a consultarlo.")
    if (actual["nombre"], actual["categoria"], actual["precio"]) == (nombre, categoria, precio):
        return {"id_articulo": articulo, "version": version}
    actualizado = db.execute("""
        UPDATE articulo SET nombre = ?, categoria = ?, precio = ?, version = version + 1
        WHERE id_articulo = ? AND version = ? AND activo = 1
    """, (nombre, categoria, precio, articulo, version))
    if actualizado.rowcount != 1:
        raise ValueError("El producto cambió de versión o fue eliminado. Vuelve a consultarlo.")
    # Una compra que mostraba los datos anteriores debe consultar y confirmar otra vez.
    db.execute("""
        UPDATE unidad SET version = version + 1
        WHERE id_articulo = ? AND estado = 'DISPONIBLE'
    """, (articulo,))
    return {"id_articulo": articulo, "version": version + 1}


def agregar_unidades(db, datos, fecha):
    """Agrega nuevas unidades por serie a un producto activo y las reparte proporcionalmente."""
    articulo = validar_entero(datos.get("id_articulo"), "ID del artículo")
    version = validar_entero(datos.get("version_esperada"), "Versión del artículo")
    series = validar_series(datos.get("series"))

    actual = db.execute(
        "SELECT id_articulo, nombre, version FROM articulo WHERE id_articulo = ? AND activo = 1",
        (articulo,),
    ).fetchone()
    if actual is None or actual["version"] != version:
        raise ValueError("El producto no existe, fue eliminado o cambió de versión. Vuelve a consultarlo.")

    for serie in series:
        existente = db.execute("""
            SELECT a.nombre FROM unidad AS u
            JOIN articulo AS a ON a.id_articulo = u.id_articulo
            WHERE u.serie = ?
        """, (serie,)).fetchone()
        if existente:
            raise ValueError(
                f"La serie '{serie}' ya está en uso en el artículo '{existente[0]}'. "
                "No se agregaron unidades."
            )

    espacio = sucursales_con_espacio(db)
    destinos = [asignar_sucursal(espacio) for _ in series]
    actualizado = db.execute("""
        UPDATE articulo SET version = version + 1
        WHERE id_articulo = ? AND version = ? AND activo = 1
    """, (articulo, version))
    if actualizado.rowcount != 1:
        raise ValueError("El producto cambió de versión o fue eliminado. Vuelve a consultarlo.")

    db.executemany("""
        INSERT INTO unidad (id_articulo, serie, id_sucursal_origen, id_sucursal_actual)
        VALUES (?, ?, ?, ?)
    """, ((articulo, serie, destino, destino) for serie, destino in zip(series, destinos)))
    return {
        "id_articulo": articulo,
        "nombre": actual["nombre"],
        "version": version + 1,
        "sucursales": dict(zip(series, destinos)),
    }


def eliminar_articulo(db, datos, fecha):
    """Realiza borrado lógico del producto y retira solo sus unidades DISPONIBLE."""
    articulo = validar_entero(datos.get("id_articulo"), "ID del artículo")
    version = validar_entero(datos.get("version_esperada"), "Versión del artículo")

    actual = db.execute(
        "SELECT id_articulo, nombre, version FROM articulo WHERE id_articulo = ? AND activo = 1",
        (articulo,),
    ).fetchone()
    if actual is None or actual["version"] != version:
        raise ValueError("El producto no existe, ya fue eliminado o cambió de versión. Vuelve a consultarlo.")

    actualizado = db.execute("""
        UPDATE articulo SET activo = 0, version = version + 1
        WHERE id_articulo = ? AND version = ? AND activo = 1
    """, (articulo, version))
    if actualizado.rowcount != 1:
        raise ValueError("El producto cambió de versión o ya fue eliminado. Vuelve a consultarlo.")

    retiradas = db.execute(
        "DELETE FROM unidad WHERE id_articulo = ? AND estado = 'DISPONIBLE'",
        (articulo,),
    ).rowcount
    vendidas = db.execute(
        "SELECT COUNT(*) FROM unidad WHERE id_articulo = ? AND estado = 'VENDIDO'",
        (articulo,),
    ).fetchone()[0]
    return {
        "id_articulo": articulo,
        "nombre": actual["nombre"],
        "unidades_retiradas": retiradas,
        "ventas_conservadas": vendidas,
    }


def consultar_articulos(db):
    """Catálogo activo editable, incluidos productos agotados."""
    return [dict(fila) for fila in db.execute(
        "SELECT * FROM articulo WHERE activo = 1 ORDER BY id_articulo"
    )]


def consultar_inventario(db):
    """Devuelve todas las unidades con estado DISPONIBLE de productos activos ordenadas por id_unidad."""
    return [dict(fila) for fila in db.execute("""
        SELECT a.id_articulo, a.nombre, a.categoria, a.precio,
               u.id_unidad, u.serie, u.id_sucursal_actual, u.version
        FROM articulo AS a JOIN unidad AS u USING (id_articulo)
        WHERE u.estado = 'DISPONIBLE' AND a.activo = 1 ORDER BY u.id_unidad
    """)]