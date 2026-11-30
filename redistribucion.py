"""
    Tolerancia a fallas a nivel de inventario: redistribución por caída y retorno al recuperarse.

    Cuando una sucursal cae, sus unidades DISPONIBLE se reasignan temporalmente a nodos activos
    respetando capacidad_max. Al reconectarse la sucursal, las unidades que sigan DISPONIBLE
    regresan a su id_sucursal_origen; las vendidas durante la falla permanecen en su registro de venta.
"""

from asignacion_inventario import asignar_sucursal, sucursales_con_espacio


def redistribuir_pendientes(db):
    """Reubica unidades DISPONIBLE atrapadas en sucursales con estado CAIDA hacia nodos activos."""
    unidades = db.execute("""
        SELECT u.id_unidad FROM unidad AS u JOIN sucursal AS s
        ON s.id_sucursal = u.id_sucursal_actual
        WHERE u.estado = 'DISPONIBLE' AND s.estado = 'CAIDA' ORDER BY u.id_unidad
    """).fetchall()
    espacio = sucursales_con_espacio(db)
    movidas = []
    for unidad, in unidades:
        if not any(libre > 0 for libre in espacio.values()):
            break
        destino = asignar_sucursal(espacio)
        db.execute("""
            UPDATE unidad SET id_sucursal_actual = ?, version = version + 1 WHERE id_unidad = ?
        """, (destino, unidad))
        movidas.append(unidad)
    return {"movidas": movidas, "pendientes": len(unidades) - len(movidas)}


def cambiar_estado_sucursal(db, datos, fecha):
    """Actualiza el estado de una sucursal (ACTIVA/CAIDA) y dispara la redistribución pendiente."""
    sucursal = int(datos["id_sucursal"])
    estado = datos["estado"]
    actualizado = db.execute(
        "UPDATE sucursal SET estado = ? WHERE id_sucursal = ?",
        (estado, sucursal),
    )
    if actualizado.rowcount != 1:
        raise ValueError("La sucursal no existe")
    return redistribuir_pendientes(db)


def redistribuir_caida(db, datos, fecha):
    """Marca una sucursal como CAIDA y reasigna sus unidades disponibles a nodos vivos."""
    return cambiar_estado_sucursal(db, {**datos, "estado": "CAIDA"}, fecha)


def recuperar_sucursal(db, datos, fecha):
    """Reactiva una sucursal recuperada y devuelve sus unidades disponibles a su origen."""
    sucursal = int(datos["id_sucursal"])
    actualizado = db.execute(
        "UPDATE sucursal SET estado = 'ACTIVA' WHERE id_sucursal = ?",
        (sucursal,),
    )
    if actualizado.rowcount != 1:
        raise ValueError("La sucursal no existe")

    # Solo regresan las unidades que originalmente estaban en esta sucursal y no se vendieron durante la caída.
    unidades_origen = db.execute("""
        SELECT id_unidad
        FROM unidad
        WHERE id_sucursal_origen = ?
          AND estado = 'DISPONIBLE'
          AND id_sucursal_actual != id_sucursal_origen
        ORDER BY id_unidad
    """, (sucursal,)).fetchall()

    espacio = sucursales_con_espacio(db)
    libre = espacio.get(sucursal, 0)
    devueltas = []
    for (id_unidad,) in unidades_origen:
        if libre <= 0:
            break
        db.execute("""
            UPDATE unidad
            SET id_sucursal_actual = ?, version = version + 1
            WHERE id_unidad = ?
        """, (sucursal, id_unidad))
        devueltas.append(id_unidad)
        libre -= 1

    # Si otra sucursal seguía caída con unidades sin cupo, aprovecha el espacio recién liberado.
    pend = redistribuir_pendientes(db)
    return {
        "devueltas": devueltas,
        "movidas": pend["movidas"],
        "pendientes": pend["pendientes"],
    }