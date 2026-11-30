class EspacioSucursales(dict):
    def __init__(self, libres, capacidades):
        super().__init__(libres)
        self.capacidades = capacidades


def sucursales_con_espacio(db):
    filas = db.execute("""
        SELECT s.id_sucursal, s.capacidad_max, s.capacidad_max - COUNT(u.id_unidad)
        FROM sucursal AS s
        LEFT JOIN unidad AS u ON u.id_sucursal_actual = s.id_sucursal
            AND u.estado = 'DISPONIBLE'
        WHERE s.estado = 'ACTIVA'
        GROUP BY s.id_sucursal
    """).fetchall()
    libres = {fila[0]: fila[2] for fila in filas}
    capacidades = {fila[0]: fila[1] for fila in filas}
    return EspacioSucursales(libres, capacidades)


def asignar_sucursal(espacio):
    if not espacio:
        raise ValueError("No hay sucursales activas")
    capacidades = getattr(espacio, "capacidades", None)
    if capacidades:
        destino = max(
            espacio,
            key=lambda nid: (espacio[nid] / capacidades[nid], espacio[nid], nid),
        )
    else:
        destino = max(espacio, key=lambda nid: (espacio[nid], nid))
    if espacio[destino] <= 0:
        raise ValueError("No hay espacio disponible en las sucursales")
    espacio[destino] -= 1
    return destino