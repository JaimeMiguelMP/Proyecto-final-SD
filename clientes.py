"""
    Operaciones de consulta, alta y actualización de clientes con bloqueo optimista.
"""

from validaciones import validar_correo, validar_entero, validar_telefono, validar_texto


def consultar_clientes(db):
    """Retorna la lista completa de clientes replicada en el nodo local."""
    return [dict(fila) for fila in db.execute("SELECT * FROM cliente ORDER BY id_cliente")]


def guardar_cliente(db, datos, fecha, actualizar=False):
    """Inserta un cliente nuevo o actualiza uno existente validando su versión.

    En actualizaciones, la cláusula WHERE id_cliente = ? AND version = ? impide
    sobrescribir silenciosamente cambios confirmados por otro nodo.
    """
    campos = (
        validar_texto(datos.get("nombre"), "Nombre", 80),
        validar_correo(datos.get("correo")),
        validar_telefono(datos.get("telefono")),
        validar_texto(datos.get("direccion"), "Dirección", 200),
    )
    cliente = validar_entero(datos.get("id_cliente"), "ID del cliente") if actualizar else 0
    # Incluye registros anteriores cuyo correo pudo guardarse con mayúsculas.
    repetido = db.execute(
        "SELECT 1 FROM cliente WHERE lower(correo) = ? AND id_cliente != ?",
        (campos[1], cliente),
    ).fetchone()
    if repetido:
        raise ValueError("Este correo ya está registrado en otro cliente.")
    if actualizar:
        version = validar_entero(datos.get("version_esperada"), "Versión del cliente")
        cursor = db.execute("""
            UPDATE cliente SET nombre = ?, correo = ?, telefono = ?, direccion = ?,
                actualizado_en = ?, version = version + 1
            WHERE id_cliente = ? AND version = ?
        """, (*campos, fecha, cliente, version))
        if cursor.rowcount != 1:
            raise ValueError("Cliente inexistente o versión desactualizada")
        return {"id_cliente": cliente, "version": version + 1}
    cliente = db.execute("""
        INSERT INTO cliente (nombre, correo, telefono, direccion, actualizado_en)
        VALUES (?, ?, ?, ?, ?)
    """, (*campos, fecha)).lastrowid
    return {"id_cliente": cliente, "version": 1}


def actualizar_cliente(db, datos, fecha):
    """Envoltorio explícito para la operación consensuada ACTUALIZAR_CLIENTE."""
    return guardar_cliente(db, datos, fecha, actualizar=True)
