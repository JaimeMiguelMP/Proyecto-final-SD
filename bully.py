def elegir_maestro(mi_id, nodos, enviar_eleccion, esperar_coordinador, proclamar_maestro):
    """Ejecuta Bully con las operaciones que proporciona cada nodo."""
    while True:
        respondio_un_superior = False

        for nodo_id in nodos:
            if nodo_id > mi_id:
                if enviar_eleccion(nodo_id):
                    respondio_un_superior = True

        if not respondio_un_superior:
            proclamar_maestro()
            return

        if esperar_coordinador():
            return

        # Un nodo superior respondió OK, pero el coordinador no se anunció.
        # Volvemos a preguntar por si ese nodo también cayó.
