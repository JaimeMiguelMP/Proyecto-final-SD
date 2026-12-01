from threading import Event, Thread

from bully import elegir_maestro


class EleccionMaestro:
    def __init__(self, nodo):
        self.nodo = nodo
        self.coordinador_recibido = Event()

    def iniciar(self):
        nodo = self.nodo
        with nodo.estado_lock:
            if nodo.en_eleccion:
                return
            nodo.en_eleccion = True
            self.coordinador_recibido.clear()

        try:
            nodo.log_consenso("ELECCION_BULLY iniciada")
            elegir_maestro(nodo.mi_id, nodo.directorio, self._enviar_eleccion,
                           self._esperar_coordinador, self._proclamar_maestro)
        finally:
            with nodo.estado_lock:
                nodo.en_eleccion = False

    def recibir_eleccion(self, origen):
        nodo = self.nodo
        if origen not in nodo.directorio or origen >= nodo.mi_id:
            return {"tipo": "ERROR", "detalle": "ELECCION requiere un nodo de menor ID"}

        tarea = self._anunciar_coordinador if nodo.soy_maestro else self.iniciar
        Thread(target=tarea, daemon=True).start()
        return {"tipo": "OK_ELECCION", "origen_id": nodo.mi_id}

    def recibir_coordinador(self, origen, nuevo_maestro):
        nodo = self.nodo
        if (origen != nuevo_maestro or nuevo_maestro not in nodo.directorio
                or nuevo_maestro <= nodo.mi_id):
            return {"tipo": "ERROR", "detalle": "COORDINADOR requiere un nodo de mayor ID"}

        with nodo.estado_lock:
            cambio = nodo.maestro_id != nuevo_maestro
            nodo.maestro_id = nuevo_maestro
            nodo.nodos_caidos.discard(nuevo_maestro)
            if cambio:
                nodo.propuestas_validadas.clear()
            self.coordinador_recibido.set()
        nodo.log_consenso(f"NUEVO_MAESTRO reconocido: Nodo {nuevo_maestro}")
        nodo.imprimir(f"\n[*] Nuevo nodo maestro elegido: Nodo {nuevo_maestro}")
        return {"tipo": "ACK", "origen_id": nodo.mi_id}

    def _enviar_eleccion(self, destino):
        nodo = self.nodo
        if nodo.detener.is_set() or self.coordinador_recibido.is_set():
            return True
        respuesta = nodo.enviar_paquete(destino, {"tipo": "ELECCION"}, timeout=2.0)
        return bool(respuesta and respuesta.get("tipo") == "OK_ELECCION")

    def _esperar_coordinador(self):
        return self.nodo.detener.is_set() or self.coordinador_recibido.wait(3.0)

    def _proclamar_maestro(self):
        nodo = self.nodo
        with nodo.estado_lock:
            if nodo.detener.is_set() or self.coordinador_recibido.is_set():
                return
            nodo.maestro_id = nodo.mi_id
            nodo.sincronizando = False
            nodo.nodos_caidos.update(nodo._consultar_caidos_bd() - {nodo.mi_id})
        nodo.log_consenso(f"ELEGIDO_MAESTRO Nodo {nodo.mi_id}")
        nodo.imprimir(f"\n[*] Asumiendo rol de MAESTRO (Nodo {nodo.mi_id})")
        self._anunciar_coordinador()

    def _anunciar_coordinador(self):
        nodo = self.nodo
        for destino in nodo.directorio:
            if not nodo.soy_maestro or nodo.detener.is_set():
                return
            if destino < nodo.mi_id:
                nodo.enviar_paquete(destino, {
                    "tipo": "COORDINADOR", "datos": {"maestro_id": nodo.mi_id},
                }, timeout=2.0)
