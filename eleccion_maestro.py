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

    def recibir_coordinador(self, origen, datos):
        nodo = self.nodo
        nuevo_maestro, balota = datos.get("maestro_id"), datos.get("balota")
        if (origen != nuevo_maestro or origen not in nodo.directorio or not isinstance(balota, list)
                or len(balota) != 2 or balota[1] != origen):
            return {"tipo": "ERROR", "detalle": "Anuncio de coordinador inválido"}
        try:
            local = nodo.callbacks["prometer_lider"](balota)["_estado"]
        except ValueError:
            return {"tipo": "ERROR", "detalle": "Anuncio de una elección anterior"}
        with nodo.estado_lock:
            nodo.maestro_id = nuevo_maestro
            nodo.lider_listo = False
            nodo.nodos_caidos.discard(nuevo_maestro)
            nodo.sincronizando = (local["indice"] < datos["indice"] or
                                 (local["indice"] == datos["indice"] and local["huella"] != datos["huella"]))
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
        if not nodo.recuperar_liderazgo():
            nodo.imprimir(f"\n[*] Candidato N{nodo.mi_id}: esperando mayoría para recuperar el estado.")

    def _anunciar_coordinador(self):
        nodo = self.nodo
        for destino in nodo.directorio:
            if not nodo.soy_maestro or not nodo.lider_listo or nodo.detener.is_set():
                return
            if destino != nodo.mi_id:
                estado = nodo.callbacks["exportar_bd"]()["_estado"]
                nodo.enviar_paquete(destino, {
                    "tipo": "COORDINADOR", "datos": {"maestro_id": nodo.mi_id, "balota": nodo.balota,
                        "indice": estado["indice"], "huella": estado["huella"]},
                }, timeout=2.0)
