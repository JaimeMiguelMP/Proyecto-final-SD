from threading import Condition, Lock


class RicartAgrawala:
    """Exclusión mutua para una sección crítica y un conjunto fijo de nodos."""

    def __init__(self, mi_id, nodos):
        self.mi_id = mi_id
        self.vecinos = set(nodos) - {mi_id}
        self.reloj = 0
        self.solicitud = None
        self.en_seccion_critica = False
        self.pendientes = set()
        self.diferidos = set()
        self.estado = Condition()
        self.turno_local = Lock()

    def recibir_solicitud(self, origen, reloj, solicitud):
        with self.estado:
            self.reloj = max(self.reloj, reloj) + 1
            prioridad_remota = (reloj, origen)
            if self.en_seccion_critica or (
                self.solicitud is not None and self.solicitud[:2] < prioridad_remota
            ):
                self.diferidos.add((origen, solicitud))
                return None

            return self.reloj

    def recibir_permiso(self, origen, reloj, solicitud):
        with self.estado:
            self.reloj = max(self.reloj, reloj) + 1
            if self.solicitud is not None and self.solicitud[2] == solicitud:
                self.pendientes.discard(origen)
                self.estado.notify_all()

    def ejecutar(self, solicitud, pedir_permiso, enviar_permiso, seccion_critica, espera):
        with self.turno_local:
            with self.estado:
                self.reloj += 1
                reloj_solicitud = self.reloj
                self.solicitud = (reloj_solicitud, self.mi_id, solicitud)
                self.pendientes = set(self.vecinos)

            try:
                for vecino in sorted(self.vecinos):
                    if not pedir_permiso(vecino, reloj_solicitud, solicitud):
                        raise TimeoutError(f"Ricart-Agrawala: el nodo {vecino} no respondió")

                with self.estado:
                    if not self.estado.wait_for(lambda: not self.pendientes, timeout=espera):
                        raise TimeoutError("Ricart-Agrawala: faltan permisos para realizar la compra")
                    self.en_seccion_critica = True

                return seccion_critica()
            finally:
                with self.estado:
                    self.en_seccion_critica = False
                    self.solicitud = None
                    self.pendientes.clear()
                    diferidos = self.diferidos
                    self.diferidos = set()
                    self.reloj += 1
                    reloj_salida = self.reloj

                for vecino, solicitud_diferida in sorted(diferidos):
                    enviar_permiso(vecino, reloj_salida, solicitud_diferida)
