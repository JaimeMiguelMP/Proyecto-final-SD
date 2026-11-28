"""PBFT didáctico, secuencial: propuesta, prepares, commits y cambio de vista.

Se procesa una sola secuencia a la vez. Los votos se difunden entre réplicas;
ninguna firma del coordinador sustituye las firmas de las demás.
"""
import threading
import time

from almacen import hash_propuesta
from comun import Firmas, resumen
from membresia import genesis, incorporar, parametros
from validacion import validar_operacion


class PBFT:
    def __init__(self, nodo_id, config, almacen, firmas, difundir, anunciar=print):
        self.id, self.db, self.firmas = nodo_id, almacen, firmas
        self.config = config
        self.iniciales = genesis(config)
        # Anclar ANTES de ampliar config['nodos']; el replay siempre empieza en C0.
        self.config.setdefault("genesis", {n: dict(info) for n, info in self.iniciales.items()})
        self.epocas, self.hashes = self.contextos(self.db.historial())
        self.epoca = len(self.epocas)-1
        self.actualizar_miembros()
        self.difundir, self.anunciar = difundir, anunciar
        self.lock = threading.RLock()
        self.estado = self.db.meta("pbft", {
            "vista": 0, "cambiando": False, "propuesta": None, "preparado": None,
            "prepare_local": None, "commit_local": None, "nueva_vista": None,
            "obligatoria": None, "cambio_local": None,
        })
        if self.estado.get("epoca", 0) != self.epoca:
            self.estado = self.estado_nuevo()
        self.prepares, self.commits, self.cambios = {}, {}, {}
        self.ultima_ayuda = float("-inf")
        self.avance = time.monotonic()
        # Una caída puede ocurrir entre el COMMIT de SQLite y guardar los metadatos.
        ultimo = self.db.ultimo()[0]
        if self.estado["propuesta"] and self.estado["propuesta"]["datos"]["secuencia"] <= ultimo:
            self.estado.update(propuesta=None, prepare_local=None, commit_local=None, obligatoria=None)
        if self.estado["preparado"] and self.estado["preparado"]["propuesta"]["datos"]["secuencia"] <= ultimo:
            self.estado["preparado"] = None
        self.guardar()
        # Volver a transmitir los votos firmados antes de un reinicio es seguro.
        for campo, destino in (("prepare_local", self.prepares), ("commit_local", self.commits)):
            voto = self.estado[campo]
            if voto:
                destino.setdefault(self.clave(voto["datos"]), {})[self.id] = voto
        cambio = self.estado["cambio_local"]
        if (self.estado["cambiando"] and cambio and cambio["origen"] == self.id
                and self.cambio_valido(cambio)):
            self.cambios.setdefault(self.vista, {})[self.id] = cambio

    def estado_nuevo(self):
        return dict(epoca=self.epoca, vista=0, cambiando=False, propuesta=None, preparado=None,
                    prepare_local=None, commit_local=None, nueva_vista=None,
                    obligatoria=None, cambio_local=None)

    def actualizar_miembros(self):
        nodos = self.epocas[-1]
        self.ids = sorted(nodos)
        self.f, self.quorum = parametros(len(nodos))
        # Conservar los destinos actualizados por descubrimiento para claves ya conocidas.
        for nid, info in nodos.items():
            self.config["nodos"].setdefault(nid, dict(info))
        self.config["epoca"] = self.epoca
        self.config["votantes"] = self.ids[:]
        self.firmas.actualizar(nodos)

    def contexto(self, propuesta):
        if not isinstance(propuesta, dict) or not isinstance(propuesta.get("datos"), dict):
            raise ValueError("Formato de propuesta inválido")
        epoca = propuesta.get("datos", {}).get("epoca", 0)
        if type(epoca) is not int or not 0 <= epoca < len(self.epocas):
            raise ValueError("Época desconocida: sincroniza primero")
        return self.epocas[epoca], epoca

    @property
    def vista(self):
        return self.estado["vista"]

    def coordinador(self, vista=None):
        return self.ids[(self.vista if vista is None else vista) % len(self.ids)]

    def guardar(self):
        self.db.guardar_meta("pbft", self.estado)

    @staticmethod
    def clave(datos):
        return datos["vista"], datos["secuencia"], datos["hash"]

    @staticmethod
    def papeleta(propuesta):
        p = propuesta["datos"]
        voto = {"vista": p["vista"], "secuencia": p["secuencia"], "hash": hash_propuesta(p)}
        if "epoca" in p:
            voto["epoca"] = p["epoca"]
        return voto

    def solicitud_valida(self, mensaje, firmas=None):
        if not (firmas or self.firmas).verificar(mensaje, "SOLICITUD"):
            return False
        d = mensaje["datos"]
        return (isinstance(d, dict) and isinstance(d.get("id"), str) and 0 < len(d["id"]) <= 128
                and isinstance(d.get("operacion"), str) and isinstance(d.get("datos"), dict)
                and isinstance(d.get("fecha"), str) and len(d["fecha"]) <= 64)

    def propuesta_valida(self, propuesta, nodos=None, epoca=None):
        if nodos is None:
            try:
                nodos, epoca = self.contexto(propuesta)
            except ValueError:
                return False
        firmas = Firmas({"cluster": self.firmas.cluster, "nodos": nodos})
        if not firmas.verificar(propuesta, "PROPUESTA"):
            return False
        p = propuesta["datos"]
        if not isinstance(p.get("solicitud"), dict) or not isinstance(p["solicitud"].get("datos"), dict):
            return False
        solicitud = p.get("solicitud", {}).get("datos", {})
        if (self.config.get("automatico") and len(nodos) < 4
                and solicitud.get("operacion") != "INCORPORAR_NODO"):
            return False
        return (type(p.get("epoca", 0)) is int and p.get("epoca", 0) == epoca
                and type(p.get("vista")) is int and p["vista"] >= 0
                and type(p.get("secuencia")) is int and p["secuencia"] > 0
                and isinstance(p.get("anterior"), str)
                and propuesta["origen"] == sorted(nodos)[p["vista"] % len(nodos)]
                and firmas.verificar(p.get("solicitud", {}), "SOLICITUD")
                and self.solicitud_valida(p.get("solicitud", {}), firmas))

    def votos_validos(self, votos, tipo, propuesta, nodos=None):
        if nodos is None:
            nodos, _ = self.contexto(propuesta)
        firmas = Firmas({"cluster": self.firmas.cluster, "nodos": nodos})
        _, quorum = parametros(len(nodos))
        esperado = self.papeleta(propuesta)
        if not isinstance(votos, list) or len(votos) > len(nodos):
            return False
        ids = set()
        for voto in votos:
            if not firmas.verificar(voto, tipo) or voto["datos"] != esperado:
                return False
            ids.add(voto["origen"])
        return len(ids) >= quorum

    def preparado_valido(self, certificado, nodos=None, epoca=None):
        return (isinstance(certificado, dict)
                and self.propuesta_valida(certificado.get("propuesta", {}), nodos, epoca)
                and self.votos_validos(certificado.get("prepares"), "PREPARE", certificado["propuesta"], nodos))

    def decidido_valido(self, certificado, nodos=None, epoca=None):
        return (self.preparado_valido(certificado, nodos, epoca)
                and self.votos_validos(certificado.get("commits"), "COMMIT", certificado["propuesta"], nodos))

    def historial_valido(self, historial):
        try:
            self.contextos(historial)
            return True
        except (ValueError, KeyError, TypeError, IndexError):
            return False

    def contextos(self, historial):
        if not isinstance(historial, list):
            raise ValueError("Historial inválido")
        epocas, hashes, solicitudes = [self.iniciales], {0: "INICIO"}, set()
        for secuencia, certificado in enumerate(historial, 1):
            nodos, epoca = epocas[-1], len(epocas)-1
            # No se utiliza el directorio actual para verificar certificados antiguos.
            if not self.decidido_valido(certificado, nodos, epoca):
                raise ValueError("Certificado o época inválidos")
            p = certificado["propuesta"]["datos"]
            if p["secuencia"] != secuencia or p["anterior"] != hashes[secuencia-1]:
                raise ValueError("Cadena de historial inválida")
            solicitud = p["solicitud"]["datos"]
            if solicitud["operacion"] == "INCORPORAR_NODO":
                if solicitud["id"] in solicitudes:
                    raise ValueError("El alta reutiliza una solicitud anterior")
                epocas.append(incorporar(nodos, solicitud["datos"], self.firmas.cluster, hashes))
            solicitudes.add(solicitud["id"])
            hashes[secuencia] = hash_propuesta(p)
        return epocas, hashes

    def sincronizar(self, historial):
        """Importa sólo operaciones con certificados; nunca copia SQLite a ciegas."""
        with self.lock:
            if not isinstance(historial, list):
                raise ValueError("Historial inválido")
            local = self.db.historial()
            for a, b in zip(local, historial):
                if hash_propuesta(a["propuesta"]["datos"]) != hash_propuesta(b["propuesta"]["datos"]):
                    raise ValueError("Historial contradictorio")
            # El prefijo ya existe y fue certificado localmente: no se importa
            # ninguna firma remota de él. Evitar repetir su criptografía en cada
            # latido mantiene libres la CPU y el bloqueo del protocolo.
            if len(historial) <= len(local):
                return
            if not self.historial_valido(historial):
                raise ValueError("Historial sin certificados válidos")
            for certificado in historial[len(local):]:
                self.aplicar(certificado)

    def aplicar(self, certificado):
        antes = self.db.ultimo()[0]
        p = certificado["propuesta"]["datos"]
        if p["secuencia"] <= antes:
            return
        if p.get("epoca", 0) != self.epoca:
            raise ValueError("Una época cerrada no puede decidir más operaciones")
        solicitud = p["solicitud"]["datos"]
        nuevos = None
        if solicitud["operacion"] == "INCORPORAR_NODO":
            if self.db.resultado(solicitud["id"]):
                raise ValueError("El alta reutiliza una solicitud anterior")
            nuevos = incorporar(self.epocas[-1], solicitud["datos"], self.firmas.cluster, self.hashes)
        self.db.aplicar(certificado, self.firmas, self.quorum)
        ultimo = self.db.ultimo()[0]
        self.hashes[ultimo] = hash_propuesta(p)
        if nuevos:
            self.epocas.append(nuevos)
            self.epoca += 1
            self.actualizar_miembros()
            self.estado = self.estado_nuevo()
            self.prepares.clear()
            self.commits.clear()
            self.cambios.clear()
            self.anunciar(f"Incorporación acordada: N{max(nuevos)} ya tiene voto. Época {self.epoca}.")
        for campo in ("propuesta", "preparado"):
            valor = self.estado[campo]
            propuesta = valor if campo == "propuesta" else (valor["propuesta"] if valor else None)
            if propuesta and propuesta["datos"]["secuencia"] <= ultimo:
                self.estado[campo] = None
        if ultimo > antes:
            self.estado["prepare_local"] = self.estado["commit_local"] = None
            self.estado["obligatoria"] = None
            self.guardar()
            self.avance = time.monotonic()
            self.prepares = {k: v for k, v in self.prepares.items() if k[1] > ultimo}
            self.commits = {k: v for k, v in self.commits.items() if k[1] > ultimo}

    def proponer(self, solicitud):
        with self.lock:
            if self.coordinador() != self.id or self.estado["cambiando"] or self.estado["propuesta"]:
                return False
            obligatoria = self.estado["obligatoria"]
            if obligatoria and resumen(obligatoria) != resumen(solicitud):
                return False
            secuencia, anterior = self.db.ultimo()
            mensaje = self.firmas.firmar("PROPUESTA", {
                "epoca": self.epoca, "vista": self.vista, "secuencia": secuencia+1,
                "anterior": anterior, "solicitud": solicitud,
            })
            self.recibir(mensaje)
            self.difundir(mensaje)
            return True

    def recibir(self, mensaje):
        with self.lock:
            if not self.firmas.verificar(mensaje):
                raise ValueError("Firma de protocolo inválida")
            tipo, datos = mensaje["tipo"], mensaje["datos"]
            if tipo != "DECIDIDO" and datos.get("epoca", 0) != self.epoca:
                return
            if mensaje["origen"] not in self.ids:
                return
            if tipo == "PROPUESTA":
                if self.id not in self.ids:
                    return  # Réplica en sincronización: todavía no tiene voto.
                if not self.propuesta_valida(mensaje):
                    raise ValueError("Propuesta inválida")
                ultimo, anterior = self.db.ultimo()
                if (datos["vista"] != self.vista or self.estado["cambiando"]
                        or datos["secuencia"] != ultimo+1 or datos["anterior"] != anterior):
                    return
                previa = self.estado["propuesta"]
                obligatoria = self.estado["obligatoria"]
                if previa and resumen(previa) != resumen(mensaje):
                    raise ValueError("El coordinador propuso dos valores en la misma vista")
                if obligatoria and resumen(obligatoria) != resumen(datos["solicitud"]):
                    raise ValueError("La propuesta ignora el certificado del cambio de vista")
                solicitud = datos["solicitud"]["datos"]
                if solicitud["operacion"] == "INCORPORAR_NODO":
                    if self.db.resultado(solicitud["id"]):
                        raise ValueError("El alta reutiliza una solicitud anterior")
                    incorporar(self.epocas[-1], solicitud["datos"], self.firmas.cluster, self.hashes)
                if solicitud["datos"].get("_formato") in (2, 3):
                    validar_operacion(solicitud["operacion"], solicitud["datos"])
                if not previa:
                    self.estado["propuesta"] = mensaje
                    voto = self.firmas.firmar("PREPARE", self.papeleta(mensaje))
                    self.estado["prepare_local"] = voto
                    self.guardar()  # Persistir antes de votar.
                    self.prepares.setdefault(self.clave(voto["datos"]), {})[self.id] = voto
                    self.difundir(voto)
                self.avanzar()
            elif tipo in ("PREPARE", "COMMIT"):
                ultimo = self.db.ultimo()[0]
                if (datos["vista"] != self.vista or datos["secuencia"] != ultimo+1
                        or not isinstance(datos["hash"], str)):
                    return
                votos = self.prepares if tipo == "PREPARE" else self.commits
                votos.setdefault(self.clave(datos), {})[mensaje["origen"]] = mensaje
                self.avanzar()
            elif tipo == "DECIDIDO":
                if not self.decidido_valido(datos):
                    raise ValueError("Certificado COMMIT inválido")
                if datos["propuesta"]["datos"]["secuencia"] <= self.db.ultimo()[0]+1:
                    self.aplicar(datos)
            elif tipo == "CAMBIO_VISTA":
                self.recibir_cambio(mensaje)
            elif tipo == "NUEVA_VISTA":
                self.instalar_vista(mensaje)
            else:
                raise ValueError("Mensaje de consenso desconocido")

    def avanzar(self):
        propuesta = self.estado["propuesta"]
        if not propuesta:
            return
        clave = self.clave(self.papeleta(propuesta))
        prepares = list(self.prepares.get(clave, {}).values())
        commits = list(self.commits.get(clave, {}).values())
        if (len(prepares) >= self.quorum and not self.estado["cambiando"]
                and not self.estado["commit_local"]):
            self.estado["preparado"] = {"propuesta": propuesta, "prepares": prepares[:self.quorum]}
            voto = self.firmas.firmar("COMMIT", self.papeleta(propuesta))
            self.estado["commit_local"] = voto
            self.guardar()  # El bloqueo preparado sobrevive a un reinicio.
            self.commits.setdefault(clave, {})[self.id] = voto
            commits = list(self.commits[clave].values())
            self.difundir(voto)
        if len(prepares) >= self.quorum and len(commits) >= self.quorum:
            certificado = {"propuesta": propuesta, "prepares": prepares[:self.quorum],
                           "commits": commits[:self.quorum]}
            self.aplicar(certificado)
            self.difundir(self.firmas.firmar("DECIDIDO", certificado))

    def iniciar_cambio(self, vista=None):
        with self.lock:
            if self.id not in self.ids:
                return
            objetivo = self.vista+1 if vista is None else vista
            if objetivo < self.vista or (objetivo == self.vista and not self.estado["cambiando"]):
                return
            self.estado["vista"], self.estado["cambiando"] = objetivo, True
            mensaje = self.firmas.firmar("CAMBIO_VISTA", {
                "epoca": self.epoca, "vista": objetivo, "historial": self.db.historial(),
                "preparado": self.estado["preparado"],
            })
            self.estado["cambio_local"] = mensaje
            self.guardar()
            self.avance = time.monotonic()
            self.cambios = {v: m for v, m in self.cambios.items() if v >= objetivo}
            self.cambios.setdefault(objetivo, {})[self.id] = mensaje
            self.difundir(mensaje)
            self.intentar_nueva_vista(objetivo)

    def cambio_valido(self, mensaje):
        if not self.firmas.verificar(mensaje, "CAMBIO_VISTA"):
            return False
        d = mensaje["datos"]
        if d.get("epoca", 0) != self.epoca or mensaje["origen"] not in self.ids:
            return False
        if type(d.get("vista")) is not int or d["vista"] <= 0:
            return False
        try:
            epocas, _ = self.contextos(d.get("historial"))
        except (ValueError, KeyError, TypeError, IndexError):
            return False
        if len(epocas)-1 != self.epoca:
            return False
        preparado = d.get("preparado")
        if not preparado:
            return True
        if not self.preparado_valido(preparado):
            return False
        p, historia = preparado["propuesta"]["datos"], d["historial"]
        anterior = hash_propuesta(historia[-1]["propuesta"]["datos"]) if historia else "INICIO"
        return (p.get("epoca", 0) == self.epoca and p["vista"] < d["vista"]
                and p["secuencia"] == len(historia)+1 and p["anterior"] == anterior)

    def seleccionar(self, cambios, vista):
        if not isinstance(cambios, list) or len(cambios) != self.quorum:
            raise ValueError("El cambio de vista necesita un quórum de emisores distintos")
        if len({m["origen"] for m in cambios}) != self.quorum:
            raise ValueError("Firmas repetidas en cambio de vista")
        for m in cambios:
            if not self.cambio_valido(m) or m["datos"]["vista"] != vista:
                raise ValueError("Evidencia de cambio de vista inválida")
        historia = max((m["datos"]["historial"] for m in cambios), key=len)
        for m in cambios:
            for a, b in zip(historia, m["datos"]["historial"]):
                if hash_propuesta(a["propuesta"]["datos"]) != hash_propuesta(b["propuesta"]["datos"]):
                    raise ValueError("Historias incompatibles")
        preparados = [m["datos"]["preparado"] for m in cambios
                      if m["datos"].get("preparado") and
                      m["datos"]["preparado"]["propuesta"]["datos"]["secuencia"] == len(historia)+1]
        seleccionado = max(preparados, key=lambda p: p["propuesta"]["datos"]["vista"], default=None)
        return historia, seleccionado

    def recibir_cambio(self, mensaje):
        if not self.cambio_valido(mensaje):
            raise ValueError("Cambio de vista inválido")
        vista = mensaje["datos"]["vista"]
        if vista < self.vista:
            return
        if not self.registrar_cambio(mensaje):
            return
        if vista > self.vista and len(self.cambios[vista]) >= self.f+1:
            self.iniciar_cambio(vista)
        self.intentar_nueva_vista(vista)

    def registrar_cambio(self, mensaje):
        """Una vista futura por emisor: aceptar saltos sin una caché ilimitada."""
        vista, origen = mensaje["datos"]["vista"], mensaje["origen"]
        if any(v > vista and origen in votos for v, votos in self.cambios.items()):
            return False
        for v in list(self.cambios):
            if v > self.vista and v != vista:
                self.cambios[v].pop(origen, None)
                if not self.cambios[v]:
                    del self.cambios[v]
        self.cambios.setdefault(vista, {})[origen] = mensaje
        return True

    def votos_cambio(self):
        return len(self.cambios.get(self.vista, {}))

    def ayudar_recuperacion(self, origen, datos):
        """Apoyar una vista futura cuyo candidato es este nodo, sin reiniciar datos.

        Es una petición firmada entre miembros, no una elección por sí sola:
        conserva los preparados y requiere el NUEVA_VISTA con quórum habitual.
        El límite temporal evita que una réplica fuerce cambios continuamente.
        """
        with self.lock:
            cambio = datos.get("cambio", {})
            if (origen not in self.ids or origen == self.id or datos.get("base") != self.vista
                    or not self.cambio_valido(cambio) or cambio["origen"] != origen):
                return False
            vista = cambio["datos"]["vista"]
            candidato = datos.get("candidato")
            if vista <= self.vista or time.monotonic()-self.ultima_ayuda < 30:
                return False
            if self.coordinador(vista) != self.id:
                # Para f>1 hacen falta más apoyos. Exigir también el voto del
                # candidato evita pedir a terceros que apoyen un líder que ni
                # siquiera ha aceptado participar en esa vista.
                if (not self.cambio_valido(candidato)
                        or candidato["origen"] != self.coordinador(vista)
                        or candidato["datos"]["vista"] != vista):
                    return False
                self.registrar_cambio(candidato)
            if not self.registrar_cambio(cambio):
                return False
            self.ultima_ayuda = time.monotonic()
            self.iniciar_cambio(vista)
            return True

    def intentar_nueva_vista(self, vista):
        cambios = self.cambios.get(vista, {})
        if self.coordinador(vista) != self.id or len(cambios) < self.quorum:
            return
        if vista < self.vista or (vista == self.vista and not self.estado["cambiando"]):
            return
        prueba = list(cambios.values())[:self.quorum]
        self.seleccionar(prueba, vista)
        mensaje = self.firmas.firmar("NUEVA_VISTA", {"epoca": self.epoca, "vista": vista, "cambios": prueba})
        self.instalar_vista(mensaje)
        self.difundir(mensaje)

    def instalar_vista(self, mensaje):
        if not self.firmas.verificar(mensaje, "NUEVA_VISTA"):
            raise ValueError("Firma de nueva vista inválida")
        if mensaje["datos"].get("epoca", 0) != self.epoca:
            return
        vista = mensaje["datos"]["vista"]
        if mensaje["origen"] != self.coordinador(vista):
            raise ValueError("Nueva vista enviada por un coordinador incorrecto")
        if vista < self.vista or (vista == self.vista and not self.estado["cambiando"]):
            return
        historia, preparado = self.seleccionar(mensaje["datos"]["cambios"], vista)
        self.sincronizar(historia)
        # Si ya conocemos más commits, no retrocedemos ni recuperamos un bloqueo viejo.
        if preparado and preparado["propuesta"]["datos"]["secuencia"] <= self.db.ultimo()[0]:
            preparado = None
        self.estado.update(vista=vista, cambiando=False, propuesta=None,
                           prepare_local=None, commit_local=None, nueva_vista=mensaje,
                           preparado=preparado, cambio_local=None,
                           obligatoria=preparado["propuesta"]["datos"]["solicitud"] if preparado else None)
        self.prepares.clear()
        self.commits.clear()
        self.cambios = {v: m for v, m in self.cambios.items() if v >= vista}
        self.guardar()
        self.avance = time.monotonic()
        self.anunciar(f"Vista {vista}: coordinador N{self.coordinador()}")

    def retransmitir(self):
        with self.lock:
            campos = ("cambio_local",) if self.estado["cambiando"] else (
                "prepare_local", "commit_local", "nueva_vista")
            for campo in campos:
                if self.estado[campo]:
                    self.difundir(self.estado[campo])
            if self.id == self.coordinador() and self.estado["propuesta"] and not self.estado["cambiando"]:
                self.difundir(self.estado["propuesta"])
