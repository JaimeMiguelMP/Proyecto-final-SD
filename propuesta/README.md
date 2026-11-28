# Qué copiar a las máquinas virtuales

**Copia TODO el contenido de `propuesta/enviar/`: `arrancar.py` y la carpeta
`interno/`.** Es la misma entrega para todas las VMs y está incluida en Git.
Los archivos Python son texto legible: tus compañeros pueden abrirlos, estudiar
el código y ejecutarlo sin generar un paquete ni extraer un ZIP.

```text
propuesta/
    interno/              <- código fuente separado por módulos
    arrancar.py           <- entrada del código fuente
    empaquetar.py          <- actualiza la copia de enviar/
    enviar/
        arrancar.py       <- se ejecuta en la VM
        interno/          <- todos sus módulos y esquema SQL, visibles en Git
    pruebas/
    README.md
    GUIA_DEBIAN.md
```

La propuesta está publicada en `codex/propuesta-inventario`, con el
[PR #2](https://github.com/JaimeMiguelMP/Proyecto-final-SD/pull/2) para incorporarla
a `main`. Mientras ese PR esté pendiente, los compañeros pueden clonar esa rama
y arrancar directamente desde
`Proyecto-final-SD/propuesta/enviar/`, después de instalar
`python3-cryptography` como explica la guía de Debian:

```bash
git clone --branch codex/propuesta-inventario https://github.com/JaimeMiguelMP/Proyecto-final-SD.git
cd Proyecto-final-SD/propuesta/enviar
python3 arrancar.py
```

Cuando la propuesta esté integrada en `main`, se puede omitir
`--branch codex/propuesta-inventario` al clonar.

Para copiar la entrega desde tu PC a las VMs actuales, detén antes los programas
con `salir` y usa PowerShell:

```powershell
cd "D:\Clases\Sistemas Dsitribuidos\Proyecto\Proyecto-final-SD\propuesta"
scp -r ".\enviar\arrancar.py" ".\enviar\interno" sebastian@192.168.144.10:/home/sebastian/
scp -r ".\enviar\arrancar.py" ".\enviar\interno" sebastian@192.168.144.11:/home/sebastian/
scp -r ".\enviar\arrancar.py" ".\enviar\interno" sebastian@192.168.144.12:/home/sebastian/
scp -r ".\enviar\arrancar.py" ".\enviar\interno" sebastian@192.168.144.13:/home/sebastian/
```

Estas IP sólo son destinos de transferencia. El programa descubre el clúster en
la LAN y no depende de ese prefijo. Dentro de cada Debian quedará:

```text
/home/sebastian/
    arrancar.py
    interno/
    datos/                <- se crea localmente; nunca se copia entre VMs
```

```bash
cd /home/sebastian
python3 arrancar.py
```

**Al actualizar conserva `datos/` y sustituye sólo `arrancar.py` e `interno/`.**
Cada VM conserva así su identidad y su historial. Las claves, las bases, los
respaldos y `.venv/` están excluidos de Git. El respaldo mínimo de las claves
antiguas queda en `respaldo_local/`; las copias obsoletas se eliminaron.
Los archivos originales de los compañeros siguen fuera de `propuesta/`.

## Primer arranque y actualización

Para un laboratorio nuevo, inicia primero una VM y responde `s` a
`¿Crear un clúster nuevo?`. Será N1, con cualquier IP que le haya asignado la red.
Después inicia las demás: buscan el clúster y solicitan su incorporación sin pedir
IP ni ID. Si todavía no encuentran al primero, elige `N` para esperar.
No crees varios clústeres independientes en la misma LAN.

Las altas se procesan de una en una. Durante la preparación con uno, dos o tres
nodos no se permiten operaciones de negocio; **hacen falta al menos cuatro nodos
para tolerar una falla bizantina**. Esta preparación se hace con máquinas confiables.
Los IDs se asignan en el orden de incorporación, no por el último número de la IP.

Para tus VMs que ya tienen datos: detén los cuatro programas con `salir`, copia
el mismo entregable a las cuatro y vuelve a ejecutarlo. Cada VM conserva su ID,
clave e historial anterior. Si N1 era `.10`, seguirá siendo N1; el coordinador
actual depende también de las elecciones que ya hayan ocurrido.

Una quinta VM recibe el mismo `arrancar.py` junto con `interno/`: sincroniza, se incorpora por consenso
y **también vota**. Una VM que vuelve después de una caída recupera su identidad
y sus operaciones pendientes; no se registra otra vez.

La instalación paso a paso está en [GUIA_DEBIAN.md](GUIA_DEBIAN.md).

## Arquitectura explicada

Cada sucursal ejecuta el mismo servidor, consola, PBFT y una réplica SQLite.
El maestro es un **rol de coordinador**, no un programa distinto instalado en una
máquina especial. Las solicitudes llegan desde cualquier sucursal al grupo y el
coordinador las propone en orden. Las réplicas comprueban, votan y ejecutan la misma
operación determinista después de obtener un certificado válido.

```text
Consola de cualquier sucursal
            |
     Solicitud firmada
            |
 Coordinador + réplicas votantes
    PROPUESTA -> PREPARE -> COMMIT
            |
 Registro certificado + transacción SQLite en cada réplica
            |
 Respuestas firmadas coincidentes -> resultado en consola
```

| Módulo | Responsabilidad |
|---|---|
| `arrancar.py` fuente | Entrada única, dependencia y exportación del entregable. |
| `empaquetar.py` | Herramientas del PC para generar la entrega; no se envía a Debian. |
| `descubrimiento.py` | IP local, identidad persistente, multicast, retos firmados y sincronización inicial. |
| `membresia.py` | Prueba de posesión de clave, altas válidas y quórums. |
| `comun.py` | TCP/JSON por línea, serialización estable, hashes y firmas Ed25519. |
| `nodo.py` | Servidor, FIFO, monitoreo, recuperación y difusión automática. |
| `consenso.py` | PBFT didáctico, certificados, épocas y cambio de vista. |
| `almacen.py`, `esquema.sql` | Inventario, clientes, ventas, guías y transacciones SQLite. |
| `cliente.py` | Reintentos con el mismo ID y comprobación de f+1 respuestas. |
| `interfaz.py`, `validacion.py` | Menús, paginación, validación y confirmación de compra. |

### Direcciones e identidad

La IP se obtiene de la interfaz elegida por la ruta multicast del sistema operativo.
No se supone una máscara `/24`, no se recorren todas las direcciones y no se busca
específicamente `192.168.144.*`. Las VMs deben tener conectividad dentro de la LAN
del laboratorio y el switch virtual debe permitir multicast IPv4.

Se usa `239.255.42.99:45454/UDP`, con TTL 1; la transferencia de registros usa
`5001/TCP` y el inventario `5000/TCP`. Los puertos son iguales en todas las VMs,
porque cada una tiene su propia IP.

`datos/identidad.key` se genera una vez en cada VM. Su clave pública identifica
la instalación; el grupo asigna un ID numérico permanente. `datos/mi_nodo.json`
guarda ID, clave pública e IP. Al reiniciar después de un cambio de IP se conserva
el ID y se anuncia la dirección nueva. No hace falta editar los JSON.
El cambio de interfaz/IP con el proceso en marcha requiere reiniciarlo.

Una vista pendiente se conserva al reiniciar: no se borra la identidad para
resolver una elección. Si un nodo quedó adelantado respecto a sus pares, solicita
ayuda firmada para una vista futura compatible con sus votos guardados. Un par
acepta ser candidato y, cuando hacen falta más apoyos, se adjunta también su voto
firmado. El cambio sólo se instala con el certificado de quórum habitual y conserva
las operaciones preparadas. Se limita la frecuencia de estas ayudas. Sin quórum
disponible, los temporizadores retransmiten la petición y no incrementan la vista
indefinidamente. Es una extensión didáctica de recuperación, no un borrado de votos.

Un anuncio no concede votos ni modifica inventario. Lleva una firma y se confirma
con un reto TCP nuevo antes de actualizar rutas. El clúster original se conserva
como ancla; las claves nuevas deben aparecer en altas certificadas.

### Incorporación de nuevos votantes

1. La máquina genera su propia clave y descubre a las sucursales existentes.
2. Descarga el génesis y el historial. Verifica firmas, secuencias, hashes y quórums
   de cada época. No copia una base SQLite recibida de una sola máquina.
3. Firma un alta que prueba posesión de su clave y conocimiento de un prefijo
   certificado del historial.
4. El coordinador propone `INCORPORAR_NODO`. El **grupo anterior** debe certificarla.
5. La transacción inserta la sucursal y el certificado. Esa secuencia es la barrera
   final de la época anterior; la siguiente utiliza el grupo ampliado.
6. La máquina aplica el historial hasta su alta y comienza a votar. No vota durante
   la sincronización. Cada alta inicia una nueva época con vista cero.

Los certificados guardan la época. Se conservan claves y quórum de cada composición
histórica: agregar N5 no invalida las firmas que certificaron operaciones con N1–N4.
Al reiniciar se reconstruye la composición desde el registro, incluso si la caída
ocurrió justo después de confirmar un alta. Los votos de una época cerrada no
pueden decidir otra operación.

Para `n` votantes: `f = floor((n-1)/3)` y `quórum = n-f`.

| Votantes | Fallas máximas f | Votos PREPARE y votos COMMIT necesarios |
|---:|---:|---:|
| 4 | 1 | 3 |
| 5 | 1 | 4 |
| 6 | 1 | 5 |
| 7 | 2 | 5 |
| 8 | 2 | 6 |

Debe seguir respondiendo un quórum. Una caída **no elimina automáticamente a ese
votante ni reduce el quórum**: hacerlo por una sospecha de red permitiría decisiones
contradictorias. Se pueden redistribuir sus unidades por consenso, cambiar de
coordinador e incorporar máquinas mientras quede quórum. No se implementa expulsión
de votantes ni sustitución de una identidad perdida conservando su mismo ID.

### Inventario, concurrencia y ACID

- **Distribución:** se elige la sucursal activa con mayor espacio libre por unidad;
  empates por ID. Se pueden ingresar artículos desde cualquier VM.
- **Clientes:** cualquier sucursal consulta y actualiza la lista replicada. La
  versión detecta cambios concurrentes.
- **Exclusión mutua:** FIFO y el registro secuencial producen un orden común. La
  compra usa además una actualización condicional por disponibilidad y versión;
  una segunda compra de esa unidad se rechaza.
- **Edición de productos:** `editar_producto` cambia nombre, categoría y precio
  con consenso y control de versión. Mantiene ID, series, sucursales y cantidades.
  Una edición también invalida los resúmenes pendientes de las unidades disponibles.
  Si se confirma primero la compra, su comprobante conserva el precio original;
  si se confirma primero la edición, una compra con la versión anterior se rechaza
  para revisar el resumen y confirmar de nuevo.
- **Guía:** se guarda `IDARTICULO-SERIE-SUCURSAL-IDCLIENTE`, comprobante, dirección y
  precio de la venta. La unidad queda vendida en todas las réplicas.
- **Falla de sucursal:** observaciones firmadas suficientes permiten acordar el
  cambio de estado y reasignar unidades. Si falta espacio quedan pendientes,
  conservadas en el registro.
- **Falla del maestro:** el cambio de vista exige pruebas del quórum y conserva
  operaciones preparadas. Un timeout sólo dispara una sospecha.
- **Replicación activa:** todas las réplicas ejecutan lo certificado. SQLite usa
  transacciones, claves foráneas, restricciones, WAL y `synchronous=FULL`.
  Operación, resultado e historial se confirman juntos en cada réplica.
- **Reintentos:** el ID original evita duplicados al perderse una respuesta. Un
  timeout significa resultado indeterminado; se utiliza `reintentar`.

La atomicidad es por operación; la consistencia depende de reglas y restricciones;
el registro común y las transacciones locales aíslan compras concurrentes; SQLite
y el registro firmado proporcionan durabilidad bajo las garantías del disco.
Una partición sin quórum no puede confirmar escrituras.

NTP se configura en Debian para las fechas. El orden, las elecciones y la exclusión
mutua usan secuencias, vistas y relojes monotónicos: no dependen de Internet ni de
relojes idénticos. No se necesita Dijkstra–Scholten para un servicio permanente.

### Consola

| Apartado | Comandos | Uso |
|---|---|---|
| Ventas y envíos | `comprar`, `guias` | Seleccionar unidad y cliente, confirmar y consultar comprobantes. |
| Clientes | `clientes`, `crear`, `editar` | Consultar, registrar o actualizar clientes compartidos. |
| Inventario | `inventario`, `productos`, `agregar`, `editar_producto`, `sucursales` | Consultar unidades y catálogo, editar productos, ingresar series y revisar capacidad. |
| Estado y pruebas | `estado`, `pruebas`, `reintentar` | Ver coordinador/época/quórum, simular fallas y resolver pendientes. |

Elige un número o escribe el comando. `ayuda comprar` explica su uso; `volver`,
`menu` y `0` recuperan el menú; `cancelar` sale de un formulario y `salir` detiene
el nodo conservando datos. Los listados tienen páginas. No se muestran IP ni JSON
en el flujo normal. La compra pide confirmación con `s` y después muestra comprobante,
guía y existencias. Se revalida disponibilidad y versión del cliente en el servidor.

La navegación muestra sólo acciones disponibles: `n: siguiente` si hay una página
posterior y `p: anterior` si hay una previa. Una lista de una sola página sólo pide
Enter para volver; el ID se solicita únicamente al seleccionar un registro.
En selecciones Enter cancela, mientras que en consultas vuelve al menú anterior.
Cancelar un formulario o rechazar una confirmación regresa directamente al menú,
sin un Enter adicional. `Detener este nodo (salir)` se muestra en el menú principal
para distinguir apagar el servicio de volver desde una pantalla.

En la consola interactiva de Debian, el encabezado se refresca mientras esperas
o escribes: al terminar la elección cambia a `Coordinador N...` sin salir del
listado ni borrar el formulario. No requiere pulsar Enter para actualizarlo.
En una salida redirigida se mantiene el comportamiento de texto normal.

En `estado`, una elección pendiente muestra **Candidato**, **Vista solicitada**,
los cambios de vista recibidos y cuántos nodos respondieron al último sondeo.
**Coordinador** y **Vista acordada** se muestran cuando el nodo ya instaló la vista.
Los historiales que ya coinciden con el prefijo certificado local no se vuelven a
verificar criptográficamente en cada latido; cualquier extensión sí se verifica
antes de importarla.

### Cómo leer el código y explicar los hilos

El arranque queda separado de la preparación del PC. `almacen.py` tiene un método
de negocio por operación: `agregar_articulo`, `actualizar_articulo`, `comprar`,
`guardar_cliente`, etc. `operar` sólo valida y elige el método; `aplicar` reúne la
operación, su resultado y el historial en una transacción. Los formularios de alta
y edición comparten `datos_articulo` para usar las mismas validaciones.

| Trabajo concurrente | Dónde se ve | Protección |
|---|---|---|
| Recibir conexiones | `Servidor` / `Conexion` | Un hilo por conexión; las firmas se comprueban antes de procesar. |
| Proponer solicitudes | Hilo `N#-cola`, `procesar_cola` | Cola FIFO y un único registro PBFT ordenado. |
| Detectar fallas y recuperar | Hilo `N#-monitor`, `monitorear` | Certificados de quórum; `reencolar_pendientes` y `limpiar_pendientes` separan tareas. |
| Enviar mensajes | Grupo de hilos `N#-red` | Esperas de red en paralelo, fuera del bloqueo PBFT. |
| Registrar datos | `Almacen.lock`, `BEGIN IMMEDIATE` | RLock y transacción local; la versión detecta resúmenes y ediciones antiguos. |
| Guardar/reintentar desde la consola | `solicitudes_locales_lock` | Protege los archivos de solicitudes entre hilos de esa VM. |

Los hilos permiten que la red y el monitor sigan funcionando mientras alguien
rellena un formulario. No se retiene un bloqueo distribuido durante la captura
humana: al confirmar se envía la versión leída. La exclusión entre sucursales se
consigue con el orden común de PBFT; un `Lock` de Python por sí solo sólo protege
la memoria de una VM.

Al actualizar, se añade automáticamente `articulo.version`, con valor inicial 1,
sin borrar bases ni claves. El formato 3 añade `version_articulo` al inventario y
exige versiones de unidad, cliente y producto al comprar. Los formatos anteriores
conservan sus respuestas al reproducir el historial o reintentar una petición.
Los comprobantes existentes permanecen intactos; las ventas antiguas que aún no
tenían instantánea se fijan antes de la primera edición de su producto.

Detén y actualiza **todos** los nodos antes de utilizar la edición: deben ejecutar
las mismas reglas de validación. El comando de arranque continúa siendo
`python3 arrancar.py` y se copia únicamente el entregable universal.

## Regenerar el entregable desde el código fuente

Después de modificar módulos, desde `propuesta/` en el PC:

```powershell
python -B -c "from arrancar import crear_universal; crear_universal('enviar')"
```

El generado no contiene claves, inventario, configuraciones por IP, pruebas, guías
ni entornos virtuales. Dos exportaciones del mismo código producen los mismos bytes.
El respaldo mínimo de la preparación antigua queda en `respaldo_local/`.
`enviar/` contiene el lanzador y sus módulos de ejecución, sin claves privadas.

## Límites y verificación

La admisión automática se limita a una **LAN aislada con VMs administradas por el
equipo**. La primera conexión fija el clúster por confianza inicial; multicast y
una clave recién generada no prueban que un desconocido pertenezca a la empresa.
Un despliegue abierto necesitaría autorización de altas, una CA y controles contra
identidades falsas. PBFT supone que los miembros admitidos respetan el límite `f`
en cada época; no impide admitir demasiados participantes maliciosos. La preparación
con menos de cuatro nodos es confiable.

La ampliación por épocas es didáctica, con una sola secuencia en curso y sin bajas;
no es una biblioteca BFT auditada para producción. Se transfieren historiales
completos, con máximo 8 MiB por mensaje. Escalar mucho exige checkpoints, transferencia
por bloques y optimizar la difusión. Agregar nodos aumenta capacidad y redundancia,
y también el costo del consenso; no garantiza mayor rendimiento.

La comunicación sigue TCP/JSON por línea del primer entregable; no invoca el antiguo
`nodo_mensajeria.py`. Si el docente exige reutilizar ese archivo específico, hace
falta adaptar el transporte a su API real.

Pruebas con bases independientes, firmas y TCP real:

```powershell
.\.venv\Scripts\python.exe -B -m unittest discover -s pruebas -v
```

Se comprueban negocio, compras concurrentes, reintentos, votos alterados, recuperación,
altas hasta siete votantes, épocas cerradas, génesis estable y multicast aislado en
loopback. Estas pruebas locales no sustituyen comprobar switch, firewall y red de las VMs.

Referencias: [PBFT, Castro y Liskov](https://publications.csail.mit.edu/lcs/pubs/pdf/MIT-LCS-TM-595.pdf),
[BFT-SMaRt](https://github.com/bft-smart/library) y
[membresía BFT](https://publications.csail.mit.edu/abstracts/abstracts05/rodrigo2/rodrigo2.html).
