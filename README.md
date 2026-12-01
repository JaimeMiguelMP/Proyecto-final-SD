# Sistema de Inventario Distribuido (4 Nodos)

Sistema distribuido de gestión de inventario, clientes y ventas implementado exclusivamente con la **biblioteca estándar de Python 3** y **SQLite (modo WAL)** sobre un clúster de 4 máquinas virtuales Debian.

## Arquitectura y topología

| Nodo | Alias | IP estática | Capacidad máx. | Rol / Prioridad Bully |
| :---: | :---: | :---: | :---: | :--- |
| 1 | `nodo1` | `192.168.1.171` | 40 | Sucursal (menor prioridad) |
| 2 | `nodo2` | `192.168.1.172` | 50 | Sucursal |
| 3 | `nodo3` | `192.168.1.173` | 75 | Sucursal (asume liderazgo si cae `nodo4`) |
| 4 | `nodo4` | `192.168.1.174` | 100 | Mayor capacidad — **Maestro inicial** |

- **Comunicación:** Sockets TCP en el puerto `5000` con mensajes JSON por línea (ver `contract_json.md`).
- **Elección de maestro:** Algoritmo **Bully** alineado con la capacidad de cada sucursal.
- **Consenso:** Mayoría estricta (**quórum 3 de 4 nodos**) coordinada por el maestro; las evidencias de elecciones, votos y commits se registran en el archivo externo `consenso.log` (fuera de SQLite).
- **Concurrencia y consistencia:** Bloqueo inmediato en SQLite (`BEGIN IMMEDIATE`), serialización de propuestas en el maestro (`consenso_lock`) y **bloqueo optimista** por `version` en compras y actualizaciones de clientes.
- **Tolerancia a fallas:** Detección por *heartbeats*, redistribución proporcional de inventario al caer una sucursal, sincronización total (`SOLICITUD_SYNC`) al reconectarse y retorno de las unidades `DISPONIBLE` a su `id_sucursal_origen`.

El maestro informa éxito cuando recibe confirmaciones de guardado de una mayoría,
no solo votos. Si falta un COMMIT o su respuesta, intenta reparar la réplica con
una copia completa; si no puede, la deja pendiente y no utiliza sus votos hasta
actualizarla. Si no alcanza las confirmaciones necesarias, muestra **PENDIENTE**
y no acepta otra escritura hasta recuperar esa mayoría. La operación puede estar
guardada: hay que consultar su resultado antes de repetirla.

La sincronización sigue una sola secuencia bajo el lock del maestro: exportar,
enviar, importar y recibir confirmación. Durante ella esperan las escrituras; el
nodo que se incorpora no vota ni envía operaciones hasta quedar sincronizado.
La copia incluye los contadores internos de SQLite para conservar los próximos
IDs. La elección finaliza al recibir el anuncio del coordinador; un anuncio
repetido del mismo maestro no borra votos de operaciones en curso.

Los reintentos pendientes se mantienen en memoria. Esta corrección cubre pérdidas
de mensajes y recuperación durante la ejecución; no incorpora un registro
distribuido persistente para resolver operaciones pendientes tras un reinicio
total del clúster.

## Mapa de archivos

| Capa | Archivo | Responsabilidad |
| :--- | :--- | :--- |
| **Configuración y BD** | `directory.json` | Directorio estático de nodos, IPs y capacidades máximas. |
| | `schema.sql` | Esquema relacional de las 5 tablas (`sucursal`, `articulo`, `unidad`, `cliente`, `venta`). |
| | `init_db.py` | Creación, reinicio (`--reset`) y carga de datos iniciales de demostración (`--demo`). |
| | `db_manager.py` | Conexiones SQLite WAL/ACID, `exportar_bd()` e `importar_bd()`. |
| | `validaciones.py` | Reglas compartidas de texto, correo, teléfono, precio, series, IDs y versiones. |
| **Reglas de negocio** | `asignacion_inventario.py` | Selección proporcional de sucursal según mayor porcentaje de espacio libre. |
| | `inventario.py` | Alta de artículos/unidades por lista de series y consulta de disponibles. |
| | `clientes.py` | Consulta, alta y edición de clientes con control optimista por `version`. |
| | `ventas.py` | Compra atómica con exclusión mutua y guía `IDARTICULO-SERIE-SUCURSAL-IDCLIENTE`. |
| | `redistribucion.py` | Redistribución por caída (`REDISTRIBUIR_CAIDA`) y retorno a origen (`DEVOLVER_ARTICULOS`). |
| **Red e interfaz** | `cluster.py` | Servidor TCP, *heartbeats*, algoritmo Bully, quórum `3/4` y escritura en `consenso.log`. |
| | `logica_inventario.py` | Puente de *callbacks* entre `cluster.py` y SQLite (validación por `ROLLBACK`, commits y consultas). |
| | `cli_app.py` | Menú interactivo de consola y punto de entrada de cada sucursal. |
| **Documentación** | `contract_json.md` | Especificación de paquetes JSON del puerto TCP 5000. |

## Requisitos previos

No se requieren librerías externas de Python (`pip`). En cada nodo del clúster únicamente debe estar instalado **Python 3** y **SQLite 3**. Si alguno no está presente en Debian, instalarlo como administrador (`root`):

```bash
apt update
apt install -y python3 sqlite3
```

## Despliegue y ejecución

1. **Distribuir los archivos en todos los nodos:** copiar todos los archivos fuente del proyecto (`.py`, `schema.sql` y `directory.json`) en el directorio de trabajo de cada una de las 4 máquinas virtuales, verificando que todas compartan exactamente la misma configuración de red en `directory.json` y tengan conectividad por el puerto TCP `5000`.

2. **Inicializar la base de datos en cada nodo:** desde la carpeta del proyecto en cada VM, crear la base limpia (con datos iniciales de demostración opcionales mediante `--demo`) y eliminar bitácoras previas si existieran:

```bash
rm -f consenso.log
python3 init_db.py --reset --demo
```

3. **Ejecutar cada sucursal:** iniciar la aplicación de consola en cada uno de los 4 nodos:

```bash
python3 cli_app.py
```

Al actualizar, detener los cuatro programas y reemplazar el código en las cuatro
VMs, incluyendo `validaciones.py`. Después reiniciar con `python3 cli_app.py`.
No es necesario borrar la base de datos. Las compras ahora incluyen la versión
del cliente mostrado en el resumen; actualizar todos los nodos evita mezclar
solicitudes antiguas sin ese campo con el código nuevo.
La sincronización también requiere la misma versión en todas las VMs: usa los
mensajes `APLICAR_SYNC`, `SYNC_ACK` y `SYNC_COMPLETA`.

Las entradas incorrectas muestran el motivo y permiten volver a escribirlas.
Los límites de cada campo se documentan en `contract_json.md`. Las tablas envuelven
las celdas largas en varias líneas para mantener su ancho sin cortar información.

Los listados de inventario, productos, clientes, sucursales y ventas muestran ocho
registros por página. `s` avanza y `a` retrocede; cada control aparece solo cuando
hay una página en esa dirección. Enter termina el listado. Una consulta que cabe
en una página no pide una pausa adicional.

Al comprar o editar un cliente, se puede navegar y escribir directamente el ID
del registro que se desea seleccionar. Enter cancela la selección. Los IDs se
validan contra el listado completo; no es necesario recorrer las páginas si ya
se conoce el ID. En compras solo se ofrecen unidades de sucursales activas.

La opción **11. Actualizar producto** permite editar nombre, categoría y precio
desde cualquier sucursal. Muestra un resumen y pide confirmación; la operación
`ACTUALIZAR_ARTICULO` pasa por la misma votación y replicación que las ventas.
También se pueden seleccionar productos agotados. Las series y ubicaciones de
las unidades no se modifican en este formulario.

Cada edición comprueba la versión del producto. Si otra sucursal lo editó, se
rechaza el formulario anterior. Cuando cambian sus datos, se incrementa además
la versión de las unidades disponibles: una compra que había mostrado el precio
anterior debe consultar el inventario y confirmar de nuevo. Si la compra se
confirma primero, la edición posterior conserva el nombre y el precio que se
guardaron en esa venta. Una edición sin cambios no incrementa las versiones.

Al arrancar, las bases anteriores reciben automáticamente los campos de nombre y
precio del artículo vendido. Las ventas existentes se completan con el catálogo
disponible en ese momento; los valores anteriores que nunca se guardaron no se
pueden reconstruir. Las siguientes ventas conservan esos datos aunque se edite el
catálogo. Para actualizar, reemplazar también `schema.sql` en las cuatro VMs y
conservar `inventario.db`; no ejecutar `--reset`.

## Escenarios de verificación rápida

1. **Reparto proporcional:** Opción `3` en `nodo1` dando de alta un artículo con 4 series (`MI01,MI02,MI03,MI04`); verificar distribución en opción `2` y `4` desde otro nodo.
2. **Exclusión mutua (bloqueo optimista):** Abrir opción `1` en dos nodos sobre la misma unidad, confirmar en el primero (emite guía) y confirmar en el segundo (rechazada por cambio de versión).
3. **Caída y retorno de sucursal:** Detener `nodo2` (opción `0`); comprobar redistribución en `nodo1`/`nodo4` y, al volver a arrancar `nodo2`, verificar que sus unidades disponibles regresan a `S. Actual = 2`.
4. **Caída de maestro (Bully):** Detener `nodo4`; `nodo3` asume liderazgo y redistribuye el inventario de `nodo4`. Al reiniciar `nodo4`, sincroniza cambios, recupera liderazgo y recobra sus unidades disponibles.
5. **Pérdida de quórum y bitácora:** Con 2 nodos abajo, ejecutar opción `9` (`PRUEBA_PING`) para validar el rechazo por falta de mayoría (`2/4`) e inspeccionar opción `10` (`consenso.log`).
