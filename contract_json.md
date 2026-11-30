# Contrato de Comunicación JSON (Puerto TCP 5000)

## Exclusión mutua de compras (Ricart–Agrawala)

- `RA_REQUEST` lleva `reloj` (marca de Lamport) y `solicitud` (ID único) en `datos`.
- `RA_REPLY` concede el permiso y lleva `reloj` y `solicitud`. Puede llegar en la misma conexión como respuesta o en una petición independiente con esos campos en `datos`. En ese último caso se responde `ACK`.
- `RA_DIFERIDO` confirma la recepción de `solicitud`, pero el permiso llega después mediante `RA_REPLY`.
- El maestro que coordina una compra pide permiso a todas las demás sucursales configuradas. Si falta alguna respuesta, se aborta la compra. El quórum de consenso se comprueba por separado después de obtener los permisos.

Cada mensaje intercambiado entre nodos es un objeto JSON en UTF-8 terminado con un salto de línea (`\n`).

Estructura base de los paquetes enviados:

```json
{"tipo": "<TIPO>", "origen_id": 1, "timestamp": "2026-12-01 09:00:00", "datos": {}}
```

## 1. Infraestructura, Elección Bully y Tolerancia a Fallas

- **`HEARTBEAT`**: Verificación periódica de disponibilidad cada 3 segundos (2 fallos consecutivos marcan caída).
  - Respuesta: `{"tipo": "HEARTBEAT_ACK", "origen_id": 2, "es_maestro": false}`
- **`QUIEN_ES_MAESTRO`**: Enviado por un nodo al iniciar o reconectarse para descubrir al coordinador activo.
  - Respuesta: `{"tipo": "MAESTRO_ACTUAL", "origen_id": 4, "maestro_id": 4}`
- **`ELECCION`**: Mensaje del algoritmo Bully enviado a nodos con `id > mi_id` (mayor capacidad).
  - Respuesta: `{"tipo": "OK_ELECCION", "origen_id": 4}`
- **`COORDINADOR`**: Anuncio del ganador de la elección Bully al resto del clúster.
  - Datos: `{"maestro_id": 4}`
  - Respuesta: `{"tipo": "ACK", "origen_id": 2}`

## 2. Consenso por Mayoría (Quórum >= 3 de 4)

- **`SOLICITUD_OPERACION`**: Un nodo seguidor reenvía una petición de escritura al maestro.
  - Datos: `{"operacion": "<OP>", "payload": {...}}`
  - Respuesta: `{"tipo": "RESULTADO_OPERACION", "exito": true, "detalle": "...", "resultado": {...}}`
- **`PROPUESTA_CONSENSO`**: El maestro inyecta `fecha` única en `payload` y solicita validación local (simulada con `ROLLBACK`) al resto de nodos activos.
  - Datos: `{"tx_id": "tx-a1b2c3d4", "operacion": "<OP>", "payload": {...}}`
  - Respuesta: `{"tipo": "VOTO_OK", "tx_id": "..."}` o `{"tipo": "VOTO_RECHAZO", "tx_id": "...", "motivo": "..."}`
- **`COMMIT`**: Al reunir al menos 3 votos (incluyendo el del maestro), se aplica el cambio en el maestro y se ordena el `COMMIT` en los participantes.
  - Datos: `{"tx_id": "tx-a1b2c3d4", "operacion": "<OP>", "payload": {...}}`
  - Respuesta: `{"tipo": "COMMIT_ACK", "tx_id": "..."}` o `{"tipo": "COMMIT_ERROR", "tx_id": "...", "detalle": "..."}`

## 3. Sincronización de Nodos Recuperados

- **`SOLICITUD_SYNC`**: Al arrancar o revivir, el nodo solicita la instantánea completa de las 5 tablas al maestro.
  - Respuesta: `{"tipo": "SYNC_DATA", "tablas": {"sucursal": [...], "articulo": [...], "cliente": [...], "unidad": [...], "venta": [...]}, "origen_id": 4}`

## 4. Operaciones de Negocio (`operacion` y campos de `payload`)

- **`AGREGAR_ARTICULO`**: `nombre`, `categoria`, `precio`, `series` (lista de números de serie únicos; se reparten proporcionalmente entre sucursales activas).
- **`CREAR_CLIENTE`**: `nombre`, `correo`, `telefono`, `direccion`.
- **`ACTUALIZAR_CLIENTE`**: `id_cliente`, `version_esperada`, `nombre`, `correo`, `telefono`, `direccion` (bloqueo optimista sobre `version`).
- **`COMPRAR_UNIDAD`**: `id_unidad`, `id_cliente`, `version_esperada` (el maestro fija `fecha` y cada nodo calcula la guía `IDARTICULO-SERIE-SUCURSAL-IDCLIENTE` de forma determinista).
- **`REDISTRIBUIR_CAIDA`**: `id_sucursal` (marca la sucursal como `CAIDA` y reasigna sus unidades `DISPONIBLE` a nodos activos respetando `capacidad_max`).
- **`DEVOLVER_ARTICULOS`**: `id_sucursal` (marca la sucursal como `ACTIVA` y devuelve a su `id_sucursal_origen` las unidades que sigan `DISPONIBLE`).
- **`PRUEBA_PING`**: Verificación rápida de quórum sin modificar tablas de negocio.
