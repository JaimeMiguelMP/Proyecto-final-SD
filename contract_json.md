# Contrato de Comunicación JSON (Puerto TCP 5000)

Cada mensaje intercambiado entre nodos es un objeto JSON en UTF-8 terminado con un salto de línea (`\n`).

Estructura base de los paquetes enviados:

```json
{"tipo": "<TIPO>", "origen_id": 1, "timestamp": "2026-12-01 09:00:00", "datos": {}}
```

## 1. Infraestructura, Elección Bully y Tolerancia a Fallas

- **`HEARTBEAT`**: Verificación periódica de disponibilidad cada 3 segundos (2 fallos consecutivos marcan caída).
  - Respuesta: `{"tipo": "HEARTBEAT_ACK", "origen_id": 2, "es_maestro": false, "sincronizado": true, "listo": false}`. `listo` indica si ese nodo puede coordinar escrituras.
- **`QUIEN_ES_MAESTRO`**: Enviado por un nodo al iniciar o reconectarse para descubrir al coordinador activo.
  - Respuesta: `{"tipo": "MAESTRO_ACTUAL", "origen_id": 4, "maestro_id": 4}`
- **`ELECCION`**: Mensaje del algoritmo Bully enviado a nodos con `id > mi_id` (mayor capacidad).
  - Respuesta: `{"tipo": "OK_ELECCION", "origen_id": 4}`
- **`COORDINADOR`**: Anuncio posterior a recuperar el estado en una mayoría.
  - Datos: `{"maestro_id": 4, "balota": [2, 4], "indice": 10, "huella": "..."}`
  - Respuesta: `{"tipo": "ACK", "origen_id": 2}`

## 2. Consenso por Mayoría (Quórum >= 3 de 4)

- **`SOLICITUD_OPERACION`**: Un nodo seguidor reenvía una petición de escritura al maestro.
  - Datos: `{"operacion": "<OP>", "payload": {...}}`
  - Respuesta: `{"tipo": "RESULTADO_OPERACION", "exito": true, "detalle": "...", "resultado": {...}}`
- **`PROPUESTA_CONSENSO`**: El maestro inyecta `fecha` única en `payload` y solicita validación local (simulada con `ROLLBACK`) al resto de nodos activos.
  - Datos: `{"tx_id": "...", "operacion": "<OP>", "payload": {...}, "balota": [2, 4], "indice_base": 10, "huella_base": "..."}`. La réplica solo vota si tiene ese mismo estado y no prometió otra elección.
  - Respuesta: `{"tipo": "VOTO_OK", "tx_id": "..."}` o `{"tipo": "VOTO_RECHAZO", "tx_id": "...", "motivo": "..."}`
- **`COMMIT`**: Tras reunir 3 votos, el maestro guarda la operación y su índice en una transacción, y envía la instantánea resultante para que los demás acepten exactamente los mismos datos.
  - Datos: `{"tx_id": "...", "balota": [2, 4], "tablas": {...}}`
  - Respuesta: `{"tipo": "COMMIT_ACK", "tx_id": "..."}` o `{"tipo": "COMMIT_ERROR", "tx_id": "...", "detalle": "..."}`

El maestro comprueba el `tx_id` y el `origen_id` de cada `VOTO_OK` y `COMMIT_ACK`.
Solo informa éxito tras reunir confirmaciones de guardado de una mayoría. Un
`SYNC_ACK` también confirma la reparación mediante una copia que incluye la
operación. Las réplicas pendientes no votan hasta ser reparadas. Si no se alcanza
esa mayoría, se informa un resultado pendiente y se retienen nuevas escrituras
hasta recuperar el estado por mayoría; no se anuncia una cancelación de lo ya guardado.

- **`PREPARAR_LIDER`**: El candidato propone una balota `[ronda, ID]`, ordenada primero por ronda y luego por ID.
  - Datos: `{"balota": [2, 4]}`.
  - La réplica guarda su promesa antes de contestar y responde `PROMESA` con su instantánea, incluyendo `_estado`. Una balota anterior obtiene `RECHAZO` con el estado de control.
  - Con mayoría, el candidato selecciona el mayor índice aceptado; ante empate, la mayor balota aceptada. Confirma esa misma instantánea por mayoría antes de atender escrituras. No toma como confirmado un estado solo porque tenga un número mayor.

## 3. Sincronización de Nodos Recuperados

- **`SOLICITUD_SYNC`**: Al arrancar o revivir, el nodo pide al maestro que le envíe una copia completa. Mientras espera, no vota ni envía escrituras. No retiene su lock local mientras espera la red.
  - El maestro mantiene su lock de escrituras y envía `APLICAR_SYNC` al solicitante.
  - Respuesta final: `{"tipo": "SYNC_COMPLETA", "origen_id": 4}` o `SYNC_ERROR`.
- **`APLICAR_SYNC`**: El maestro envía las 5 tablas y los contadores de IDs internos.
  - Datos: `{"balota": [2, 4], "tablas": {"sucursal": [...], "articulo": [...], "cliente": [...], "unidad": [...], "venta": [...], "_secuencias": [{"name": "cliente", "seq": 3}], "_estado": {"promesa": [2, 4], "aceptada": [2, 4], "indice": 10, "huella": "..."}}}`
  - La réplica comprueba elección, índice y contenido dentro de la transacción. Rechaza balotas anteriores, índices inferiores y contenidos diferentes para una misma balota e índice; una balota posterior puede resolver un estado pendiente durante la recuperación.
  - Tras importar confirma con `{"tipo": "SYNC_ACK", "origen_id": 2}`. Ante un rechazo responde `SYNC_ERROR` con el estado de control. Los duplicados válidos son idempotentes.
  - El lock impide intercalar escrituras durante el intercambio normal; el control persistente rechaza también copias que lleguen tarde después de un timeout.

La misma copia repara un COMMIT o su ACK perdido, sin volver a ejecutar la venta.
Se reintenta antes de otra operación y durante los heartbeats. Es necesario
actualizar los cuatro programas juntos; la respuesta antigua `SYNC_DATA` ya no
se utiliza.

## 4. Operaciones de Negocio (`operacion` y campos de `payload`)

- **`AGREGAR_ARTICULO`**: `nombre`, `categoria`, `precio`, `series` (lista de números de serie únicos; se reparten proporcionalmente entre sucursales activas).
- **`ACTUALIZAR_ARTICULO`**: `id_articulo`, `version_esperada`, `nombre`, `categoria`, `precio`. Se comprueba la versión del catálogo antes de editar. Si hay cambios, se incrementan su versión y las de las unidades disponibles, invalidando resúmenes de compra anteriores. Las unidades vendidas conservan su versión y el nombre/precio guardados en su venta.
- **`CREAR_CLIENTE`**: `nombre`, `correo`, `telefono`, `direccion`.
- **`ACTUALIZAR_CLIENTE`**: `id_cliente`, `version_esperada`, `nombre`, `correo`, `telefono`, `direccion` (bloqueo optimista sobre `version`).
- **`COMPRAR_UNIDAD`**: `id_unidad`, `id_cliente`, `version_esperada`, `version_cliente_esperada`. Las dos versiones son obligatorias: si cambia la unidad o el cliente del resumen, se rechaza la compra para revisar los datos. El maestro fija `fecha` y calcula la guía `IDARTICULO-SERIE-SUCURSAL-IDCLIENTE`; la instantánea aceptada conserva exactamente esa guía en las réplicas.
- **`REDISTRIBUIR_CAIDA`**: `id_sucursal` (marca la sucursal como `CAIDA` y reasigna sus unidades `DISPONIBLE` a nodos activos respetando `capacidad_max`).
- **`DEVOLVER_ARTICULOS`**: `id_sucursal` (marca la sucursal como `ACTIVA` y devuelve a su `id_sucursal_origen` las unidades que sigan `DISPONIBLE`).
- **`PRUEBA_PING`**: Verificación rápida de quórum sin modificar tablas de negocio.

El campo `telefono` se envía como texto de 7 a 15 dígitos, con `+` inicial opcional
para la lada (ej. `5512345678` o `+525512345678`). Se valida al crear y actualizar.

La consola y las funciones de negocio comparten `validaciones.py`. Las solicitudes
recibidas de otros nodos también deben cumplir estas reglas:

- Nombre de cliente o artículo: texto obligatorio de hasta 80 caracteres.
- Categoría: texto obligatorio de hasta 60 caracteres. Dirección: hasta 200.
- Correo: formato válido, hasta 120 caracteres; se guarda en minúsculas y no se
  permite usarlo en dos clientes distintos.
- Precio: mayor que cero, hasta `999999999.99` y como máximo dos decimales.
  Se rechazan valores infinitos, notación exponencial y decimales de más.
- Series: lista no vacía; cada serie tiene hasta 40 caracteres, sin espacios ni
  guiones. No se omiten entradas vacías y no se permiten series repetidas.
- Los textos no pueden contener saltos de línea ni caracteres de control.
- IDs y versiones: enteros positivos. El `payload` debe ser un objeto JSON.

La tabla `venta` incluye `articulo_nombre` y `precio_unitario`, capturados en la
misma transacción de la compra. Esos valores no se toman del catálogo actual al
consultar el historial. La base agrega los campos automáticamente al arrancar si
faltan; también completa esos datos al importar copias con el formato anterior.
