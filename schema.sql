-- ============================================================================
-- Esquema relacional SQLite para el Sistema de Inventario Distribuido (4 nodos)
-- Cada sucursal mantiene una réplica local completa de estas 5 tablas.
-- La bitácora de elecciones y consenso se almacena fuera de la BD (consenso.log).
-- ============================================================================

PRAGMA foreign_keys = ON;

-- 1. Sucursales (nodos del clúster)
-- El id_sucursal coincide con la prioridad del algoritmo Bully y la capacidad:
-- nodo1 (40) < nodo2 (50) < nodo3 (75) < nodo4 (100, maestro inicial).
CREATE TABLE IF NOT EXISTS sucursal (
    id_sucursal   INTEGER PRIMARY KEY,
    alias         TEXT NOT NULL UNIQUE,
    ip            TEXT NOT NULL UNIQUE,
    capacidad_max INTEGER NOT NULL CHECK (capacidad_max > 0),
    estado        TEXT NOT NULL DEFAULT 'ACTIVA' CHECK (estado IN ('ACTIVA', 'CAIDA'))
);

-- 2. Catálogo general de artículos
CREATE TABLE IF NOT EXISTS articulo (
    id_articulo INTEGER PRIMARY KEY AUTOINCREMENT,
    nombre      TEXT NOT NULL,
    categoria   TEXT NOT NULL,
    precio      REAL NOT NULL CHECK (precio > 0),
    version     INTEGER NOT NULL DEFAULT 1,
    activo      INTEGER NOT NULL DEFAULT 1 CHECK (activo IN (0, 1)) 
);

-- 3. Unidades físicas distribuidas en sucursales
-- - id_sucursal_origen: sucursal de origen de la unidad (permite retornarla al revivir).
-- - id_sucursal_actual: ubicación actual (cambia temporalmente si su origen cae).
-- - version: contador para control de concurrencia por bloqueo optimista.
CREATE TABLE IF NOT EXISTS unidad (
    id_unidad          INTEGER PRIMARY KEY AUTOINCREMENT,
    id_articulo        INTEGER NOT NULL,
    serie              TEXT NOT NULL UNIQUE,
    id_sucursal_origen INTEGER NOT NULL,
    id_sucursal_actual INTEGER NOT NULL,
    estado             TEXT NOT NULL DEFAULT 'DISPONIBLE' CHECK (estado IN ('DISPONIBLE', 'VENDIDO')),
    version            INTEGER NOT NULL DEFAULT 1,
    FOREIGN KEY (id_articulo) REFERENCES articulo(id_articulo),
    FOREIGN KEY (id_sucursal_origen) REFERENCES sucursal(id_sucursal),
    FOREIGN KEY (id_sucursal_actual) REFERENCES sucursal(id_sucursal)
);

-- 4. Lista distribuida de clientes
-- Incluye columna 'version' para evitar pérdida de actualizaciones.
CREATE TABLE IF NOT EXISTS cliente (
    id_cliente     INTEGER PRIMARY KEY AUTOINCREMENT,
    nombre         TEXT NOT NULL,
    correo         TEXT NOT NULL UNIQUE,
    telefono       TEXT NOT NULL,
    direccion      TEXT NOT NULL,
    version        INTEGER NOT NULL DEFAULT 1,
    actualizado_en TEXT NOT NULL
);

-- 5. Registro de ventas y guías de envío
-- Restricción UNIQUE en id_unidad para impedir doble venta a nivel de BD.
-- Formato de guía: IDARTICULO-SERIE-SUCURSAL-IDCLIENTE
CREATE TABLE IF NOT EXISTS venta (
    id_venta    INTEGER PRIMARY KEY AUTOINCREMENT,
    id_cliente  INTEGER NOT NULL,
    id_unidad   INTEGER NOT NULL UNIQUE,
    codigo_guia TEXT NOT NULL UNIQUE,
    fecha_venta TEXT NOT NULL,
    articulo_nombre TEXT,
    precio_unitario REAL CHECK (precio_unitario > 0),
    FOREIGN KEY (id_cliente) REFERENCES cliente(id_cliente),
    FOREIGN KEY (id_unidad) REFERENCES unidad(id_unidad)
);

-- Configuración inicial de las 4 sucursales (alineada con directory.json)
INSERT OR IGNORE INTO sucursal (id_sucursal, alias, ip, capacidad_max, estado) VALUES
    (1, 'nodo1', '192.168.1.171', 40, 'ACTIVA'),
    (2, 'nodo2', '192.168.1.172', 50, 'ACTIVA'),
    (3, 'nodo3', '192.168.1.173', 75, 'ACTIVA'),
    (4, 'nodo4', '192.168.1.174', 100, 'ACTIVA');
