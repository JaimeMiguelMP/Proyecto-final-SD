PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS sucursal (
    id INTEGER PRIMARY KEY, nombre TEXT NOT NULL,
    capacidad INTEGER NOT NULL CHECK(capacidad > 0),
    activa INTEGER NOT NULL DEFAULT 1 CHECK(activa IN (0,1))
);
CREATE TABLE IF NOT EXISTS articulo (
    id INTEGER PRIMARY KEY, nombre TEXT NOT NULL, categoria TEXT NOT NULL,
    precio_centavos INTEGER NOT NULL CHECK(precio_centavos > 0),
    version INTEGER NOT NULL DEFAULT 1 CHECK(version > 0)
);
CREATE TABLE IF NOT EXISTS unidad (
    id INTEGER PRIMARY KEY, articulo INTEGER NOT NULL REFERENCES articulo(id),
    serie TEXT NOT NULL UNIQUE, sucursal INTEGER NOT NULL REFERENCES sucursal(id),
    vendida INTEGER NOT NULL DEFAULT 0 CHECK(vendida IN (0,1)),
    version INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS cliente (
    id INTEGER PRIMARY KEY, nombre TEXT NOT NULL, correo TEXT NOT NULL UNIQUE,
    telefono TEXT NOT NULL, direccion TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS venta (
    id INTEGER PRIMARY KEY, unidad INTEGER NOT NULL UNIQUE REFERENCES unidad(id),
    cliente INTEGER NOT NULL REFERENCES cliente(id), guia TEXT NOT NULL UNIQUE,
    fecha TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS comprobante (
    id INTEGER PRIMARY KEY REFERENCES venta(id), datos TEXT NOT NULL
);
-- Un reintento conserva el resultado. El historial de consenso tiene su propia secuencia.
CREATE TABLE IF NOT EXISTS solicitud (
    id TEXT PRIMARY KEY, hash TEXT NOT NULL, resultado TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS historial (
    secuencia INTEGER PRIMARY KEY, hash TEXT NOT NULL, certificado TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS protocolo (
    clave TEXT PRIMARY KEY, valor TEXT NOT NULL
);
