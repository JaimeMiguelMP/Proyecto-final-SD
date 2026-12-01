"""
    Inicialización y carga de datos de demostración para la base SQLite local.

    Uso por línea de comandos:
        python3 init_db.py                  # Crea la BD si no existe
        python3 init_db.py --reset          # Borra y recrea la BD vacía
        python3 init_db.py --reset --demo   # Recrea la BD y precarga datos iniciales
"""

import json
import os
import sqlite3
import sys

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DB = os.path.join(BASE_DIR, "inventario.db")
DEFAULT_SCHEMA = os.path.join(BASE_DIR, "schema.sql")
DEFAULT_CONFIG = os.path.join(BASE_DIR, "directory.json")


def inicializar_bd(db_path=DEFAULT_DB, schema_path=DEFAULT_SCHEMA, reiniciar=False):
    """Crea la base SQLite aplicando schema.sql; opcionalmente elimina archivos previos."""
    if reiniciar:
        # En modo WAL, SQLite genera archivos auxiliares -wal y -shm que también deben limpiarse.
        for sufijo in ("", "-wal", "-shm"):
            ruta = db_path + sufijo
            if os.path.exists(ruta):
                os.remove(ruta)

    with open(schema_path, "r", encoding="utf-8") as f:
        schema_sql = f.read()

    conn = sqlite3.connect(db_path, timeout=10.0)
    try:
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.executescript(schema_sql)
        conn.commit()
    finally:
        conn.close()

    print(f"[*] Base de datos lista en: {db_path}")


def cargar_datos_demo(db_path=DEFAULT_DB, config_path=DEFAULT_CONFIG):
    """Precarga clientes, inventario inicial y una venta de muestra usando los modulos de negocio."""
    # Importaciones locales para evitar dependencia con db_manager.py
    from clientes import guardar_cliente
    from db_manager import BaseLocal
    from inventario import agregar_articulo
    from ventas import comprar_unidad

    with open(config_path, "r", encoding="utf-8") as f:
        directorio = {int(k): v for k, v in json.load(f).items()}

    base = BaseLocal(db_path, directorio)
    fecha = "2026-12-01 09:00:00" #Fecha simulada para la carga de datos demo

    with base.transaccion() as db:
        if db.execute("SELECT COUNT(*) FROM articulo").fetchone()[0] > 0:
            print("[*] La base ya contiene datos; se omite la carga demo.")
            return
        #Clientes de ejemplo para registrar ventas de muestra y pruebas de concurrencia
        c1 = guardar_cliente(
            db,
            {
                "nombre": "Ana Torres",
                "correo": "ana.torres@outlook.com",
                "telefono": "5512345678",
                "direccion": "Av. Universidad 3000, Coyoacan",
            },
            fecha,
        )
        guardar_cliente(
            db,
            {
                "nombre": "Carlos Mendoza",
                "correo": "carlos.mendoza@yahoo.com",
                "telefono": "5590785634",
                "direccion": "Av. Insurgentes Sur 1450, Benito Juarez",
            },
            fecha,
        )
        guardar_cliente(
            db,
            {
                "nombre": "Sofia Ramirez",
                "correo": "sofia.ramirez@gmail.com",
                "telefono": "5530003003",
                "direccion": "Calle Madero 45, Cuauhtemoc",
            },
            fecha,
        )

        # 8 unidades distribuidas proporcionalmente según la capacidad de cada sucursal (40, 50, 75, 100)
        agregar_articulo(
            db,
            {
                "nombre": "Laptop Pro 14",
                "categoria": "Computo",
                "precio": 18500.00,
                "series": ["LP01", "LP02", "LP03", "LP04"],
            },
            fecha,
        )
        agregar_articulo(
            db,
            {
                "nombre": "Teclado Mecanico",
                "categoria": "Perifericos",
                "precio": 1450.00,
                "series": ["TM01", "TM02", "TM03", "TM04"],
            },
            fecha,
        )
        # 1 unidad adicional para registrar una venta inicial de muestra con guía generada
        agregar_articulo(
            db,
            {
                "nombre": "Monitor 27 UHD",
                "categoria": "Pantallas",
                "precio": 6200.00,
                "series": ["MN01"],
            },
            fecha,
        )
        id_unidad_mn = db.execute("SELECT id_unidad FROM unidad WHERE serie = 'MN01'").fetchone()[0]
        comprar_unidad(
            db,
            {
                "id_unidad": id_unidad_mn, "id_cliente": c1["id_cliente"],
                "version_esperada": 1, "version_cliente_esperada": c1["version"],
            },
            fecha,
        )

    print("[*] Datos demo cargados: 3 clientes, 8 unidades disponibles (reparto proporcional) y 1 venta.")


if __name__ == "__main__":
    reiniciar_flag = "--reset" in sys.argv
    demo_flag = "--demo" in sys.argv
    inicializar_bd(reiniciar=reiniciar_flag)
    if demo_flag:
        cargar_datos_demo()
