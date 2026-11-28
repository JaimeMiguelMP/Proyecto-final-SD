"""Arranque del nodo: python3 arrancar.py. Requiere la carpeta interno/."""
import sys
from pathlib import Path

sys.dont_write_bytecode = True
BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE / "interno"))
from entrada import main

if __name__ == "__main__":
    try:
        main(BASE, automatico=True)
    except (KeyboardInterrupt, EOFError):
        print("\nFinalizado. Los datos se conservan.")
    except (OSError, ValueError, KeyError) as error:
        print(f"No se pudo iniciar: {error}", file=sys.stderr)
        raise SystemExit(1)
