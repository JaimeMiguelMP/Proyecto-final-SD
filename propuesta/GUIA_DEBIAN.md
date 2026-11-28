# Pasar y arrancar el nodo en Debian 12

Copia **todo el contenido de `propuesta/enviar/`: `arrancar.py` y `interno/`**.
La misma carpeta sirve para todas las máquinas. No copies datos de otra VM.

## 1. Dependencia, una vez en cada Debian

Entra como administrador con la contraseña de root:

```bash
su -
apt update
apt install python3-cryptography
exit
```

Python 3.11 de Debian 12 es suficiente. No se necesita pip ni venv.
No copies `.venv` de Windows. La instalación puede requerir Internet o un
repositorio accesible; después el clúster funciona en la LAN.

Para las fechas, si todavía no hay un servicio NTP configurado, root puede usar:

```bash
apt install systemd-timesyncd
timedatectl set-ntp true
timedatectl status
```

Si usas chrony u otro NTP, conserva ése. Perder Internet no detiene el consenso:
las fechas pueden perder precisión, pero no deciden el orden del registro.

## 2. Red

Todas las VMs deben usar el mismo segmento virtual de VMware, por ejemplo el mismo
NAT o red personalizada. Cada una debe tener una IP diferente. Para consultarla:

```bash
hostname -I
```

Se necesita TCP 5000 y 5001 entre VMs y multicast IPv4 `239.255.42.99:45454/UDP`.
Si hay firewall, permite esos puertos dentro del laboratorio. El switch debe
admitir multicast. Con varias tarjetas, revisa que la ruta multicast salga por
la interfaz compartida del laboratorio.

## 3. Copiar desde PowerShell

```powershell
cd "D:\Clases\Sistemas Dsitribuidos\Proyecto\Proyecto-final-SD\propuesta"
scp -r ".\enviar\arrancar.py" ".\enviar\interno" sebastian@192.168.144.10:/home/sebastian/
scp -r ".\enviar\arrancar.py" ".\enviar\interno" sebastian@192.168.144.11:/home/sebastian/
scp -r ".\enviar\arrancar.py" ".\enviar\interno" sebastian@192.168.144.12:/home/sebastian/
scp -r ".\enviar\arrancar.py" ".\enviar\interno" sebastian@192.168.144.13:/home/sebastian/
```

SCP necesita SSH disponible en Debian, como ya está en tu laboratorio. En otra
red sustituyes los destinos; el programa no tiene grabadas esas direcciones.

## 4. Arrancar

Como `sebastian`, en cada VM:

```bash
cd /home/sebastian
python3 arrancar.py
```

**Laboratorio nuevo:** inicia primero una VM. Después de buscar en la LAN pregunta
`¿Crear un clúster nuevo? [s/N]`: responde `s` sólo en esa primera VM. Después
ejecuta el mismo comando en las demás. Si aún no encuentran al primero, responde
`N` para esperar. No crees otro clúster por una desconexión.

Los IDs N2, N3, N4… se asignan por orden de incorporación. El coordinador inicial
es N1, cualquiera que sea su IP. Las operaciones de negocio esperan hasta tener
al menos cuatro votantes, necesarios para tolerar una falla bizantina.

**Tus nodos existentes:** conserva `datos/`. No se crea otro clúster ni se cambian
los IDs. Actualiza el programa en los cuatro antes de volver a operar.

`interno/` ya viene incluido y visible en Git. El programa guarda identidad,
configuración, historial y SQLite en `datos/`. No borres esas carpetas después
de arrancar. El código es idéntico entre las VMs; sus datos locales son diferentes.

## 5. Comprobarlo

1. En `estado`, verifica cuatro votantes, quórum tres y el mismo coordinador.
2. En `crear`, registra un cliente con correo y teléfono válidos.
3. En `agregar`, registra un artículo con varias series distintas.
4. Desde otra VM, consulta `clientes`, `inventario` y `sucursales`.
5. En `comprar`, selecciona unidad y cliente; revisa el resumen y confirma.
6. En `guias`, consulta el comprobante desde otra sucursal.
7. Detén el coordinador con `salir`; los tres restantes deben elegir otro y continuar.
8. Vuelve a iniciarlo con `python3 arrancar.py`: conserva su ID y recupera el registro.

En `productos` puedes consultar el catálogo, incluso productos agotados.
`editar_producto` permite cambiar nombre, categoría y precio; Enter conserva un
campo. Revisa el resumen y confirma con `s`. Si otro nodo modifica ese producto
antes de guardar, se pide consultarlo otra vez. Una compra con un resumen anterior
a una edición también se rechaza: vuelve a seleccionar la unidad y confirma el
precio actualizado. Las ventas ya confirmadas conservan su comprobante.

Una quinta VM recibe `arrancar.py` e `interno/` y usa el mismo comando. Después del alta certificada,
`estado` mostrará cinco votantes y quórum cuatro. No se editan IP, ID ni lista de
miembros. Debe seguir disponible un quórum del grupo anterior para autorizar el alta.

## 6. Actualizar y reiniciar

Detén los nodos con `salir`, sustituye **`arrancar.py` e `interno/`** y vuelve a iniciarlos.
Conserva `datos/`. No copies identidades entre VMs ni
borres el historial para actualizar.

La versión para editar productos añade la columna de versión automáticamente.
Actualiza las cuatro VMs antes de volver a operar para que todas validen igual;
no necesitas ejecutar SQL ni crear una base nueva.

Si una IP cambia por DHCP, reinicia el programa: se anuncia la dirección nueva
conservando el ID. Una instalación sin sus datos se considera una máquina nueva.

## Problemas frecuentes

- **Falta cryptography:** instala `python3-cryptography` como root.
- **Puerto ocupado:** detén la copia anterior. No ejecutes dos nodos en la misma VM.
- **No encuentra clúster:** inicia primero uno; revisa segmento virtual, rutas,
  multicast y puertos. No crees otro para reparar una desconexión.
- **Varios clústeres:** se iniciaron laboratorios separados. No se fusionan;
  utiliza segmentos virtuales diferentes.
- **Sin quórum:** recupera suficientes votantes existentes. Con cuatro nodos, dos
  desconectados impiden confirmar operaciones y altas; no se simula éxito.
- **Elección en curso:** en Debian el encabezado se refresca automáticamente al
  terminar la elección, incluso dentro de un listado o formulario. Con tres de
  cuatro nodos disponibles debe completarse si pueden comunicarse; comprueba
  `estado` para consultar la vista y el quórum del nodo. Mientras esté pendiente,
  `Candidato: N4` todavía no significa que N4 sea el coordinador acordado.
- **Un nodo sigue en elección y los otros funcionan:** conserva `datos/`, detén
  los programas y actualiza `arrancar.py` e `interno/` en todas las VMs. La versión actual
  recupera una vista adelantada mediante mensajes firmados y quórum, también al
  reiniciar. Arranca al menos tres de los cuatro votantes y permite que se sincronicen.
  Si persiste, copia las líneas de `estado` de N2 y de un nodo que funcione; no
  borres bases, claves ni metadatos de votos para intentar forzar la elección.
- **Resultado indeterminado:** utiliza `reintentar`, que conserva la petición
  original. Las consultas no reemplazan una compra pendiente.

La admisión automática supone una LAN controlada con VMs del equipo. La arquitectura
y los límites están en [README.md](README.md).
