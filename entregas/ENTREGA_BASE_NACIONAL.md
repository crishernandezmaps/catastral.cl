# Cómo entregamos la base predial nacional

Procedimiento para enviar «todo Chile» a un cliente, un socio o una persona relevante. Última revisión: 2026-12-14.

## 1. El archivo

| Qué | Dónde |
|---|---|
| Base predial nacional 2026S2 | `s3://siipredios/predios_2026s2/chile_predios_2026s2_completa.parquet` |
| Copia local | `46.224.221.33:/opt/pse3/data/predios_2026s2/chile_predios_2026s2_completa.parquet` |
| Versión vigente | 27-11-2026 (fix f19: `destino_desc` y `anio_const_*` al valor 2026S2); 2.861.249.737 bytes; 10.117.415 filas; 131 columnas; ~9,5 M con polígono |
| Diccionario de variables | `cotizaciones/lista_precios_2026-10-22/diccionario_variables_catastral_2026S2.pdf` (25-11; se regenera con `arma_diccionario_2026s2.py`) |

- **No** confundir con `chile_predios_2026s2.parquet` (12 columnas, solo polígono y rol).
- Sin nombres ni RUT de propietarios. Sin marca de agua (decisión de Cris: «mucho lío»).
- No trae metadato GeoParquet: el receptor declara EPSG:4326 al abrir.
- Antes de enviar, verificar que S3 y la .33 tengan el mismo tamaño y fecha (`aws s3 ls --profile 18o` y `ls -l` en la .33), y
  leer filas/columnas con pyarrow para que el correo diga las cifras reales.
- Si pse3 corrige la base 2026S2 después de una entrega pagada, el cliente recibe el parche sin costo (regla de Cris, caso GeoTax 02-12).

## 2. El enlace

| Duración | Cómo |
|---|---|
| 7 días (por defecto) | `aws s3 presign s3://siipredios/predios_2026s2/chile_predios_2026s2_completa.parquet --expires-in 604800 --profile 18o` (perfil local `18o`, endpoint Hetzner nbg1). Para renovar, otro presign; nunca credenciales S3 |
| 30 días (clientes pagados o entregas largas) | S3 de Hetzner no firma más de 7 días: copiar el objeto a `licencias/entregas/<ID>-<fecha>-<token aleatorio>/` con lectura pública y programar el borrado con un timer en la .33 (patrón `borra-entrega-jpb`, BY Estratégica 25-11) |

Probar el enlace antes de enviar: `curl -s -o /dev/null -w "%{http_code}" -r 0-0 "<enlace>"` debe dar 206.

Archivos extra (diccionario, transacciones, Excel) van en `s3://siipredios/licencias/entregas/<ID>-<fecha>/` con su propio presign.
El diccionario (41 KB) se adjunta al correo por `url` en Resend.

## 3. El correo

- Remitente `Cristian Hernández Milla <cris@tremen.tech>` para socios y personas de confianza; `cris@catastral.cl` para
  clientes y prospectos comerciales. Siempre CC `cris@tremen.tech` y `reply_to` al mismo remitente.
- Resend: con el conector (sesión de Claude) o `envia.py` en la 188 (llave en `/var/www/catastral.cl/.env`). Etiqueta
  `campana=acceso_interno` para socios; para ventas, la de la venta.
- Estructura (plantilla: `cotizaciones/dequienes_base_nacional_2026-12-14/arma_correo.py`):
  1. Saludo y para qué se entrega.
  2. Botón con el enlace y hasta cuándo sirve.
  3. «Qué contiene»: archivo, filas, comunas, columnas, polígonos, CRS, huella edificada vs lote, sin nombres ni RUT, versión.
  4. «Condiciones de uso» (ver 4).
  5. «Para abrirla»: DuckDB con httpfs sobre el enlace y Python con pandas/geopandas.
  6. Aviso del corte nuevo tras el reavalúo 2027.
- Copiar el texto y el HTML enviados a la carpeta de la entrega (`correo.txt`, `correo.html`).

## 4. Condiciones según quién recibe

| Receptor | Precio | Condiciones | Documento |
|---|---|---|---|
| Cliente comercial | 120 UF + IVA (precio GeoTax, 27-11); compra única del corte, sin suscripción | Uso interno del cliente; correcciones del corte sin costo; garantía 60 días desde «recibido conforme» | Propuesta + factura; registro en `entregas` y `seguimiento_contactos` |
| Socio con uso comercial (Dequienes) | Sin costo | Uso comercial permitido en sus productos y servicios; sin redistribuir ni revender el archivo tal cual; cita «Catastral.cl, base predial 2026S2 (datos SII)» | Solo el correo (sin convenio, decisión de Cris) |
| Socio de proyecto (Pedro Donoso) | Sin costo | Uso exclusivo del proyecto; no compartir fuera del equipo ni subir a repositorios | Solo el correo |
| Licencia gratuita (academia, Estado, ONG) | Sin costo | Cláusula 9 de los Términos; sin fines de lucro; identificación por registro + huella del archivo | Convenio `LIC-2026-xx` (`arma_convenio.py`), enlace junto al convenio; registro en `entregas` |

## 5. Registro

- Carpeta `cotizaciones/<receptor>_<fecha>/` con `README.md` (id de Resend, archivo, vencimiento, condiciones), `link.txt`,
  el script del correo y los archivos extra.
- Memoria del proyecto CATASTRAL: una entrada por entrega.
- Clientes y licencias: fila en `entregas` (postgres catastro-db) y en `seguimiento_contactos`; socios: no.

## 6. Historial

| Fecha | Receptor | Tipo | Enlace | Registro |
|---|---|---|---|---|
| 2026-10-07 | Déficit Cero (Karina Rodríguez, José Ignacio Selles) | Licencia gratuita nacional, LIC-2026-DC01 | Firmado 7 días, junto al convenio | `cotizaciones/deficit-cero_convenio_2026-10-07/`; `entregas` id 66 |
| 2026-11-04 | Pedro Donoso (socio, proyecto con la academia) | Socio de proyecto; + transacciones por rol y diccionario | Firmado 7 días (venció 11-11) | `cotizaciones/pdonoso_academia_2026-11-04/` |
| 2026-11-25 | GeoTax | Cliente, 120 UF + IVA, 4 componentes; parche v2 el 02-12 | Público con token, 30 días | `.33:/root/entrega_geotax/`; `seguimiento_contactos` 370 |
| 2026-12-14 | Víctor Tirreau, Dequienes (socio) | Socio con uso comercial permitido; diccionario adjunto | Firmado 7 días (vence 21-12) | `cotizaciones/dequienes_base_nacional_2026-12-14/`; Resend `01a275cf-d2b8-742e-a217-2f3496c209ec` |
