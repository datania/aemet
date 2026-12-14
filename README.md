# Datos AEMET ⛅

Datos de la API de AEMET, a un archivo de distancia. Este repositorio contiene scripts para exportar datos de algunos de los endpoints disponibles en la [API de AEMET](https://opendata.aemet.es/dist/index.html).


## 🛠️ Configuración

Para ejecutar los scripts en local, necesitas `uv` y una [clave de AEMET OpenData](https://opendata.aemet.es/centrodedescargas/inicio) en la variable de entorno `AEMET_API_TOKEN`.

Si la API devuelve un 401, comprueba la vigencia de la clave. [AEMET está retirando las claves sin caducidad](https://opendata.aemet.es/centrodedescargas/novedades). Las nuevas duran tres meses. Al renovarla, actualiza también el secreto `AEMET_API_TOKEN` de GitHub Actions.

## 🚀 Uso

La forma más fácil de lanzar los scripts es usando `uvx`.

```bash
uvx "git+https://github.com/datania/aemet"
```

Tienes acceso a los siguientes comandos:

```bash
usage: aemet [-h] {estaciones,valores-climatologicos} ...

Export AEMET climate data

positional arguments:
  {estaciones,valores-climatologicos}
                        Available commands
    estaciones          Fetch and save station information
    valores-climatologicos
                        Fetch and save climate data

options:
  -h, --help            show this help message and exit

Examples:
  aemet estaciones -o data
  aemet valores-climatologicos --start 2025-01-01 --end 2025-01-31 -o data
```

Si quieres ejecutar el script y tienes el repositorio en local, basta con hacer:

```bash
make estaciones
make valores-climatologicos
```

Checkea `data/raw` mientras que se ejecuta para ver los archivos descargados!

## 📄 Licencia

MIT.
