# MoodleCrawler · Descargador Incremental de Apuntes eGela

Herramienta de línea de comandos en Python para la descarga automatizada, indexación y sincronización incremental de materiales docentes desde eGela (Moodle de la UPV/EHU).

- **Documentación de arquitectura:** [DeepWiki - moodlecrawler](https://deepwiki.com/eneekoruiz/moodlecrawler)

## Propósito y Valor Técnico

Automatiza la tediosa tarea de revisar asignatura por asignatura en la plataforma universitaria para descargar presentaciones, ejercicios y PDFs, garantizando que el estudiante mantenga una copia local sincronizada y actualizada en todo momento.

- **Autenticación SSO / CAS Automatizada:** Inicia sesión de forma desatendida a través del sistema corporativo de autenticación LDAP / CAS de la universidad mediante un navegador Chromium headless gobernado por Selenium WebDriver.
- **Sincronización incremental:** lo que ya tienes igual no se vuelve a guardar. `crawler.py` compara la huella SHA-256 de cada recurso con las que guarda en SQLite; `refactored_crawler.py`, la versión sencilla, compara el tamaño o el contenido con lo que hay en la carpeta.
- **Qué ha cambiado:** `apuntes.py` dice qué archivos de una carpeta son nuevos, han cambiado o ya no están desde la última vez, vengan de donde vengan.
- **Normalización y Estructura Limpia:** Mapea automáticamente la estructura de categorías, temas y carpetas del aula virtual a un árbol de directorios local saneado, eliminando caracteres incompatibles con el sistema de archivos de Windows y Linux.

## Stack Técnico

- **Lenguaje:** Python 3.10+
- **Automatización Web:** Selenium WebDriver, ChromeDriver / Chromium
- **Persistencia de Estado:** SQLite

## Puesta en Marcha Local

### Prerrequisitos

- Python 3.10+
- Navegador Google Chrome o Chromium instalado

### Instalación y Ejecución

```bash
git clone https://github.com/eneekoruiz/moodlecrawler.git
cd moodlecrawler

python -m venv .venv
source .venv/bin/activate  # En Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Configurar credenciales corporativas mediante variables de entorno
export EGELA_USER="tu-usuario-ldap"
export EGELA_PASS="tu-contraseña-ldap"
# En PowerShell:
# $env:EGELA_USER="tu-usuario-ldap"; $env:EGELA_PASS="tu-contraseña-ldap"

# Las direcciones de tus asignaturas, una por línea
echo "https://egela.ehu.eus/course/view.php?id=12345" > cursos.txt

# La versión sencilla
python legacy_crawlers/refactored_crawler.py
# O la completa, con huellas en SQLite y reintentos
python legacy_crawlers/crawler.py

# Qué hay de nuevo en una carpeta
python apuntes.py CARPETA
```

### Pruebas

```bash
python -m unittest discover -s tests
```
