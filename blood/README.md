# moodlecrawler en Blood — experimento desechable

**No es versión final ni sustituye al crawler Python.** Rama de prueba
(`experimento/blood-cli`) para juzgar si Blood aporta valor real aquí.
No fusionar sin auditoría (ver `docs/auditoria-blood.md`).

## Qué hace

La parte local de moodlecrawler, reescrita en Blood 0.0.28
(https://github.com/anomalyco/blood, pre-alfa sin compatibilidad antes de 1.0):

```sh
export PATH="$HOME/.blood/bin:$PATH"
cd blood
blood test && blood check && blood lint
blood run -- index <directorio> [db.sqlite]  # recursivo, defecto moodlecrawler_blood.sqlite
blood run -- list [db.sqlite]
blood run -- clean-name 'Tema: 1?.pdf'
```

- `index` recorre el árbol, calcula BLAKE3 (`std.hash`, ojo: cripto/hash de
  Blood sin auditar, no producción; el Python anuncia SHA-256), tamaño y
  nombre saneado, y hace upsert en SQLite (`sql.sqlite`) contando
  nuevos/cambiados/sin cambios entre pasadas.
- `clean-name` es equivalente reducido de `clean_name()` del Python:
  ilegales de Windows y controles a `_`, reservados con prefijo `_`,
  sin puntos finales, máximo 120 bytes. No hace unquote ni NFC.

## Qué NO hace (y por qué)

- **Selenium/SSO de eGela y descarga: fuera.** Blood no tiene Selenium ni
  navegador headless, y su TLS/cripto están sin auditar; meter credenciales
  LDAP ahí sería irresponsable. Eso sigue en
  `legacy_crawlers/refactored_crawler.py`.
- Sin borrado de ficheros desaparecidos, sin reanudar, sin concurrencia,
  sin Windows probado.

## Resultados honestos (2026-12-31, Linux x86-64, Blood 0.0.28)

- Instalación con el instalador oficial (SHA-256 verificado por el propio
  instalador): OK.
- `blood test`: 2/2. `blood check`: OK. `blood lint`: 0 hallazgos.
- Prueba real con carpeta de ejemplo (2 ficheros, uno anidado):
  1ª pasada `nuevos 2`; 2ª `sin cambios 2`; tras tocar un fichero,
  `cambiados 1, sin cambios 1`. `list` y la SQLite verificadas por fuera.
- `blood build` a binario nativo: OK pero lento, **2 min 21 s** para
  5,2 MB; el binario responde (`clean-name` verificado).
- Fricción de agente: diagnósticos muy buenos (nombran el arreglo), pero
  capacidades/grants de paquetes y ownership explícita cuestan varias
  iteraciones; la skill empaquetada es imprescindible porque ningún modelo
  trae Blood de entrenamiento.

## Veredicto provisional

Como CLI local desechable funciona y el flujo test/check/lint es serio.
Valor real frente a Python hoy: dudoso — binario único y tipos/efectos a
cambio de pre-alfa, ecosistema mínimo y build lento. Que lo audite Claude
antes de decidir nada.
