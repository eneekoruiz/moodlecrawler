# Auditoría exigente: experimento Blood y ramas abiertas

Claude: en varios repositorios de Eneko puede haber ramas y PR abiertas de experimentos (p. ej. moodlecrawler reescrito en Blood, lenguaje pre-alfa de Anomaly) y de mantenimiento. No son versión final ni se fusionan sin auditoría.

Audita exigentemente cada una:
1. Qué cambia y qué problema real resuelve, con casos reales.
2. Si aporta valor medible frente a la versión actual (rendimiento, mantenimiento, coste, cuota) o es solo novedad.
3. Riesgos: madurez del lenguaje, compatibilidad, despliegue, seguridad, pérdida de funcionalidad.
4. Mejoras concretas: qué harías mejor, qué sobra, qué falta, con criterio de cierre verificable.
5. Veredicto por rama: fusionar, seguir probando, archivar o borrar, y por qué.

Contexto: el problema de base de datos de recordatorios/helen fue egress/cuota de Neon, no el lenguaje; no des por bueno reescribir producción en Blood sin demostrar que arregla eso. Producción sigue en TypeScript/Vercel salvo evidencia contraria.

Deja el resultado en Markdown en el repo que corresponda o en muse-config, para que Helen lo aplique sin perder reglas más nuevas.
