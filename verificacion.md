Ejercicio práctico para aplicar los conceptos aprendidos.
Ejercicio: Configurar monitoreo completo en un DAG

Verificación: 
¿Qué métricas son más importantes para monitorear en un pipeline de datos?
¿Cómo decidirías entre enviar alertas por email vs Slack vs SMS?

Respuestas:

1. ¿Qué métricas son más importantes para monitorear en un pipeline de datos?

Las más importantes son:
- Duración de ejecución, para detectar lentitud o cuellos de botella
- Tasa de éxito o error, para asegurar calidad del proceso
- Volumen de datos procesados, para detectar datos faltantes o anomalías
- Cumplimiento de SLA, para garantizar compromisos con el negocio

2. ¿Cómo decidirías entre enviar alertas por email vs Slack vs SMS?
- Email: para reportes y notificaciones no urgentes
- Slack: para alertas operativas que requieren atención rápida
- SMS / PagerDuty: solo para incidentes críticos que requieren acción inmediata

Regla general: mientras más crítico el problema, más directo debe ser el canal.