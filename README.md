# PulsoCare — Signos vitales en streaming desde MIMIC-IV

Cómo se levanta la plataforma mostrando **signos vitales reales** de pacientes de
MIMIC-IV, en **streaming**, sin cargar los millones de registros a la base de datos.

## Idea central

Cada paciente que se crea en la plataforma recibe un **`SUBJECT_ID` real de
MIMIC asignado al azar**. Ese `SUBJECT_ID` (columna ya presente en `PC_PACIENTE`)
es el **vínculo** que permite mostrarle datos clínicos reales:

```
Crear paciente en la plataforma
        │  Spring Boot asigna un SUBJECT_ID aleatorio del pool de MIMIC
        ▼
PC_PACIENTE (SUBJECT_ID = p.ej. 10023239)
        │
        ▼
[ replayer ] ─→ [ Kinesis ] ─→ [ Lambda ] ─→ [ Oracle ]
 simula el        bus de         evalúa         persiste la
 dispositivo      eventos        umbrales       lectura + alerta
```

- Los **signos vitales** (serie de tiempo) viajan por **Kinesis**, nunca entran
  por Oracle directamente.
- Oracle es el **sumidero** del histórico: guarda la lectura ya evaluada.
- Pacientes / catálogos se cargan aparte a Oracle (no son streaming).

## Archivos

| Archivo | Qué es |
|---|---|
| `extraer_pool_mimic.py` | Filtra `chartevents.csv` (1 pasada) y genera el pool liviano. |
| `signos_vitales_pool.csv` | Lecturas reales (subject_id; charttime; itemid; signo; valor; unidad). |
| `subjects_disponibles.csv` | 100 `subject_id` reales con signos vitales = pool de asignación. |
| `replayer.py` | Simula el dispositivo y reproduce las series a Kinesis (o consola). |
| `pacientes_demo.csv` | Mapeo de prueba paciente → subject_id (lo genera el replayer). |

## Signos vitales monitoreados (itemid de MIMIC)

| itemid | Signo vital | Unidad |
|---|---|---|
| 220045 | Frecuencia cardíaca | bpm |
| 220277 | Saturación O₂ (SpO₂) | % |
| 220210 | Frecuencia respiratoria | insp/min |
| 223762 | Temperatura | °C |
| 220179 | Presión arterial sistólica | mmHg |
| 220180 | Presión arterial diastólica | mmHg |

## Uso

```bash
# 1) Generar el pool (una sola vez)
python3 extraer_pool_mimic.py

# 2a) Demo local en consola (crea 2 pacientes con subject aleatorio)
python3 replayer.py

# 2b) Enviar a Kinesis reproduciendo los pacientes REALES de la plataforma
#     (los obtiene del backend via GET /api/pacientes, con su subject_id)
python3 replayer.py --pacientes-api https://tu-api.execute-api.us-east-1.amazonaws.com \
                    --destino kinesis --stream pulsocare-signos-vitales \
                    --region us-east-1 --intervalo 1 --loop

# 2c) Alternativa offline: mapeo propio de pacientes desde un CSV
python3 replayer.py --pacientes pacientes.csv --destino kinesis --loop
```

Fuente de pacientes (prioridad): `--pacientes CSV` > `--pacientes-api URL` >
demo. Otras opciones: `--demo-n N` (cuántos pacientes demo si no se pasa ninguna
fuente), `--intervalo` (segundos entre rondas), `--loop` (repetir al agotar).

## La regla de asignación va en Spring Boot

`asignar_subject()` en `replayer.py` es la **referencia** de la lógica que se
implementa en el backend: al crear un paciente sin `SUBJECT_ID`, se le asigna uno
**aleatorio** del pool, prefiriendo los aún no usados para que cada paciente
muestre una trayectoria distinta. (La regla de negocio vive en Spring Boot, no en
la base de datos.)
