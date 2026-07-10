# ==========================================================================
# PulsoCare - replayer de signos vitales (productor -> Kinesis)
# Imagen para una instancia AWS independiente que emula el dispositivo medico.
# ==========================================================================
FROM python:3.12-slim

WORKDIR /app

# Dependencias primero (cachea la capa mientras no cambie requirements.txt).
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Solo el replayer y el pool de datos MIMIC (no el dataset physionet completo
# ni los mapeos de pacientes generados por entorno).
COPY replayer.py .
COPY signos_vitales_pool.csv subjects_disponibles.csv ./

# Las credenciales de AWS las provee el rol de instancia (LabRole) del EC2.
# Por defecto corre en modo consola (sin AWS); el compose pasa los args de Kinesis.
ENTRYPOINT ["python", "replayer.py"]
CMD ["--destino", "consola"]
