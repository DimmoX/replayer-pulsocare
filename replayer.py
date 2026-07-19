#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PulsoCare — Replayer de signos vitales (simulador de dispositivo -> Kinesis)
============================================================================

Hace de cuenta que es el dispositivo medico pegado a cada paciente: toma las
lecturas REALES de MIMIC (pool generado por extraer_pool_mimic.py) y las va
"soltando" como si se midieran en este momento.

  [ replayer ]  ->  [ Kinesis ]  ->  [ Lambda ]  ->  [ Oracle ]
   PRODUCTOR        bus eventos      consumidor      persistencia

Cada paciente de la plataforma tiene un subject_id real asignado (ver
asignar_subject() — esa misma regla va en Spring Boot). El replayer reproduce,
para cada paciente, la serie real del subject que tenga asignado.

Modos de destino:
  --destino consola   (por defecto) imprime los eventos JSON, para probar local.
  --destino kinesis   envia a un Data Stream de Kinesis (requiere boto3).

Ejemplos:
  # Demo rapida: crea 2 pacientes con subject aleatorio y los reproduce en consola
  python3 replayer.py

  # Usar un mapeo propio de pacientes -> subject_id y enviar a Kinesis
  python3 replayer.py --pacientes pacientes.csv --destino kinesis \
                      --stream pulsocare-signos-vitales --intervalo 1 --loop
"""

import argparse
import csv
import json
import os
import random
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone

AQUI = os.path.dirname(__file__)
POOL = os.path.join(AQUI, "signos_vitales_pool.csv")
SUBJECTS = os.path.join(AQUI, "subjects_disponibles.csv")
PACIENTES_DEMO = os.path.join(AQUI, "pacientes_demo.csv")

# itemid -> (signo, unidad) para reconstruir metadatos si hiciera falta
ITEM_A_SIGNO = {
    "220045": ("Frecuencia cardiaca", "bpm"),
    "220277": ("Saturacion de oxigeno (SpO2)", "%"),
    "220210": ("Frecuencia respiratoria", "insp/min"),
    "223762": ("Temperatura", "C"),
    "220179": ("Presion arterial sistolica", "mmHg"),
    "220180": ("Presion arterial diastolica", "mmHg"),
    # Los dos parametros que completan NEWS2. No son itemid de MIMIC: se derivan en
    # extraer_pool_mimic.py de varias filas de texto (los tres componentes del
    # Glasgow, y el dispositivo de oxigeno) y llegan aqui ya numericos.
    "GCS": ("Nivel de conciencia (Glasgow)", "pts"),
    "O2SUP": ("Oxigeno suplementario", "s/n"),
}


def cargar_subjects_disponibles():
    """Lee la lista de subject_id reales que tienen signos vitales (el pool)."""
    subs = []
    with open(SUBJECTS, "r", encoding="utf-8", newline="") as f:
        r = csv.DictReader(f, delimiter=";")
        for fila in r:
            subs.append(fila["subject_id"])
    return subs


def asignar_subject(disponibles, ya_usados):
    """REGLA DE ASIGNACION (la misma que ira en Spring Boot al crear un paciente):
    toma un subject_id ALEATORIO del pool de MIMIC, prefiriendo los que aun no se
    han usado para que cada paciente muestre una trayectoria distinta. Si ya se
    usaron todos, reutiliza al azar."""
    libres = [s for s in disponibles if s not in ya_usados]
    if libres:
        return random.choice(libres)
    return random.choice(disponibles)


def crear_pacientes_demo(n):
    """Simula que la plataforma crea N pacientes, asignando subject_id aleatorio.
    Guarda pacientes_demo.csv para poder repetir la misma corrida."""
    disponibles = cargar_subjects_disponibles()
    usados = set()
    pacientes = []
    for i in range(1, n + 1):
        sub = asignar_subject(disponibles, usados)
        usados.add(sub)
        pacientes.append((str(i), sub))
    with open(PACIENTES_DEMO, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["id_paciente", "subject_id"])
        w.writerows(pacientes)
    print("Pacientes demo creados (id_paciente -> subject_id asignado al azar):")
    for pid, sub in pacientes:
        print("  paciente %s -> subject %s" % (pid, sub))
    print("Guardado en: %s\n" % PACIENTES_DEMO)
    return pacientes


def cargar_pacientes(ruta):
    """Lee el mapeo paciente -> subject_id (en produccion saldria de PC_PACIENTE)."""
    pacientes = []
    with open(ruta, "r", encoding="utf-8", newline="") as f:
        r = csv.DictReader(f, delimiter=";")
        for fila in r:
            pacientes.append((fila["id_paciente"], fila["subject_id"]))
    return pacientes


def cargar_pacientes_api(base_url, intentos=10, espera_seg=6):
    """Obtiene los pacientes REALES de la plataforma via GET {base_url}/api/pacientes.
    Cada paciente ya trae su subject_id asignado (PC_PACIENTE.SUBJECT_ID), asi que
    el replayer reproduce exactamente los pacientes que existen en Oracle.

    Reintenta porque este es el primer paso del arranque: si el backend todavia no
    esta listo (la instancia acaba de reiniciar) o tiene un hipo pasajero, rendirse al
    primer intento mata el contenedor y deja de fluir la ingesta. Con ~1 minuto de
    margen se cubre el arranque; si aun asi no responde, se sale y la politica
    restart de Docker vuelve a intentarlo."""
    # soloMonitoreados=true: el backend excluye a los pacientes dados de alta, asi que
    # el replayer deja de generarles lecturas en cuanto el admin cierra su monitoreo.
    url = base_url.rstrip("/") + "/api/pacientes?soloMonitoreados=true"

    # El gateway exige autenticacion. Este proceso no tiene usuario detras ni puede
    # completar un login en B2C, asi que se identifica con una clave de servicio que
    # solo habilita esta consulta. Si falta, el backend responde 401 y el replayer
    # reintenta (y termina saliendo) en vez de quedarse sin pacientes en silencio.
    cabeceras = {}
    clave = os.environ.get("SERVICE_API_KEY", "").strip()
    if clave:
        cabeceras["X-Api-Key"] = clave
    datos = None
    ultimo_error = None
    for intento in range(1, intentos + 1):
        try:
            peticion = urllib.request.Request(url, headers=cabeceras)
            with urllib.request.urlopen(peticion, timeout=15) as resp:
                datos = json.load(resp)
            break
        except (urllib.error.URLError, urllib.error.HTTPError, ValueError) as e:
            ultimo_error = e
            print("El backend no respondio en %s (intento %d/%d): %s" % (url, intento, intentos, e))
            if intento < intentos:
                time.sleep(espera_seg)
    if datos is None:
        raise SystemExit("No se pudo obtener los pacientes desde %s tras %d intentos: %s"
                         % (url, intentos, ultimo_error))

    pacientes = []
    for p in datos:
        pid, sub = p.get("idPaciente"), p.get("subjectId")
        if pid is not None and sub is not None:
            pacientes.append((str(pid), str(sub)))
    if not pacientes:
        raise SystemExit("El backend no devolvio pacientes con subject_id en %s" % url)

    print("Pacientes obtenidos del backend (%d):" % len(pacientes))
    for pid, sub in pacientes:
        print("  paciente %s -> subject %s" % (pid, sub))
    print()
    return pacientes


def cargar_series_por_subject(subjects_necesarios):
    """Carga del pool solo las series de los subjects que se van a reproducir."""
    series = defaultdict(list)
    necesarios = set(subjects_necesarios)
    with open(POOL, "r", encoding="utf-8", newline="") as f:
        r = csv.DictReader(f, delimiter=";")
        for fila in r:
            if fila["subject_id"] in necesarios:
                series[fila["subject_id"]].append(fila)
    return series


def construir_evento(id_paciente, fila):
    """Arma el evento que se publica a Kinesis (lo que veria la Lambda)."""
    return {
        "id_paciente": id_paciente,
        "subject_id": fila["subject_id"],
        "itemid": fila["itemid"],
        "signo": fila["signo"],
        "valor": float(fila["valor"]) if _es_num(fila["valor"]) else fila["valor"],
        "unidad": fila["unidad"],
        "fecha_medicion": datetime.now(timezone.utc).isoformat(),
        "charttime_origen": fila["charttime"],  # trazabilidad al dato real de MIMIC
        "origen": "MIMIC-IV-demo",
    }


def _es_num(v):
    try:
        float(v)
        return True
    except ValueError:
        return False


def main():
    ap = argparse.ArgumentParser(description="Replayer de signos vitales MIMIC -> Kinesis.")
    ap.add_argument("--pacientes", help="CSV id_paciente;subject_id (mayor prioridad).")
    ap.add_argument("--pacientes-api", help="URL base del backend (p. ej. https://xxx.execute-api...). "
                                            "Obtiene los pacientes reales via GET /api/pacientes.")
    ap.add_argument("--demo-n", type=int, default=2, help="N pacientes demo si no se pasa --pacientes ni --pacientes-api.")
    ap.add_argument("--destino", choices=["consola", "kinesis"], default="consola")
    ap.add_argument("--stream", default="pulsocare-signos-vitales", help="Nombre del Data Stream de Kinesis.")
    ap.add_argument("--region", default="us-east-1", help="Region AWS para Kinesis.")
    ap.add_argument("--intervalo", type=float, default=1.0, help="Segundos entre rondas de emision.")
    ap.add_argument("--loop", action="store_true", help="Reinicia las series al terminar (demo infinita).")
    args = ap.parse_args()

    if not os.path.isfile(POOL):
        raise SystemExit("Falta %s. Ejecuta primero: python3 extraer_pool_mimic.py" % POOL)

    # 1) Pacientes: CSV explicito > backend (pacientes reales) > demo aleatorio.
    if args.pacientes:
        pacientes = cargar_pacientes(args.pacientes)
    elif args.pacientes_api:
        pacientes = cargar_pacientes_api(args.pacientes_api)
    else:
        pacientes = crear_pacientes_demo(args.demo_n)

    # 2) Series reales de los subjects asignados
    series = cargar_series_por_subject([sub for _, sub in pacientes])
    cursores = {pid: 0 for pid, _ in pacientes}

    # Aviso si algun paciente tiene un subject sin serie en el pool (no se emite).
    sin_serie = [(pid, sub) for pid, sub in pacientes if not series.get(sub)]
    if sin_serie:
        print("AVISO: %d paciente(s) sin serie en el pool, no se reproduciran: %s"
              % (len(sin_serie), ", ".join("%s/subject %s" % ps for ps in sin_serie)),
              file=sys.stderr)

    # 3) Cliente Kinesis si corresponde
    kinesis = None
    if args.destino == "kinesis":
        try:
            import boto3
        except ImportError:
            raise SystemExit("Falta boto3. Instala con: pip install boto3")
        kinesis = boto3.client("kinesis", region_name=args.region)

    print("Reproduciendo %d paciente(s) -> destino: %s (Ctrl+C para detener)\n"
          % (len(pacientes), args.destino))

    enviados = 0
    try:
        while True:
            activos = 0
            for pid, sub in pacientes:
                serie = series.get(sub, [])
                if not serie:
                    continue
                i = cursores[pid]
                if i >= len(serie):
                    if args.loop:
                        cursores[pid] = 0
                        i = 0
                    else:
                        continue
                activos += 1
                evento = construir_evento(pid, serie[i])
                cursores[pid] += 1

                if args.destino == "kinesis":
                    kinesis.put_record(
                        StreamName=args.stream,
                        Data=json.dumps(evento).encode("utf-8"),
                        PartitionKey=str(pid),  # particiona por paciente
                    )
                else:
                    print(json.dumps(evento, ensure_ascii=False))
                enviados += 1

            if activos == 0:
                print("\nSeries agotadas. Total emitido: %d (usa --loop para repetir)." % enviados)
                break
            time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("\nDetenido. Total emitido: %d" % enviados, file=sys.stderr)


if __name__ == "__main__":
    main()
