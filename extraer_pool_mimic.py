#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PulsoCare — Extractor del pool de signos vitales (MIMIC-IV Demo 2.2)
====================================================================

Hace UNA sola pasada sobre `chartevents.csv` y filtra solo los 6 signos
vitales que monitorea PulsoCare. NO analiza los millones de registros: descarta
todo lo que no sea un signo vital de interes y se queda con un pool liviano.

Genera dos archivos en esta misma carpeta:

  1) signos_vitales_pool.csv  -> las lecturas reales (serie de tiempo por subject)
        columnas: subject_id;charttime;itemid;signo;valor;unidad
  2) subjects_disponibles.csv -> lista de subject_id reales que SI tienen signos
        vitales, con su cantidad de lecturas. Es el "pool" del que la plataforma
        (Spring Boot) tomara un subject_id aleatorio al crear un paciente.

Uso:
    python3 extraer_pool_mimic.py
    python3 extraer_pool_mimic.py --chartevents /ruta/a/chartevents.csv
"""

import argparse
import csv
import os
from collections import defaultdict
from datetime import datetime

# itemid de MIMIC -> (nombre del signo vital en PulsoCare, unidad esperada)
SIGNOS = {
    "220045": ("Frecuencia cardiaca", "bpm"),
    "220277": ("Saturacion de oxigeno (SpO2)", "%"),
    "220210": ("Frecuencia respiratoria", "insp/min"),
    "223762": ("Temperatura", "C"),
    "220179": ("Presion arterial sistolica", "mmHg"),
    "220180": ("Presion arterial diastolica", "mmHg"),
}

# Ruta por defecto al chartevents.csv del MIMIC-IV Demo dentro del proyecto
# (physionet.org vive ahora en esta misma carpeta: semana_5/replayer-pulsocare/)
RUTA_DEFAULT = os.path.normpath(os.path.join(
    os.path.dirname(__file__),
    "physionet.org", "files", "mimic-iv-demo", "2.2", "icu", "chartevents.csv",
))

AQUI = os.path.dirname(__file__)
SALIDA_POOL = os.path.join(AQUI, "signos_vitales_pool.csv")
SALIDA_SUBJECTS = os.path.join(AQUI, "subjects_disponibles.csv")


def parse_charttime(valor):
    """charttime de MIMIC viene como 'DD-MM-YY H:MM' (anios desplazados).
    Se usa solo para ORDENAR cronologicamente la serie de cada subject."""
    try:
        return datetime.strptime(valor.strip(), "%d-%m-%y %H:%M")
    except ValueError:
        try:
            return datetime.strptime(valor.strip(), "%d-%m-%y %H:%M:%S")
        except ValueError:
            return datetime.min


def main():
    ap = argparse.ArgumentParser(description="Extrae el pool de signos vitales de MIMIC-IV.")
    ap.add_argument("--chartevents", default=RUTA_DEFAULT,
                    help="Ruta a chartevents.csv (separador ';').")
    args = ap.parse_args()

    if not os.path.isfile(args.chartevents):
        raise SystemExit("No se encontro chartevents.csv en:\n  %s" % args.chartevents)

    print("Leyendo (1 sola pasada): %s" % args.chartevents)

    lecturas = []                       # filas que vamos a guardar
    por_subject = defaultdict(int)      # subject_id -> n_lecturas
    leidas = 0

    with open(args.chartevents, "r", encoding="utf-8", newline="") as f:
        lector = csv.reader(f, delimiter=";")
        cabecera = next(lector)          # subject_id;hadm_id;stay_id;caregiver_id;charttime;storetime;itemid;value;valuenum;valueuom;warning
        idx = {nombre: i for i, nombre in enumerate(cabecera)}
        i_sub = idx["subject_id"]
        i_time = idx["charttime"]
        i_item = idx["itemid"]
        i_valn = idx["valuenum"]
        i_uom = idx["valueuom"]

        for fila in lector:
            leidas += 1
            if len(fila) <= i_uom:
                continue
            itemid = fila[i_item]
            if itemid not in SIGNOS:     # <- descarta todo lo que no es signo vital
                continue
            valuenum = fila[i_valn].strip()
            if valuenum == "":           # ignora mediciones sin valor numerico
                continue
            signo, _ = SIGNOS[itemid]
            subject = fila[i_sub]
            por_subject[subject] += 1
            lecturas.append((
                subject,
                fila[i_time].strip(),
                itemid,
                signo,
                valuenum,
                fila[i_uom].strip(),
            ))

    # Ordena por subject y luego cronologicamente (serie de tiempo coherente)
    lecturas.sort(key=lambda r: (r[0], parse_charttime(r[1])))

    with open(SALIDA_POOL, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["subject_id", "charttime", "itemid", "signo", "valor", "unidad"])
        w.writerows(lecturas)

    with open(SALIDA_SUBJECTS, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["subject_id", "n_lecturas"])
        for sub in sorted(por_subject, key=lambda s: por_subject[s], reverse=True):
            w.writerow([sub, por_subject[sub]])

    print("Filas leidas en chartevents : %d" % leidas)
    print("Lecturas de signos vitales  : %d" % len(lecturas))
    print("Subjects disponibles (pool) : %d" % len(por_subject))
    print("Generado: %s" % SALIDA_POOL)
    print("Generado: %s" % SALIDA_SUBJECTS)


if __name__ == "__main__":
    main()
