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

# ---------------------------------------------------------------------------
# Los dos parametros que le faltaban a la escala NEWS2
#
# NEWS2 evalua 7 parametros y PulsoCare capturaba 5, asi que su puntaje era un piso.
# Los dos que faltaban -nivel de conciencia y oxigeno suplementario- SI estan en
# MIMIC, pero como TEXTO (d_items los marca param_type='Text'), no como numero.
#
# Se convierten aqui, en la extraccion, para que entren al pipeline por VALOR_NUM
# como cualquier otro signo: el Glasgow ya ES un puntaje numerico (3-15) y el
# oxigeno suplementario es un si/no. Asi no hay que arrastrar una columna de texto
# por la base, la Lambda, el API y el frontend.
# ---------------------------------------------------------------------------

# Escala de Glasgow estandar. MIMIC guarda cada componente por separado y los tres
# comparten charttime en el 98.9% de los casos, asi que se suman por momento.
GCS_COMPONENTES = {
    "220739": {  # apertura ocular
        "Spontaneously": 4, "To Speech": 3, "To Pain": 2, "None": 1,
    },
    "223900": {  # respuesta verbal
        "Oriented": 5, "Confused": 4, "Inappropriate Words": 3,
        "Incomprehensible sounds": 2, "No Response": 1,
        # Paciente intubado: no puede hablar. El Glasgow clasico anota "1T"; aqui
        # puntua 1, lo que deja el total bajo 15. Es correcto para NEWS2: un
        # intubado no esta "alerta" y ademas recibe oxigeno suplementario.
        "No Response-ETT": 1,
    },
    "223901": {  # respuesta motora
        "Obeys Commands": 6, "Localizes Pain": 5, "Flex-withdraws": 4,
        "Abnormal Flexion": 3, "Abnormal extension": 2, "No response": 1,
    },
}

ITEM_DISPOSITIVO_O2 = "226732"  # O2 Delivery Device(s)

# Identificadores propios: no son itemid de MIMIC porque estos dos signos se
# derivan de varias filas, no se copian de una.
ITEM_GCS = "GCS"
ITEM_O2 = "O2SUP"

DERIVADOS = {
    ITEM_GCS: ("Nivel de conciencia (Glasgow)", "pts"),
    ITEM_O2: ("Oxigeno suplementario", "s/n"),
}

# Ruta por defecto al chartevents.csv del MIMIC-IV Demo dentro de la carpeta physionet.org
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
        i_val = idx["value"]
        i_valn = idx["valuenum"]
        i_uom = idx["valueuom"]

        # (subject, charttime) -> {itemid del componente: puntos}. El Glasgow solo
        # se puede emitir cuando estan los tres, asi que se acumula y se resuelve
        # al terminar la pasada.
        glasgow = defaultdict(dict)

        for fila in lector:
            leidas += 1
            if len(fila) <= i_uom:
                continue
            itemid = fila[i_item]
            subject = fila[i_sub]
            momento = fila[i_time].strip()

            if itemid in SIGNOS:
                valuenum = fila[i_valn].strip()
                if valuenum == "":       # ignora mediciones sin valor numerico
                    continue
                signo, _ = SIGNOS[itemid]
                por_subject[subject] += 1
                lecturas.append((
                    subject, momento, itemid, signo, valuenum, fila[i_uom].strip(),
                ))

            elif itemid in GCS_COMPONENTES:
                puntos = GCS_COMPONENTES[itemid].get(fila[i_val].strip())
                if puntos is not None:
                    glasgow[(subject, momento)][itemid] = puntos

            elif itemid == ITEM_DISPOSITIVO_O2:
                dispositivo = fila[i_val].strip()
                if dispositivo == "":
                    continue
                # NEWS2 solo distingue aire ambiente de oxigeno suplementario, no
                # que dispositivo se use: 0 = respira aire, 1 = recibe oxigeno.
                recibe_oxigeno = 0 if dispositivo.lower() == "none" else 1
                signo, unidad = DERIVADOS[ITEM_O2]
                por_subject[subject] += 1
                lecturas.append((
                    subject, momento, ITEM_O2, signo, str(recibe_oxigeno), unidad,
                ))

        # Glasgow total: solo los momentos que tienen los tres componentes. Un total
        # incompleto seria mas bajo de lo real y NEWS2 lo leeria como deterioro.
        signo_gcs, unidad_gcs = DERIVADOS[ITEM_GCS]
        for (subject, momento), componentes in glasgow.items():
            if len(componentes) != len(GCS_COMPONENTES):
                continue
            por_subject[subject] += 1
            lecturas.append((
                subject, momento, ITEM_GCS, signo_gcs,
                str(sum(componentes.values())), unidad_gcs,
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
