#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PulsoCare — Inyector de un evento critico sostenido (solo para demostracion)
============================================================================

Publica en Kinesis varias lecturas seguidas de un signo en rango critico, para
mostrar la cadena completa funcionando: Kinesis -> Lambda -> Oracle -> SQS ->
ms-notification -> correo.

Por que sostenido: la Lambda solo alerta cuando la condicion se CONFIRMA
(LECTURAS_CONFIRMACION_CRITICA lecturas seguidas, 3 por defecto). Una lectura
critica aislada se descarta a proposito, porque en los datos reales resultaron ser
artefactos de medicion. Este script manda suficientes para que el evento sea real
a ojos del sistema, sin bajarle el filtro.

Uso:
    python3 demo_alerta_critica.py --paciente 41 --stream pulsocare-signos-vitales
    python3 demo_alerta_critica.py --paciente 41 --signo FC --valor 145
"""

import argparse
import json
import time
from datetime import datetime, timezone

import boto3

# Valores elegidos para caer en rango critico segun el catalogo de la Lambda.
SIGNOS_DEMO = {
    "SPO2": {"itemid": "220277", "nombre": "Saturacion de oxigeno (SpO2)", "unidad": "%", "valor": 88},
    "FC":   {"itemid": "220045", "nombre": "Frecuencia cardiaca", "unidad": "bpm", "valor": 145},
    "FR":   {"itemid": "220210", "nombre": "Frecuencia respiratoria", "unidad": "insp/min", "valor": 34},
}


def main():
    ap = argparse.ArgumentParser(description="Inyecta un evento critico sostenido.")
    ap.add_argument("--paciente", required=True, type=int)
    ap.add_argument("--stream", default="pulsocare-signos-vitales")
    ap.add_argument("--signo", default="SPO2", choices=sorted(SIGNOS_DEMO))
    ap.add_argument("--valor", type=float, default=None,
                    help="Valor a enviar (por defecto, uno critico para ese signo).")
    ap.add_argument("--lecturas", type=int, default=4,
                    help="Cuantas lecturas seguidas enviar (debe superar el minimo de confirmacion).")
    ap.add_argument("--intervalo", type=float, default=5.0)
    args = ap.parse_args()

    cfg = SIGNOS_DEMO[args.signo]
    valor = args.valor if args.valor is not None else cfg["valor"]
    kinesis = boto3.client("kinesis")

    print("Enviando %d lecturas de %s=%s para el paciente %d\n"
          % (args.lecturas, args.signo, valor, args.paciente))

    for i in range(1, args.lecturas + 1):
        evento = {
            "id_paciente": args.paciente,
            "itemid": cfg["itemid"],
            "signo": cfg["nombre"],
            "valor": valor,
            "unidad": cfg["unidad"],
            "fecha_medicion": datetime.now(timezone.utc).isoformat(),
            "origen": "DEMO",
        }
        kinesis.put_record(
            StreamName=args.stream,
            Data=json.dumps(evento).encode(),
            PartitionKey=str(args.paciente),
        )
        print("  %d/%d enviada" % (i, args.lecturas))
        if i < args.lecturas:
            time.sleep(args.intervalo)

    print("\nListo. La alerta se confirma en la tercera lectura seguida;")
    print("el correo sale por SQS -> ms-notification en los segundos siguientes.")


if __name__ == "__main__":
    main()
