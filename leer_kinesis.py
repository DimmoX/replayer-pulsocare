#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PulsoCare — Consumidor de prueba de Kinesis
===========================================

Mini consumidor para VERIFICAR que el replayer esta enviando los signos vitales
al Data Stream de Kinesis, sin depender todavia de la Lambda real.

Lee los registros de todos los shards del stream y los imprime en consola.

Ejemplos:
  # Leer solo lo nuevo que vaya llegando (lo tipico para probar en vivo)
  python3 leer_kinesis.py --stream pulsocare-signos-vitales

  # Leer TODO lo que haya en el stream desde el inicio (ultimas 24h)
  python3 leer_kinesis.py --stream pulsocare-signos-vitales --desde-inicio

Requisitos:
  pip install boto3
  aws configure   (credenciales con permiso kinesis:GetRecords, GetShardIterator,
                   DescribeStream / ListShards)
"""

import argparse
import json
import sys
import time
from datetime import datetime


def main():
    ap = argparse.ArgumentParser(description="Consumidor de prueba de Kinesis (PulsoCare).")
    ap.add_argument("--stream", default="pulsocare-signos-vitales", help="Nombre del Data Stream.")
    ap.add_argument("--region", default="us-east-1", help="Region AWS.")
    ap.add_argument("--desde-inicio", action="store_true",
                    help="Lee desde el comienzo del stream (TRIM_HORIZON). Por defecto solo lo nuevo (LATEST).")
    ap.add_argument("--intervalo", type=float, default=1.0, help="Segundos entre sondeos a cada shard.")
    args = ap.parse_args()

    try:
        import boto3
    except ImportError:
        raise SystemExit("Falta boto3. Instala con: pip install boto3")

    kinesis = boto3.client("kinesis", region_name=args.region)
    tipo_iter = "TRIM_HORIZON" if args.desde_inicio else "LATEST"

    # 1) Listar los shards del stream
    try:
        shards = kinesis.list_shards(StreamName=args.stream)["Shards"]
    except Exception as e:
        raise SystemExit("No se pudo listar el stream '%s': %s" % (args.stream, e))

    # 2) Un iterador por shard (marca desde donde empezamos a leer)
    iteradores = {}
    for sh in shards:
        sid = sh["ShardId"]
        resp = kinesis.get_shard_iterator(
            StreamName=args.stream,
            ShardId=sid,
            ShardIteratorType=tipo_iter,
        )
        iteradores[sid] = resp["ShardIterator"]

    print("Escuchando stream '%s' (%d shard/s, modo %s). Ctrl+C para salir.\n"
          % (args.stream, len(shards), tipo_iter))

    total = 0
    try:
        while True:
            hubo_datos = False
            for sid in list(iteradores.keys()):
                it = iteradores[sid]
                if it is None:
                    continue
                resp = kinesis.get_records(ShardIterator=it, Limit=100)
                iteradores[sid] = resp.get("NextShardIterator")  # avanza el cursor

                for rec in resp.get("Records", []):
                    hubo_datos = True
                    total += 1
                    try:
                        evento = json.loads(rec["Data"].decode("utf-8"))
                        print("[%s] paciente %s | %s = %s %s  (subject %s)" % (
                            datetime.now().strftime("%H:%M:%S"),
                            evento.get("id_paciente"),
                            evento.get("signo"),
                            evento.get("valor"),
                            evento.get("unidad"),
                            evento.get("subject_id"),
                        ))
                    except Exception:
                        print("[raw] %r" % rec["Data"])

            if not hubo_datos:
                time.sleep(args.intervalo)  # no satura la API cuando no hay nada
    except KeyboardInterrupt:
        print("\nDetenido. Registros leidos: %d" % total, file=sys.stderr)


if __name__ == "__main__":
    main()
