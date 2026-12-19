"""Reconstruit l'interface autonome depuis les journaux PayTanja validés."""
import json
from pathlib import Path
from suite.extract import measured_runs
ROOT = Path(__file__).resolve().parents[1]


def read(name):
    return (ROOT/name).read_text(encoding='utf-8-sig', errors='replace')


def build():
    sources = [('Endurance.log','Spark individuel'), ('SparkLots.log','Spark groupé'),
               ('MesureFinale.log','Spark avec rétention'), ('DirectLong.log','Kafka direct + Gold'),
               ('RepriseEquilibre.log','Spark équilibré')]
    runs = []
    for path, label in sources:
        run, = measured_runs(ROOT/path, label)
        run['label'] = label
        run['file'] = path
        runs.append(run)
    rows = []
    for line in read(sources[-1][0]).splitlines():
        if line.startswith('ALERTE '):
            _, phase, key, ms = line.split()
            tx, rule = key.rsplit(':',1)
            rows.append([len(rows)+1, tx, rule, phase, float(ms)])
    daily = read('resultats/daily.txt')
    if daily != read('resultats/replay.txt'):
        raise ValueError('Rejeu divergent')
    def group(name):
        return [json.loads(line.split(' ',2)[2]) for line in daily.splitlines()
                if line.startswith('GOLD '+name+' ')]
    cities = group('kpi_journalier')
    scores = group('evaluation')
    if len(cities)!=6 or len(scores)!=2 or sum(c['transactions'] for c in cities)!=301:
        raise ValueError('Agrégats incomplets')
    airflow = read('AirflowAuto.log')
    recovery = read('Resilience.log')
    logs = read(sources[-1][0])
    checks = [
        ['Kafka','RepriseEquilibre.log','6 partitions par topic et 3 répliques',all(
            'TOPIC_OK '+runs[-1]['run']+'-'+topic+' 6 3' in logs for topic in ('alert','tx'))],
        ['Spark','RepriseEquilibre.log','250 micro-lots sur deux cœurs en cinq minutes',
         runs[-1]['lots']==250 and 'SPARK_EQUILIBRE local[2]' in logs],
        ['Cassandra','Integration.log','20 identifiants vérifiés deux fois pour C0001',
         read('Integration.log').count('TOP20_OK')>=2],
        ['Iceberg','daily.txt et replay.txt','301 paiements et 46 alertes après rejeu',
         'BRONZE 301 46' in daily],
        ['Airflow','AirflowAuto.log','10 résultats conformes sur le DAG de démonstration',
         'RESULTATS_VALIDES scheduled__2026-12-17T00:00:00+00:00 10' in airflow],
        ['Reprise TX6','Resilience.log','4 alertes retrouvées, aucun doublon',
         'Alertes attendues retrouvees : 4' in recovery and 'Doublons : 0' in recovery]]
    payments, = [int(l.split()[2]) for l in logs.splitlines() if l.startswith("OFFSETS_OK "+runs[-1]["run"]+"-tx ")]
    review=None
    if (ROOT/'ValidationPrincipale.log').exists() and (ROOT/'ServicesPayTanja.log').exists():
        report=read('ValidationPrincipale.log')
        start=read('ServicesPayTanja.log')
        if all(x in report.splitlines() for x in ('AIRFLOW_VERIFIE 7 2 5500','REPRISE_OK','FIN_CONTROLE','PAUSE_OK')):
            query,=[l.split()[1] for l in report.splitlines() if l.startswith('DETECT_READY ')]
            if 'DETECT_READY '+query in start and report.count('ENTREE_KAFKA 7 2')==2:
                review=next(json.loads(l.split('GOLD kpi_journalier ',1)[1]) for l in report.splitlines() if 'GOLD kpi_journalier ' in l)
                review['query']=query
    payload=json.dumps(dict(review=review,payments=payments,runs=runs,rows=rows,cities=cities,scores=scores,checks=checks),
                       ensure_ascii=False,allow_nan=False).replace('<',r'\u003c')
    template=read('suite/interface.html')
    (ROOT/'resultats/PayTanja.html').write_text(template.replace('__PAYTANJA__',payload),encoding='utf-8')


if __name__=='__main__':
    build()
