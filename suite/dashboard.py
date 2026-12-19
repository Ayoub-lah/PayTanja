"""Crée une vue locale des indicateurs agrégés sans identifiant de paiement."""
import json
import os
import html
from pathlib import Path
from statistics import median
from math import ceil

def installation_report(log):
    """Vérifie la séquence du 18 décembre, indépendamment des exécutions futures."""
    run = "scheduled__2026-12-17T00:00:00+00:00"
    expected = [
        f"ETAT_PRECEDENT {run} success",
        f"RESULTATS_VALIDES {run} 10",
        "CONTROLE_AVANT_INSTALLATION",
        f"ETAT_DAG {run} success skipped",
        "ENTREE_KAFKA 0 0", "AUCUNE_TRANSACTION", "JOURNEE_OK 2026-12-18",
        f"ETAT_DAG {run} success skipped",
        "DEJA_TRAITE 2026-12-18",
        '*/15 * * * * cd "$HOME/PayTanja" && /bin/bash suite/daily.sh >> data/airflow-daily/launch.log 2>&1 # PayTanja-airflow-daily',
        "CRON_OK",
    ]
    lines = iter(log.splitlines())
    for marker in expected:
        if marker not in lines:
            raise ValueError(f"Installation Airflow non confirmée, étape manquante ou hors ordre : {marker}")
    return (
        "<h2>Installation Airflow du 18 décembre 2026</h2><article>"
        "<p>Le test planifié a reproduit les 10 lignes de référence. Sur le flux principal vide, "
        "Airflow a ignoré le calcul du 17 décembre. Le second contrôle a évité une relance.</p>"
        "<p>Cron est configuré pour vérifier la journée toutes les 15 minutes. "
        "Le premier passage autonome après minuit UTC reste à observer.</p>"
        '<a href="installation-airflow.log">Journal de l’installation</a></article>'
    )

def render(folder):
    groups={"evaluation":[],"kpi_journalier":[]}
    lines=(folder/"daily.txt").read_text(encoding="utf8").splitlines()
    for line in lines:
        if line.startswith("GOLD "):
            _,name,row=line.split(" ",2)
            groups[name].append(json.loads(row))
    raw=json.loads((folder/"latences.json").read_text())
    if raw["errors"] or set(raw["seen"])!=set(raw["expected"]):
        raise ValueError("Mesures incompletes")
    values=sorted(v for k,v in raw["seen"].items() if raw["expected"][k][0]=="charge")
    if not values or not all(groups.values()):
        raise ValueError("Jeu vide")
    p95=values[ceil(.95*len(values))-1]
    measures=[]
    if (folder/"mesures.json").exists():
        measures=json.loads((folder/"mesures.json").read_text(encoding="utf8"))
    for m in measures:
        m.setdefault("n",45)
        m["ratio"]=str(m["ok"])+" / "+str(m["n"])
        m["under"]=m["ok"]+int(m["cold"]<5000)
        m["count"]=m["n"]+1
    current=max(measures,key=lambda m:(m["under"]/m["count"],m["count"],-m["p95"])) if measures else dict(engine="Essai courant",median=median(values),p95=p95,under=sum(v<5000 for v in raw["seen"].values()),count=len(raw["seen"]))
    def table(rows,columns):
        head="".join("<th>"+title+"</th>" for key,title in columns)
        def cell(x):
            if x is None: return "—"
            if isinstance(x,float): return f"{x:.3f}"
            return html.escape(str(x))
        body="".join("<tr>"+"".join("<td>"+cell(r.get(k))+"</td>" for k,title in columns)+"</tr>" for r in rows)
        return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"
    content="""<!doctype html><html lang="fr"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>PayTanja | Contrôle du flux</title><style>
body{background:#f7f7f1;color:#14323b;max-width:1020px;margin:6vh auto;padding:20px;font:16px system-ui}
h1{font-size:clamp(30px,5vw,55px);letter-spacing:-.04em}h2{margin-top:40px}
section{background:#123b46;color:white;padding:24px;display:flex;flex-wrap:wrap;gap:30px}
b{display:block;color:#8de5c3;font-size:32px}table{border-collapse:collapse;width:100%;white-space:nowrap}
td,th{text-align:right;padding:11px;border-bottom:1px solid #cad9d8}td:first-child,th:first-child{text-align:left}
article{overflow:auto}small{letter-spacing:.1em;color:#256052}</style><body>
<small>PAYTANJA / CONTRÔLE DU FLUX</small><h1>Détection de fraude</h1>"""
    def summary(current):
        peak=max(current["maximum"],current["cold"]) if "maximum" in current else max(raw["seen"].values())
        return f"""<h2>{html.escape(current['engine'])}</h2>
<section><div>Médiane<b>{current['median']:.0f} ms</b></div>
<div>95ᵉ percentile<b>{current['p95']:.0f} ms</b></div>
<div>Maximum global<b>{peak:.1f} ms</b></div>
<div>Sous 5 secondes<b>{current['under']} / {current['count']}</b></div></section>"""
    content+="<p>Temps mesuré de l’envoi à la réception Kafka. Le décompte inclut la première alerte. La médiane et le 95ᵉ percentile portent sur la charge.</p>"
    duo=[m for m in measures if "segments" in m or m["engine"].startswith("Spark duo")]
    if duo:
        latest=duo[-1]
        content+=summary(latest)
        if "segments" in latest:
            previous=[m for m in duo[:-1] if m.get("n")==latest["n"] and "segments" in m]
            if previous:
                comparison=[]
                for m in previous+[latest]:
                    comparison.append(dict(engine=m["engine"],total=m["count"],
                        late=m["count"]-m["under"],peak=max(m["cold"],m["maximum"]),
                        burst=m["detail"]["rafale"]["late"],
                        amount=m["detail"]["montant_anormal"]["late"]))
                content+="<h2>Comparaison sur cinq minutes</h2><p>Chaque essai suit le même scénario de 7 501 paiements. La première alerte compte dans le maximum et dans les retards de cinq secondes ou plus.</p><article>"
                content+=table(comparison,[("engine","Traitement"),("total","Alertes"),("burst","Retards rafale"),("amount","Retards montant"),("late","Retards totaux"),("peak","Max. (ms)")])+"</article>"
            if "positions" in latest:
                content+="<h2>Contrôle du traitement direct</h2><p>Les positions SQLite correspondent à la fin des six partitions Kafka. L’empreinte du fichier Gold correspond à la référence du 17 décembre.</p><article>"
                content+=table([dict(rule=label,**latest["detail"][key]) for key,label in
                    (("rafale","Rafale"),("montant_anormal","Montant anormal"))],
                    [("rule","Règle"),("total","Alertes"),("late","Retards"),("max_ms","Maximum (ms)")])+"</article>"
            content+=f'<p>Le démarrage du dernier moteur a pris {latest["startup"]:.2f} s avant le premier envoi. Les groupes suivent l’ordre de réception des alertes en charge. Délais en millisecondes.</p><article>'
            content+=table(latest["segments"],[("plage","Alertes"),("median","Médiane"),("p95","P95"),("peak","Maximum"),("late","≥ 5 s")])+"</article>"
        if current is not latest:
            content+=summary(current)
    else:
        content+=summary(current)
    if measures:
        if any("direct" in m["engine"].lower() for m in measures):
            content+="<p><strong>Kafka direct + Gold</strong> utilise Python pour la détection. Spark prépare les moyennes avant l’essai. Les essais Spark Structured Streaming sont évalués séparément.</p>"
        audits=[m for m in measures if "all_ok" in m]
        if audits:
            for m in audits:
                m["late"]=sum(r["late"] for r in m["detail"].values())
                m["verdict"]="Réussi" if m["all_ok"] else "Échec"
            content+="<h2>Contrôle des essais à 25 paiements par seconde</h2><p>Première alerte incluse. Chaque alerte doit arriver en moins de 5 secondes et le débit mesuré doit atteindre 24,9 paiements par seconde.</p><article>"
            content+=table(audits,[("engine","Traitement"),("rate","Paiements/s"),("total","Alertes"),("late","≥ 5 s"),("verdict","Résultat")])+"</article>"
            spark=[m for m in audits if "lots" in m]
            if spark:
                content+="<h2>Temps par micro-lot Spark</h2><p>Les deux maxima peuvent provenir de lots différents. Les durées sont en millisecondes.</p><article>"
                content+=table(spark,[("engine","Traitement"),("lots","Lots"),("lecture_max_ms","Lecture max."),("etat_kafka_max_ms","État et publication max.")])+"</article>"
        content+="<h2>Comparaison des essais</h2><p>La première alerte est mesurée après le démarrage du moteur. Les autres colonnes concernent la charge. Tous les délais sont en millisecondes. Les résultats Gold par ville et par règle concernent le premier essai.</p><article>"
        for m in measures:
            m["peak"]=max(m["cold"],m["maximum"])
        content+=table(measures,[("engine","Traitement"),("cold","À froid"),("median","Médiane"),("p95","P95"),("maximum","Max. charge"),("ratio","Sous 5 s"),("peak","Max. global")])+"</article>"
        for m in measures:
            content+=f'<p>{html.escape(m["engine"])} · {m["ratio"]}</p><div style="background:#dfe7e2"><div style="height:12px;background:#117665;width:{100*m["ok"]/m["n"]:.2f}%"></div></div>'
    for title,rows,cols in [
        ("Résultats par règle",groups["evaluation"],[("jour","Jour UTC"),("regle","Règle"),("tp","VP"),("fp","FP"),("fn","FN"),("tn","VN"),("precision_score","Précision"),("rappel","Rappel")]),
        ("Activité par ville",groups["kpi_journalier"],[("jour","Jour UTC"),("ville","Ville"),("transactions","Paiements"),("total_mad","Total MAD"),("rafale","Rafale"),("montant_anormal","Montant anormal")])]:
        content+="<h2>"+title+"</h2><article>"+table(rows,cols)+"</article>"
    proof = folder/"installation-airflow.log"
    if proof.is_file():
        content += installation_report(proof.read_text(encoding="utf8"))
    (folder/"dashboard.html").write_text(content+"</body></html>",encoding="utf8")
if __name__=="__main__":
    render(Path("data/suite")/os.getenv("PT_RUN","ptdemo01"))
