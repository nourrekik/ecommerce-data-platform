"""Produit docs/resultats.md et docs/figures/*.png à partir des mesures de resultats/*.json.

Aucune valeur n'est saisie à la main : une expérience non exécutée apparaît « non mesurée ».
Usage : .venv/bin/python scripts/generer_figures.py
"""
import glob
import json
import os
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

RAC = Path(__file__).resolve().parents[1]
FIG = RAC / "docs" / "figures"
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"figure.dpi": 130, "axes.spines.top": False, "axes.spines.right": False, "font.size": 9})


def derniers(motif, n=1):
    fs = sorted(glob.glob(str(RAC / "resultats" / f"{motif}_*.json")), key=os.path.getmtime)
    return [json.load(open(f)) | {"_fichier": os.path.relpath(f, RAC)} for f in fs[-n:]]


def un(motif):
    x = derniers(motif)
    return x[0] if x else None


md = ["# Résultats mesurés", "",
      "Fichier généré par `scripts/generer_figures.py` à partir de `resultats/*.json` : ne pas éditer à la main.", ""]

m = (un("gold") or un("silver") or {}).get("machine")
if m:
    md += [f"**Machine** : {m.get('cpu', '?')}, {m.get('cpu_logiques')} cœurs logiques, "
           f"{m.get('memoire_go')} Go de RAM, {m.get('os')}, Python {m.get('python')}, Spark 4.0.1 en `local[*]`.", ""]

# ------------------------------------------------------------------ qualité Silver
s = un("silver")
md += ["## Qualité des données (Silver)", ""]
if s:
    md += [f"Source : `{s['_fichier']}` (échelle {s.get('echelle', '?')}, skew {s.get('skew', '?')}, "
           f"lakehouse `{os.path.basename(s.get('lakehouse', '?'))}`)", "",
           "| Table | Bronze | Doublons retirés / injectés | Quarantaine / invalides injectés | Silver | Motifs |",
           "|---|---:|---:|---:|---:|---|"]
    for t, c in s["controle"].items():
        md.append(f"| {t} | {c.get('bronze', '')} | {c.get('doublons_retires', '')} / {c.get('doublons_injectes', '')} "
                  f"| {c['quarantaine']} / {c.get('invalides_injectes', '')} | {c['silver']} | "
                  + ", ".join(f"{k}: {v}" for k, v in c["motifs"].items()) + " |")
    ci = s["controle"]["interactions"]
    md += ["", f"Événements tardifs (> 2 min entre event_ts et ingestion_ts) : {ci.get('tardifs_observes')} observés "
           f"en Silver pour {ci.get('tardifs_injectes')} injectés (la différence correspond aux lignes tardives "
           "également invalides, donc en quarantaine).", ""]
else:
    md += ["Non mesuré.", ""]

g = un("gold")
if g:
    md += ["## Indicateurs Gold", "", f"Source : `{g['_fichier']}` (durée {g['duree_s']} s)", "",
           f"- Commandes valides : **{g['totaux']['commandes']}**, payées (commande `payee` et paiement `valide`) : "
           f"**{g['totaux']['payees']}**", f"- Chiffre d'affaires des commandes payées : **{g['totaux']['ca_paye']:,.2f} €**",
           "", "| Produit | Catégorie | Vues | Quantité vendue | CA produit |", "|---|---|---:|---:|---:|"]
    md += [f"| {r['product_id']} | {r['categorie']} | {r['nb_vues']} | {r['quantite_vendue']} | {r['ca_produit']} |"
           for r in g["top5_vues"]] + [""]

v = un("versioning")
if v:
    md += ["## Versioning Delta", "", f"Source : `{v['_fichier']}`", "",
           f"| Étape | Version | CA payé |", "|---|---:|---:|",
           f"| état initial | {v['v0']} | {v['ca_v0']} |", f"| UPDATE de 100 commandes | {v['v1_update']} | {v['ca_v1']} |",
           f"| lecture `versionAsOf={v['v0']}` | {v['v0']} | {v['ca_lu_versionAsOf_v0']} |",
           f"| lecture `timestampAsOf` | {v['v0']} | {v['ca_lu_timestampAsOf_v0']} |",
           f"| RESTORE | {v['v2_restore']} | {v['ca_v2']} |", "",
           f"Empreinte (nombre de lignes, somme des hash) identique entre v{v['v0']} et v{v['v2_restore']} : "
           f"**{v['empreinte_identique_v0_v2']}**", ""]


# ------------------------------------------------------------------ jointures
def table_variantes(b):
    lignes = ["| Variante | Durées (s) | Médiane (s) | Shuffle écrit (Mio) | Tâches | Tâche max / médiane | Jointure | Résultat identique |",
              "|---|---|---:|---:|---:|---:|---|---|"]
    for x in b["variantes"]:
        p = x["plan"]
        j = "BroadcastHashJoin" if p["broadcast_hash_join"] else ("SortMergeJoin" if p["sort_merge_join"] else "?")
        lignes.append(f"| {x['variante']} | {', '.join(map(str, x['durees_s']))} | {x['duree_mediane_s']:.2f} | "
                      f"{x['shuffle_write_mio']} | {x['nb_taches']} | {x['ratio_tache_max_sur_mediane']} | {j}"
                      f"{' + AQE' if p['aqe'] else ''} | {x['resultat_identique_reference'] if x['resultat_identique_reference'] is not None else 'référence'} |")
    return lignes


def barres(b, fichier, titre):
    fig, ax = plt.subplots(figsize=(6.4, 2.6))
    noms = [x["variante"] for x in b["variantes"]]
    ax.barh(noms, [x["duree_mediane_s"] for x in b["variantes"]], color="#3d6f8e")
    for i, x in enumerate(b["variantes"]):
        ax.text(x["duree_mediane_s"], i, f" {x['duree_mediane_s']:.2f} s", va="center")
    ax.invert_yaxis()
    ax.set_xlabel("durée médiane (s)")
    ax.set_title(titre, loc="left")
    fig.tight_layout()
    fig.savefig(FIG / fichier)
    plt.close(fig)


j = un("bench_jointures")
md += ["## Benchmark des jointures Spark", ""]
if j:
    md += [f"Source : `{j['_fichier']}` ; {j['repetitions']} répétitions ; interactions Silver : "
           f"{j['donnees']['interactions']} lignes x produits ; plans dans `resultats/plans/`.", ""]
    md += table_variantes(j) + ["", "![jointures](figures/jointures.png)", ""]
    barres(j, "jointures.png", "Jointure interactions x produits : durée médiane")
else:
    md += ["Non mesuré.", ""]

md += ["## Skew", ""]
sk = [x for x in derniers("bench_skew", 10)]
par_etiquette = {}
for x in sk:
    par_etiquette[x["etiquette"]] = x
if par_etiquette:
    fig, axes = plt.subplots(1, len(par_etiquette), figsize=(4.2 * len(par_etiquette), 2.8), sharey=True)
    axes = axes if len(par_etiquette) > 1 else [axes]
    for ax, (et, b) in zip(axes, sorted(par_etiquette.items())):
        md += [f"### {et}", "", f"Source : `{b['_fichier']}` ; top produits : "
               + ", ".join(f"{t['product_id']} {t['part']:.1%}" for t in b["donnees"]["top_produits"][:3]), ""]
        md += table_variantes(b) + [""]
        noms = [x["variante"].replace(et + "_", "") for x in b["variantes"]]
        med = [x["stage_le_plus_lent"].get("tache_ms_mediane", 0) for x in b["variantes"]]
        mx = [x["stage_le_plus_lent"].get("tache_ms_max", 0) for x in b["variantes"]]
        xs = range(len(noms))
        ax.bar([i - 0.2 for i in xs], med, 0.4, label="tâche médiane", color="#9bb7c9")
        ax.bar([i + 0.2 for i in xs], mx, 0.4, label="tâche max", color="#c0504d")
        ax.set_xticks(list(xs), noms, rotation=25, ha="right")
        ax.set_title(et, loc="left")
        ax.set_ylabel("ms (stage le plus lent)")
    axes[0].legend()
    fig.tight_layout()
    fig.savefig(FIG / "skew_taches.png")
    plt.close(fig)
    md += ["![skew](figures/skew_taches.png)", ""]
else:
    md += ["Non mesuré.", ""]

sc = un("bench_scalabilite_batch")
md += ["## Scalabilité batch", ""]
if sc:
    md += [f"Source : `{sc['_fichier']}` ; {sc['repetitions']} répétitions, médiane du temps mur (JVM comprise).", "",
           "| Échelle | Interactions | Bronze (s) | Silver (s) | Gold (s) | Total (s) | Interactions / s |",
           "|---:|---:|---:|---:|---:|---:|---:|"]
    for r in sc["resultats"]:
        m_ = r["medianes_mur_s"]
        md.append(f"| {r['echelle']} | {r['lignes']['interactions']} | {m_['bronze']} | {m_['silver']} | {m_['gold']} | "
                  f"{m_['total']} | {r['debit_pipeline_interactions_s']} |")
    fig, ax = plt.subplots(figsize=(5, 2.8))
    xs = [r["lignes"]["interactions"] / 1e6 for r in sc["resultats"]]
    for etape in ("bronze", "silver", "gold", "total"):
        ax.plot(xs, [r["medianes_mur_s"][etape] for r in sc["resultats"]], marker="o", label=etape)
    ax.set_xlabel("millions d'interactions brutes")
    ax.set_ylabel("durée médiane (s)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(FIG / "scalabilite_batch.png")
    plt.close(fig)
    md += ["", "![scalabilité](figures/scalabilite_batch.png)", ""]
else:
    md += ["Non mesuré.", ""]

# ------------------------------------------------------------------ streaming
md += ["## Streaming", ""]
st = {}
for f in sorted(glob.glob(str(RAC / "resultats" / "streaming_*_2*.json")), key=os.path.getmtime):
    x = json.load(open(f))
    st[x["essai"]] = x | {"_fichier": os.path.relpath(f, RAC)}
if st:
    md += ["Latence = commit Delta du micro-batch moins `ts_envoi` du producteur (médiane des p50 / p95 par micro-batch).", "",
           "| Essai | Messages clicks | Débit traité Bronze (msg/s) | Latence Bronze p50 / p95 (s) | Latence fenêtre 1 min p50 (s) | Retard max (msg) | Écartés par watermark | Doublons publiés | Doublons Silver | Pertes Silver | Écart fenêtres |",
           "|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|"]
    for e, x in st.items():
        b = x["bilan"]
        jb = b["journaux"].get("bronze_flux", {})
        jg = b["journaux"].get("gold_clics_1min", {})
        md.append(f"| {e} | {b['kafka_messages'].get('clicks')} | {jb.get('debit_traite_moyen_s')} | "
                  f"{jb.get('latence_p50_s_mediane')} / {jb.get('latence_p95_s_mediane')} | {jg.get('latence_p50_s_mediane')} | "
                  f"{jb.get('retard_accumule_max_messages')} | {jg.get('ecartees_watermark_total')} | "
                  f"{b['clicks']['doublons_publies']} | {b['clicks']['silver_doublons']} | {b['clicks']['perte_silver']} | "
                  f"{b['fenetres_1min']['ecart']} |")
    md.append("")
else:
    md += ["Non mesuré (Kafka requis : `make kafka-up`, puis `./scripts/bench_streaming.sh`).", ""]

md += ["## Résilience", ""]
pannes = sorted(glob.glob(str(RAC / "resultats" / "pannes" / "*" / "analyse.json"))) + \
    sorted(glob.glob(str(RAC / "resultats" / "pannes" / "*" / "*" / "reprise.json")))
reprises = sorted(glob.glob(str(RAC / "resultats" / "streaming" / "panne_*" / "reprise.json")))
for f in pannes + reprises:
    md += [f"### `{os.path.relpath(f, RAC)}`", "", "```json", Path(f).read_text()[:3000], "```", ""]
if not pannes and not reprises:
    md += ["Non mesuré (`make panne-cockroach`, `make panne-streaming`).", ""]

for nom, titre in (("chargement_cockroach", "Chargement CockroachDB"), ("transaction_cockroach", "Transaction CockroachDB"),
                   ("chargement_cassandra", "Chargement Cassandra"), ("features_spark", "Features Spark")):
    x = un(nom)
    md += [f"## {titre}", ""]
    md += ([f"Source : `{x['_fichier']}`", "", "```json",
            json.dumps({k: v for k, v in x.items() if k not in ("machine", "_fichier")}, indent=2, ensure_ascii=False)[:2500],
            "```", ""] if x else ["Non mesuré.", ""])
fe = sorted(glob.glob(str(RAC / "resultats" / "feast_historique_*.json")))
md += ["## Feast : récupération historique", ""]
md += (["```json", Path(fe[-1]).read_text()[:2500], "```", ""] if fe else ["Non mesuré.", ""])

(RAC / "docs" / "resultats.md").write_text("\n".join(md))
print(f"docs/resultats.md et {len(list(FIG.glob('*.png')))} figure(s) écrits")
