import argparse
import base64
import html
import io
import json
from datetime import datetime, timezone
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from history_common import BASE, chemin_ville, client_hdfs

SORTIE = Path(__file__).parent / 'resultats' / 'dashboard.html'


def lire(client, chemin):
    if client.status(chemin, strict=False) is None:
        return []
    with client.read(chemin, encoding='utf-8') as lecture:
        return [json.loads(l) for l in lecture if l.strip()]


def echappe(v):
    return html.escape(str(v))


def fmt(v):
    return f'{v:.2f}' if isinstance(v, float) else str(v if v is not None else '—')


def tableau(lignes, colonnes):
    if not lignes:
        return '<p>Aucune donnée disponible.</p>'
    entete = ''.join(f'<th>{echappe(t)}</th>' for _, t in colonnes)
    corps = ''.join('<tr>' + ''.join(f'<td>{echappe(fmt(r.get(k)))}</td>' for k, _ in colonnes) + '</tr>' for r in lignes)
    return f'<div class="scroll"><table><thead><tr>{entete}</tr></thead><tbody>{corps}</tbody></table></div>'


def image(fig, alt):
    tampon = io.BytesIO()
    fig.tight_layout()
    fig.savefig(tampon, format='png', dpi=110, bbox_inches='tight')
    plt.close(fig)
    return f'<img alt="{echappe(alt)}" src="data:image/png;base64,{base64.b64encode(tampon.getvalue()).decode()}">'


def graphique(profils, champ, titre, unite):
    fig, ax = plt.subplots(figsize=(8, 3.2))
    for nom, donnees in profils.items():
        lignes = sorted(donnees, key=lambda x: x['month'])
        if lignes:
            ax.plot([r['month'] for r in lignes], [r[champ] for r in lignes], marker='o', label=nom)
    ax.set(title=titre, ylabel=unite, xlabel='Mois', xticks=range(1, 13))
    ax.grid(alpha=.25)
    if ax.lines:
        ax.legend()
    return image(fig, titre)


def serie(mesures, champ, titre, unite):
    fig, ax = plt.subplots(figsize=(8, 3.2))
    for nom, donnees in mesures.items():
        lignes = sorted(donnees, key=lambda r: r['event_time'])
        if lignes:
            dates = [datetime.fromisoformat(r['event_time'].replace('Z', '+00:00')) for r in lignes]
            ax.plot(dates, [r[champ] for r in lignes], marker='o', label=nom)
    if ax.lines:
        from datetime import timedelta
        dates = [datetime.fromisoformat(r['event_time'].replace('Z', '+00:00')) for lignes in mesures.values() for r in lignes]
        debut, fin = min(dates), max(dates)
        marge = max((fin-debut)*.05, timedelta(minutes=1))
        ax.set_xlim(debut-marge, fin+marge)
        ax.legend()
    ax.set(title=titre, ylabel=unite, xlabel='UTC')
    ax.grid(alpha=.25)
    fig.autofmt_xdate()
    return image(fig, titre)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, default=SORTIE)
    args = parser.parse_args()
    client = client_hdfs()
    profils, mesures, sections = {}, {}, []
    nb_anomalies = 0
    for pays in sorted(client.list(BASE)):
        for ville in sorted(client.list(f'{BASE}/{pays}')):
            base = chemin_ville(pays, ville)
            nom = f'{ville} ({pays})'
            profil = lire(client, base + '/seasonal_profile_enriched/profile.json')
            profils[nom] = profil
            brut = lire(client, base + '/weather.json')
            mesures[nom] = list({r['event_time']: r for r in brut}.values())
            anomalies = []
            dossier = base + '/anomalies'
            if client.status(dossier, strict=False):
                for annee in client.list(dossier):
                    for mois in client.list(f'{dossier}/{annee}'):
                        anomalies.extend(lire(client, f'{dossier}/{annee}/{mois}/anomalies.json'))
            anomalies.sort(key=lambda r:r['event_time'], reverse=True)
            nb_anomalies += len(anomalies)
            records = lire(client, base + '/weather_records/records.json')
            qualite = lire(client, base + '/seasonal_profile_enriched/quality.json')
            dernieres = sorted(mesures[nom], key=lambda r:r['event_time'], reverse=True)[:20]
            comparaisons = []
            index = {r['month']:r for r in profil}
            for r in dernieres:
                p = index.get(int(r['event_time'][5:7]))
                if p:
                    comparaisons.append(dict(event_time=r['event_time'], temperature=r['temperature'],
                         temp_mean=p['temp_mean'], delta_temp=r['temperature']-p['temp_mean'],
                         windspeed=r['windspeed'], wind_mean=p['wind_mean']))
            bloc = f'<h2>{echappe(nom)}</h2><h3>Mesures récentes</h3>' + tableau(dernieres, [
                ('event_time','Date UTC'),('temperature','Temp. °C'),('windspeed','Vent m/s'),
                ('wind_alert_level','Alerte vent'),('heat_alert_level','Alerte chaleur')])
            bloc += '<h3>Comparaison aux normales 2016–2025</h3>' + tableau(comparaisons,[
                ('event_time','Date UTC'),('temperature','Temp. °C'),('temp_mean','Normale °C'),
                ('delta_temp','Écart °C'),('windspeed','Vent m/s'),('wind_mean','Vent moyen m/s')])
            bloc += '<h3>Records climatiques</h3>'
            if records:
                libelles = {'hottest_day':'Jour le plus chaud','coldest_day':'Jour le plus froid',
                           'strongest_gust':'Rafale maximale','wettest_day':'Jour le plus pluvieux','wettest_month':'Mois le plus pluvieux'}
                bloc += '<ul>' + ''.join(f'<li><b>{echappe(libelles[k])}</b> : {echappe(", ".join(fmt(v) for v in (records[0].get(k) or {}).values()))}</li>' for k in libelles) + '</ul>'
            else:
                bloc += '<p>Aucun record disponible.</p>'
            bloc += '<h3>Profil mensuel enrichi</h3>' + tableau(profil,[('month','Mois'),('nb_mesures','N'),
                ('temp_mean','Temp. moyenne'),('temp_std','Écart-type'),('temp_min','Min.'),('temp_max','Max.'),
                ('temp_median','Médiane'),('temp_q25','Q25'),('temp_q75','Q75'),('wind_mean','Vent moyen'),('alert_probability','Prob. alerte')])
            bloc += '<h3>Qualité historique</h3>' + tableau(qualite,[('total','Mesures'),('invalides','Invalides'),
                ('temp_manquantes','Temp. manquantes'),('vent_manquant','Vent manquant'),('profil_complet','Profil complet')])
            bloc += '<h3>Anomalies détectées</h3>' + tableau(anomalies,[('event_time','Date UTC'),('variable','Variable'),
                ('observed_value','Observé'),('expected_value','Attendu'),('anomaly_type','Type')])
            sections.append((nom, bloc))
    graphiques = ''.join([serie(mesures,'temperature','Température récente','°C'),serie(mesures,'windspeed','Vent récent','m/s'),
        graphique(profils,'temp_mean','Température moyenne historique','°C'),graphique(profils,'wind_mean','Vent moyen historique','m/s'),
        graphique(profils,'alert_probability','Probabilité historique d’alerte','Proportion')])
    for fichier in ('alertes.png','codes_meteo.png'):
        chemin = SORTIE.parent / 'meteo' / fichier
        if chemin.exists():
            graphiques += f'<img alt="{fichier}" src="data:image/png;base64,{base64.b64encode(chemin.read_bytes()).decode()}">'
    options = '<option value="all">Toutes les villes</option>' + ''.join(f'<option value="{i}">{echappe(n)}</option>' for i,(n,_) in enumerate(sections))
    contenu = ''.join(f'<section class="ville" data-ville="{i}">{b}</section>' for i,(_,b) in enumerate(sections))
    page = f'''<!doctype html><html lang="fr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Observatoire météo</title>
<style>body{{font:15px system-ui;margin:0;background:#f1f5f9;color:#16263b}}header{{background:#16334f;color:white;padding:28px 5%}}main{{max-width:1250px;margin:auto;padding:20px}}h2{{color:#16334f}}section{{background:white;padding:22px;border-radius:10px;margin:18px 0}}.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:16px}}img{{width:100%;height:auto;background:white;border-radius:8px}}table{{border-collapse:collapse;width:100%;font-size:13px}}th,td{{padding:9px;text-align:left;border-bottom:1px solid #e2e8f0}}th{{background:#e2e8f0}}.scroll{{overflow-x:auto}}select{{padding:9px}}.stats{{font-size:18px}}li{{margin:7px 0}}</style>
<header><h1>Observatoire météo</h1><p>Kafka · Spark · HDFS | Données réelles uniquement | Instantané UTC {datetime.now(timezone.utc).isoformat(timespec='seconds')}</p></header>
<main><p class="stats"><b>{len(sections)}</b> villes · <b>{sum(len(v) for v in mesures.values())}</b> mesures récentes distinctes · <b>{nb_anomalies}</b> signalements</p><h2>Vue globale et comparaisons</h2><div class="grid">{graphiques}</div>
<label>Filtrer les fiches par ville : <select id="filtre">{options}</select></label>{contenu}</main>
<script>document.getElementById('filtre').addEventListener('change',function(){{document.querySelectorAll('.ville').forEach(e=>e.hidden=this.value!=='all'&&e.dataset.ville!==this.value);}});</script></html>'''
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(page, encoding='utf-8')
    print(f'Dashboard genere : {args.output} | {len(sections)} villes | {nb_anomalies} anomalies')


if __name__ == '__main__':
    main()
