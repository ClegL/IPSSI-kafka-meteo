import unicodedata

import requests

URL = "https://geocoding-api.open-meteo.com/v1/search"


def normaliser(texte):
    return "".join(
        c for c in unicodedata.normalize("NFKD", texte.casefold())
        if not unicodedata.combining(c)
    ).strip()


def localiser(ville, pays):
    # Filtrer par pays pour eviter les villes homonymes
    params = {"name": ville, "count": 100, "language": "en", "format": "json"}
    if len(pays) == 2:
        params["countryCode"] = pays.upper()
    reponse = requests.get(URL, params=params, timeout=20)
    reponse.raise_for_status()
    resultats = reponse.json().get("results", [])
    candidats = [r for r in resultats if normaliser(pays) in (
        normaliser(r.get("country", "")), normaliser(r.get("country_code", ""))
    ) and normaliser(r.get("name", "")) == normaliser(ville)]
    if not candidats:
        raise ValueError(f"Ville introuvable : {ville}, {pays} (essayer le code ISO du pays)")
    # En cas d'homonymie dans un pays, privilegier la ville la plus peuplee
    lieu = max(candidats, key=lambda r: r.get("population") or 0)
    return {"city": lieu["name"], "country": lieu["country"],
            "latitude": lieu["latitude"], "longitude": lieu["longitude"]}
