#!/usr/bin/env python3
"""Fuel Alert Bot — prix maximum des carburants au Luxembourg et en Belgique, comparés à la France.

Vérification toutes les 5 min (chaîne de runs GitHub Actions, voir check.yml) : une notification
ntfy part dès qu'un prix du Luxembourg ou de la Belgique change.

Sources :
  Luxembourg
  - L'essentiel          : prix du lendemain annoncés la veille vers 18h (diesel, SP95, SP98)
                           → notification dès l'annonce
  - guichet.public.lu    : page officielle du ministère (diesel, SP95, SP98, mazout), à jour à minuit
                           → confirme l'annonce, ou la corrige (notification « Correction »)
  - petrol.lu            : secours si guichet.public.lu ne répond pas
  - STATEC               : prix officiels en données brutes (diesel, SP95, SP98) — pour l'instant
                           en MESURE SEULEMENT : heure de publication relevée, aucune notification
  Belgique
  - SPF Économie         : diesel, SP95, SP98, mazout
  France (affichage seulement : ne déclenche jamais de notification)
  - prix-carburants.gouv.fr : prix typique (médiane) hors autoroute et sur autoroute
  - Bulletin pétrolier UE   : mazout, moyenne nationale hebdomadaire

Notification : « Hausse / Baisse de … » au changement, « Stable - Hausse / Baisse de … le JJ/MM »
dans la notification suivante (rappel), puis « Stable ».

Canaux (secrets du dépôt) :
  - NTFY_URL                         : notifications de prix (Beta : canal Beta ; principal : canal des amis)
  - NTFY_ALERT_URL + mail « URGENT » : alertes techniques (Beta : canal Beta ; principal : canal alertes)

Sécurité : les sites sont lus sur une machine sans aucun secret (cloisonnement) ; chaque prix est
revérifié (fourchettes réalistes, écart de plus de 35 c confirmé 15 min plus tard) ; les secrets
n'apparaissent jamais dans les journaux ni dans le cache.
Chaque source est indépendante : si l'une tombe, les autres continuent.
"""

import csv
import io
import json
import os
import re
import smtplib
import ssl
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_DOWN, Decimal
from email.message import EmailMessage
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from urllib.parse import urljoin, urlparse
from bs4 import BeautifulSoup

# ─── Configuration ──────────────────────────────────────────────────
TZ = ZoneInfo("Europe/Luxembourg")
BASE_DIR = Path(__file__).resolve().parent
CACHE_FILE = BASE_DIR / "prices_cache.json"
HISTORY_FILE = BASE_DIR / "history.csv"

NTFY_URL = os.environ.get("NTFY_URL", "").strip()              # notifications de prix
NTFY_ALERT_URL = os.environ.get("NTFY_ALERT_URL", "").strip()  # alertes techniques (Beta : canal Beta ; principal : canal alertes)
MAIL_ADDRESS = os.environ.get("MAIL_ADDRESS", "").strip()
MAIL_APP_PASSWORD = os.environ.get("MAIL_APP_PASSWORD", "").replace(" ", "").strip()

# Page des graphiques (GitHub Pages du dépôt) : https://<compte>.github.io/<dépôt>/
_REPO = os.environ.get("GITHUB_REPOSITORY", "").strip()
GRAPH_URL = (f"https://{_REPO.split('/')[0].lower()}.github.io/{_REPO.split('/', 1)[1]}/"
             if "/" in _REPO else "")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36"
}
REQUEST_TIMEOUT = (10, 20)   # (connexion, lecture) en secondes
REQUEST_ATTEMPTS = 2
RETRY_DELAY = 5
# Sécurité : taille maximale acceptée pour une réponse de site (protège contre une réponse
# géante ou piégée si une source était piratée).
MAX_DOWNLOAD = 150 * 1024 * 1024  # large : l'export France complet (sans filtre) peut peser plusieurs dizaines de Mo
MAX_XLSX_UNZIPPED = 50 * 1024 * 1024

PRICE_MIN = Decimal("0.50")  # filtre large des stations françaises isolées
PRICE_MAX = Decimal("10.50")
# Sécurité : fourchettes réalistes. Un prix en dehors (erreur de lecture ou site piraté)
# est rejeté et déclenche une alerte immédiate.
PRICE_RANGES = {"diesel": (Decimal("0.70"), Decimal("4.00")), "sp95": (Decimal("0.70"), Decimal("4.00")),
                "sp98": (Decimal("0.70"), Decimal("4.00")), "mazout": (Decimal("0.40"), Decimal("3.00"))}
# Sécurité : un prix qui bouge de plus de JUMP_LIMIT d'un coup n'est accepté qu'après avoir été
# relu identique au moins JUMP_CONFIRM_MINUTES plus tard (erreur de site ou site piraté).
JUMP_LIMIT = Decimal("0.35")
JUMP_CONFIRM_MINUTES = 15
# Sécurité : une date de validité hors de cette fenêtre est considérée comme illisible.
DATE_PAST_DAYS = 365
DATE_FUTURE_DAYS = 7

FAIL_THRESHOLD = 12          # 12 runs consécutifs ≈ 1 h → alerte
NTFY_FAIL_THRESHOLD = 3      # 3 notifs refusées d'affilée ≈ 15 min → alerte
REMINDER_HOURS = 24          # rappel si un incident dure
CHAIN_GAP_ALERT_MIN = 10     # trou dans la chaîne au-delà duquel on alerte

FR_MAX_AGE_DAYS = 7          # prix de station plus vieux → ignoré (station fermée, abandonnée)
FR_MIN_STATIONS = 500        # en dessous, la médiane n'est pas fiable → échec de la source
FR_MIN_STATIONS_AUTOROUTE = 100  # beaucoup moins de stations d'autoroute que de stations sur route
FR_FAIL_THRESHOLD = 3        # la France n'est interrogée qu'à chaque notif → 3 échecs d'affilée

FUELS = ("diesel", "sp95", "sp98", "mazout")
CARBURANTS = ("diesel", "sp95", "sp98")
FUEL_LABELS = {"diesel": "Diesel", "sp95": "SP95", "sp98": "SP98", "mazout": "Mazout",
               "diesel_a": "Diesel autoroute", "sp95_a": "SP95 autoroute", "sp98_a": "SP98 autoroute"}

SOURCES = {
    # Luxembourg : annonce de L'essentiel la veille vers 18h, puis page officielle du ministère
    # (référence, à jour à minuit), petrol.lu en secours du ministère.
    # (carbu.com abandonné le 17/12/2026 : il bloque désormais les machines de GitHub.)
    "guichet_lu": {
        "label": "guichet.public.lu (Luxembourg, ministère)",
        "url": "https://guichet.public.lu/fr/citoyens/outils/prix-prod-petrol.html",
        "country": "lu",
        "fail_threshold": 288,   # ≈ 24 h : petrol.lu prend le relais entre-temps
        "relay": "petrol.lu prend le relais : les notifications du Luxembourg continuent.",
    },
    "petrol_lu": {
        "label": "petrol.lu (Luxembourg, secours)",
        "url": "https://www.petrol.lu/prix-officiels/",
        "country": "lu",
        "fail_threshold": 288,   # ≈ 24 h : c'est le secours, guichet.public.lu reste la source principale
        "relay": "guichet.public.lu reste la source principale : les notifications du Luxembourg continuent.",
    },
    "lessentiel_lu": {
        # Annonce des prix du lendemain vers 18h (l'État ne les affiche qu'à minuit). Un seul article,
        # complété à chaque changement : le numéro final reste le même quel que soit le titre.
        "label": "L'essentiel (Luxembourg, annonce de la veille)",
        "url": "https://www.lessentiel.lu/fr/story/luxembourg-le-diesel-repart-a-la-hausse-dans-les-pompes-546755991442",
        "country": "lu",
        # Seuil normal (12 passages ≈ 1 h) : alerte rapide, même si rien ne casse sans lui.
        "relay": "Le site de l'État prend le relais : les prix du Luxembourg arrivent à minuit au lieu de 18h.",
    },
    # MESURE SEULEMENT (décembre 2026) : le bot relève à quelle heure le STATEC publie, sans
    # notification. Ordre prévu ensuite : L'essentiel, STATEC, guichet.public.lu, petrol.lu.
    "statec_lu": {
        "label": "STATEC (Luxembourg, mesure seulement)",
        "url": "https://lustat.statec.lu/rest/data/",
        "urls": [f"https://lustat.statec.lu/rest/data/LU1,DSD_PRIX_ESSENCE@{flow},1.0/all"
                 for flow in ("DF_E5302", "DF_E5301")],   # diesel ; SP95 et SP98
        "params": {"format": "jsondata"},
        # Délais courts et un seul essai : une source en mesure ne doit jamais ralentir le passage
        # des 5 min (au pire 2 × 15 s, pendant que les autres sites sont lus en parallèle).
        "timeout": (5, 10),
        "attempts": 1,
        "country": "lu",
        "fail_threshold": 288,   # ≈ 24 h : simple mesure, rien ne dépend encore de lui
        "relay": "Rien ne change pour les notifications : le STATEC est encore en mesure seulement.",
    },
    "spf_be": {
        "label": "SPF Économie (Belgique)",
        "url": "https://petrolprices.economie.fgov.be/petrolprices/?locale=fr",
        "country": "be",
    },
    "fr_stations": {
        "label": "prix-carburants.gouv.fr (France)",
        "url": "https://data.economie.gouv.fr/api/explore/v2.1/catalog/datasets/"
               "prix-des-carburants-en-france-flux-instantane-v2/exports/json",
        "params": {"select": "pop,gazole_prix,gazole_maj,gazole_rupture_type,"
                             "e10_prix,e10_maj,e10_rupture_type,"
                             "sp98_prix,sp98_maj,sp98_rupture_type"},
        "timeout": (10, 90),
        "country": "fr",
        "display_only": True,
    },
    "fr_fioul": {
        "label": "Bulletin pétrolier UE (mazout France)",
        "url": "https://energy.ec.europa.eu/document/download/"
               "264c2d0f-f161-4ea3-a777-78faae59bea0_en?filename="
               "Weekly%20Oil%20Bulletin%20Weekly%20prices%20with%20Taxes%20-%202024-02-19.xlsx",
        "country": "fr",
        "display_only": True,
    },
}

MAIN_SOURCES = ("guichet_lu", "petrol_lu", "lessentiel_lu", "spf_be")   # déclenchent les notifs
MEASURE_SOURCES = ("statec_lu",)                                          # lues et mesurées, sans notif
FR_SOURCES = ("fr_stations", "fr_fioul")                                  # affichage seulement


class SourceError(Exception):
    """Échec d'une source. immediate=True → alerte sans attendre 1 h."""

    def __init__(self, message, immediate=False):
        super().__init__(message)
        self.immediate = immediate


# ─── Utilitaires ────────────────────────────────────────────────────
def now_local():
    return datetime.now(TZ)


# ─── Secrets : jamais visibles dans les journaux publics ni dans le cache public ───
# GitHub ne masque que la valeur exacte d'un secret (ex. l'adresse ntfy complète). Un message
# d'erreur qui ne contient que le nom du canal (« url: /mon-canal ») passerait en clair :
# on retire donc aussi chaque morceau sensible, partout où le bot écrit quelque chose.
def _secret_parts():
    parts = set()
    for value in (os.environ.get("NTFY_URL", ""), os.environ.get("NTFY_ALERT_URL", ""),
                  os.environ.get("MAIL_ADDRESS", ""), os.environ.get("MAIL_APP_PASSWORD", "")):
        value = value.strip()
        if len(value) < 6:
            continue
        parts.add(value)
        parts.add(value.replace(" ", ""))
        m = re.match(r"^https?://([^/]+)/+([^/?#]+)", value)
        if m:
            parts.add(m.group(2))               # nom du canal seul
            parts.add(f"{m.group(1)}/{m.group(2)}")
        if "@" in value and value.split("@")[0].lower() not in os.environ.get("GITHUB_REPOSITORY", "").lower():
            parts.add(value.split("@")[0])      # identifiant du mail
    return sorted((p for p in parts if len(p) >= 6), key=len, reverse=True)


_SECRET_PARTS = _secret_parts()
if os.environ.get("GITHUB_ACTIONS") == "true":
    for _part in _SECRET_PARTS:
        print(f"::add-mask::{_part}", flush=True)  # masqués aussi par GitHub dans tout le journal


def redact(text):
    text = str(text)
    for part in _SECRET_PARTS:
        text = text.replace(part, "***")
    return text


def log(msg):
    print(redact(f"[{now_local():%H:%M:%S}] {msg}"), flush=True)


PRICE_RE = re.compile(r"(\d+)[.,](\d+)")
DATE_RE = re.compile(r"(\d{1,2})[./](\d{1,2})[./](\d{4})")


def parse_price(text):
    m = PRICE_RE.search(text or "")
    return Decimal(f"{m.group(1)}.{m.group(2)}") if m else None


def parse_date(text):
    m = DATE_RE.search(text or "")
    if not m:
        return None
    try:
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
    except ValueError:
        return None


def check_range(source, fuel, price):
    low, high = PRICE_RANGES[fuel.removesuffix("_a")]
    if not (low <= price <= high):
        raise SourceError(
            f"Prix {FUEL_LABELS[fuel]} hors fourchette sur {SOURCES[source]['label']} : "
            f"{price} € (attendu entre {low} € et {high} €)",
            immediate=True,
        )
    return price


def plausible_date(d, today=None):
    """Date de validité crédible (pas d'année 2099 ni de date très ancienne), sinon None."""
    if d is None:
        return None
    today = today or now_local().date()
    if today - timedelta(days=DATE_PAST_DAYS) <= d <= today + timedelta(days=DATE_FUTURE_DAYS):
        return d
    log(f"  ⚠️ Date de validité invraisemblable ignorée : {d.isoformat()}")
    return None


def trunc3(value):
    """Tronque à 3 décimales, comme l'affichage en station (jamais au-dessus du maximum)."""
    return value.quantize(Decimal("0.001"), rounding=ROUND_DOWN)


def fmt_price(value):
    return f"{trunc3(value):.3f}€"


def fmt_date(d):
    return d.strftime("%d/%m") if d else "?"


def fmt_dt(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.astimezone(TZ).strftime("%d/%m/%Y à %H:%M")


def minutes_between(start, end):
    return int((end - start).total_seconds() // 60)


def cell_text(cell):
    return cell.get_text(" ", strip=True).replace("\xa0", " ")


def own_rows(table):
    """Lignes du tableau lui-même, sans celles d'éventuels tableaux imbriqués."""
    return [r for r in table.find_all("tr") if r.find_parent("table") is table]


# ─── Récupération ───────────────────────────────────────────────────
def read_limited(r):
    """Lit la réponse en refusant tout ce qui dépasse MAX_DOWNLOAD (jamais tout en mémoire d'un coup)."""
    with r:
        declared = r.headers.get("Content-Length")
        if declared and declared.isdigit() and int(declared) > MAX_DOWNLOAD:
            raise SourceError(f"Réponse refusée : trop volumineuse ({int(declared) // 1048576} Mo annoncés)")
        chunks, total = [], 0
        for chunk in r.iter_content(chunk_size=65536):
            total += len(chunk)
            if total > MAX_DOWNLOAD:
                raise SourceError("Réponse refusée : trop volumineuse")
            chunks.append(chunk)
        return b"".join(chunks)


def site_of(url):
    host = (urlparse(url).hostname or "").lower()
    return ".".join(host.split(".")[-2:])


def http_get(url, timeout, params):
    """GET qui refuse toute redirection vers un autre site ou en clair (http)."""
    site = site_of(url)
    for _ in range(6):
        r = requests.get(url, headers=HEADERS, timeout=timeout, params=params, stream=True,
                         allow_redirects=False)
        if not r.is_redirect:
            return r
        target = urljoin(r.url, r.headers.get("Location", ""))
        r.close()
        if urlparse(target).scheme != "https" or site_of(target) != site:
            raise SourceError(f"Redirection refusée vers {urlparse(target).hostname or '?'} "
                              f"(seul {site} est autorisé)")
        url, params = target, None
    raise SourceError("Trop de redirections")


def fetch(url, timeout=REQUEST_TIMEOUT, params=None, attempts=REQUEST_ATTEMPTS):
    last_error = None
    for attempt in range(1, attempts + 1):
        try:
            r = http_get(url, timeout, params)
            if r.status_code == 400 and params:
                # Paramètre refusé par l'API : on retente sans filtre plutôt que d'échouer.
                log(f"  ⚠️ Paramètres refusés par {url} — nouvelle tentative sans filtre.")
                r.close()
                params = None
                r = http_get(url, timeout, None)
            r.raise_for_status()
            return read_limited(r)
        except requests.RequestException as e:
            last_error = e
            log(f"  ⏳ Tentative {attempt}/{attempts} échouée sur {url} : {e}")
            if attempt < attempts:
                time.sleep(RETRY_DELAY)
    raise SourceError(f"Site injoignable : {last_error}")


# ─── Lecture des pages : une fonction par source ────────────────────
MOIS_FR = {"janvier": 1, "février": 2, "fevrier": 2, "mars": 3, "avril": 4, "mai": 5, "juin": 6,
           "juillet": 7, "août": 8, "aout": 8, "septembre": 9, "octobre": 10, "novembre": 11,
           "décembre": 12, "decembre": 12}
GUICHET_ROWS = {"sp95": "essence 95", "sp98": "essence 98", "diesel": "gasoil diesel",
                "mazout": "gasoil chauffage"}


def parse_guichet_lu(html):
    """Page officielle du ministère : « Prix applicables à partir du 17 décembre 2026 », puis des
    tableaux dont on lit la colonne « Avec TVA » des lignes Essence 95/98, Gasoil diesel et
    Gasoil chauffage (≥ 1.500 l)."""
    soup = BeautifulSoup(html, "html.parser")
    text = " ".join(soup.get_text(" ").split())
    d = None
    m = re.search(r"applicables?\s+à\s+partir\s+du\s+(\d{1,2})(?:er)?\s+([a-zéèêûôà]+)\s+(\d{4})", text, re.I)
    if m and m.group(2).lower() in MOIS_FR:
        try:
            d = date(int(m.group(3)), MOIS_FR[m.group(2).lower()], int(m.group(1)))
        except ValueError:
            d = None

    prices = {}
    for table in soup.find_all("table"):
        col = None
        for row in own_rows(table):
            cells = row.find_all(["th", "td"])
            texts = [cell_text(c).lower() for c in cells]
            if col is None:
                if any("avec tva" in t for t in texts):
                    col = next(i for i, t in enumerate(texts) if "avec tva" in t)
                continue
            if len(cells) <= col or not texts:
                continue
            for fuel, start_label in GUICHET_ROWS.items():
                if fuel in prices or not texts[0].startswith(start_label):
                    continue
                if fuel == "mazout" and "1.500" not in texts[0] and "1500" not in texts[0]:
                    continue  # seule la livraison ≥ 1.500 l, comme sur petrol.lu
                price = parse_price(cell_text(cells[col]))
                if price is not None:
                    prices[fuel] = check_range("guichet_lu", fuel, price)

    missing = [FUEL_LABELS[f] for f in GUICHET_ROWS if f not in prices]
    if missing:
        raise SourceError(f"Prix introuvables sur guichet.public.lu : {', '.join(missing)}")
    return prices, {f: d for f in prices}


PETROL_COLUMNS = (("sp98", lambda t: "98" in t), ("sp95", lambda t: "95" in t),
                  ("diesel", lambda t: t == "diesel"), ("mazout", lambda t: "bts" in t))


def parse_petrol_lu(html):
    """Secours. Tableau « Prix maxima » : on lit la ligne TVAC la plus récente, colonnes
    Super 98, Super 95, Diesel et Gasoil chauff. BTS repérées par leur en-tête.
    La date d'une ligne est le jour où ses prix s'appliquent (mesuré le 19/12/2026 : ligne du
    19/12 apparue à 00h06, prix valables le 19/12). petrol.lu n'ajoute une ligne qu'à chaque
    changement, alors que le ministère redate sa page chaque jour : ses dates sont donc souvent
    plus anciennes, ce qui est normal."""
    soup = BeautifulSoup(html, "html.parser")
    container = soup.find("div", class_="prices-table")
    table = container.find("table") if container else soup.find("table")
    if table is None:
        raise SourceError("Tableau des prix introuvable sur petrol.lu")

    rows = own_rows(table)
    cols = {}
    for row in rows:
        cells = row.find_all(["th", "td"])
        if cells and "date" in cell_text(cells[0]).lower():
            for i, c in enumerate(cells):
                t = cell_text(c).lower()
                for fuel, match in PETROL_COLUMNS:
                    if fuel not in cols and match(t):
                        cols[fuel] = i
                        break
            break
    missing = [FUEL_LABELS[f] for f, _ in PETROL_COLUMNS if f not in cols]
    if missing:
        raise SourceError(f"Colonnes introuvables sur petrol.lu : {', '.join(missing)}")

    best = None
    for row in rows:
        cells = row.find_all(["td", "th"])
        if len(cells) <= max(cols.values()) or cell_text(cells[-1]).upper() != "TVAC":
            continue
        values = {f: parse_price(cell_text(cells[i])) for f, i in cols.items()}
        if any(v is None for v in values.values()):
            continue
        d = parse_date(cell_text(cells[0]))
        if best is None or (d and (best[0] is None or d > best[0])):
            best = (d, values)

    if best is None:
        raise SourceError("Ligne TVAC des prix introuvable sur petrol.lu")
    applies, values = best
    return ({f: check_range("petrol_lu", f, v) for f, v in values.items()},
            {f: applies for f in values})


JOURS_FR = ("lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche")
ANNONCE_RE = re.compile(r"Voici les prix affichés à partir d[ue]s?\s+(?:(lundi|mardi|mercredi|jeudi|vendredi|"
                        r"samedi|dimanche)\s+)?(\d{1,2})(?:er)?\s+([a-zéû]+)(?:\s+(\d{4}))?\s*:", re.I)
ANNONCE_FUELS = {"sp95": r"Essence\s*95", "sp98": r"Essence\s*98", "diesel": r"Diesel"}


def annonce_date(weekday, day, month_name, year, today):
    """Date d'une section (« samedi 19 décembre »), année déduite : la plus proche d'aujourd'hui.
    Le jour de la semaine doit correspondre : une faute de frappe sur la date invalide la section."""
    month = MOIS_FR.get(month_name.lower())
    if month is None:
        return None
    candidates = []
    for y in ([int(year)] if year else (today.year - 1, today.year, today.year + 1)):
        try:
            candidates.append(date(y, month, int(day)))
        except ValueError:
            pass
    if not candidates:
        return None
    d = min(candidates, key=lambda c: abs((c - today).days))
    if weekday and JOURS_FR[d.weekday()] != weekday.lower():
        return None
    return d


SECTION_RE = re.compile(r"(\d{2})\.(\d{2})\.(\d{4})\s+(lu|ma|me|je|ve|sa|di)\.?\s+(\d{1,2}):(\d{2})", re.I)
JOURS_ABR = ("lu", "ma", "me", "je", "ve", "sa", "di")
LENDEMAIN_RE = r"\bminuit\b|\bdemain\b"


VARIATION_RE = r"\s*(?:euros?)?\s*\(\s*(stable|([+\-−–])\s*(\d+(?:[,.]\d+)?)\s*centimes?)\s*\)"
ACTUALISE_RE = re.compile(r"Actualisé\s+(?:le\s+)?(\d{1,2})\.?\s+([a-zéû]+)\.?\s+(\d{4}),?\s+(\d{1,2}):(\d{2})", re.I)


def annonce_variations(chunk):
    """Variation écrite à côté de chaque prix : « (+ 2,5 centimes) » → +0,025 ; « (stable) » → 0."""
    out = {}
    for fuel, label in ANNONCE_FUELS.items():
        m = re.search(label + r"\s*:\s*\d[,.]\d{2,3}(?!\d)" + VARIATION_RE, chunk, re.I)
        if not m:
            continue
        if m.group(1).lower() == "stable":
            out[fuel] = Decimal("0")
        else:
            cents = Decimal(m.group(3).replace(",", "."))
            out[fuel] = (-cents if m.group(2) in "-−–" else cents) / 100
    return out


def check_annonce(prices, variations, d, known):
    """Contrôle de cohérence : prix actuel + variation écrite par le journal = prix annoncé.
    Faute de frappe ou faux prix → l'annonce est refusée (le prix officiel arrive à minuit)."""
    for fuel, value in prices.items():
        if fuel not in variations or fuel not in known:
            continue
        ref, ref_date = known[fuel]
        if ref_date and ref_date >= d:
            continue  # annonce déjà appliquée (ou confirmée par l'État) : rien à recalculer
        expected = ref + variations[fuel]
        if abs(expected - value) > Decimal("0.0005"):
            sign = "stable" if variations[fuel] == 0 else f"{variations[fuel] * 100:+.1f} centimes".replace(".", ",")
            raise SourceError(f"Annonce incohérente de L'essentiel : {FUEL_LABELS[fuel]} {fmt_price(value)} annoncé "
                              f"« {sign} », alors que le prix actuel est {fmt_price(ref)} "
                              f"({fmt_price(expected)} attendu). Pas de notif à 18h : le prix officiel "
                              "arrivera à minuit.", immediate=True)


def annonce_prices(chunk):
    """Prix d'une section (« Essence 95: 1,583 », « Diesel: 1,745 euro »). Un carburant absent
    n'est simplement pas annoncé ; cité deux fois ou avec un prix illisible → section douteuse (None)."""
    prices = {}
    for fuel, label in ANNONCE_FUELS.items():
        found = re.findall(label + r"\s*:\s*(\d)[,.](\d{2,3})(?!\d)", chunk, re.I)
        cited = len(re.findall(label + r"\s*:", chunk, re.I))
        if len(found) > 1 or cited != len(found):
            return None  # cité deux fois, ou cité avec un prix illisible (« 17,45 ») : section douteuse
        if found:
            units, decimals = found[0]
            prices[fuel] = Decimal(f"{units}.{decimals}")
    return prices or None


def parse_lessentiel_lu(html, today=None, known=None):
    """Article de L'essentiel complété à chaque changement de prix. Chaque mise à jour est une
    section qui commence par sa date et son heure de publication (« 21.12.2026 lu 17:59 »), suivie
    d'un texte et de la liste des prix (« Essence 95: 1,583 (+ 2,5 centimes) »).
    Jour où les prix s'appliquent :
      1. la phrase « Voici les prix affichés à partir du samedi 19 décembre » quand elle existe ;
      2. sinon le lendemain de la publication, si le texte le dit (« dès minuit », « demain »).
    Le texte de présentation change d'une fois à l'autre (le 21/12, pas de phrase « Voici les prix… ») :
    seuls la date de la section et la liste des prix sont indispensables.
    On garde la section qui s'applique le plus tard ; un carburant absent n'est pas annoncé.
    Contrôle de cohérence : prix actuel + variation écrite (« + 2,5 centimes », « stable ») = prix
    annoncé, sinon l'annonce est refusée.
    Trois filets contre une panne silencieuse (alerte immédiate, le prix officiel arrive à minuit) :
      1. plus aucune mise à jour datée reconnue (structure de la page changée) ;
      2. la mise à jour la plus récente (moins d'un jour) est illisible ;
      3. « Actualisé le … » plus récent que la dernière mise à jour reconnue."""
    today = today or now_local().date()
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    text = " ".join(soup.get_text(" ").split())
    best = None
    newest = None   # (date et heure de publication, section lue correctement ?)
    heads = list(SECTION_RE.finditer(text))
    for i, h in enumerate(heads):
        try:
            published = date(int(h.group(3)), int(h.group(2)), int(h.group(1)))
            stamp = datetime(published.year, published.month, published.day, int(h.group(5)), int(h.group(6)))
        except ValueError:
            continue
        if JOURS_ABR[published.weekday()] != h.group(4).lower():
            continue  # jour de la semaine incohérent avec la date : section ignorée
        if newest is None or stamp > newest[0]:
            newest = (stamp, False)
        end = heads[i + 1].start() if i + 1 < len(heads) else min(len(text), h.end() + 1500)
        chunk = text[h.end():end]
        m = ANNONCE_RE.search(chunk)
        if m:
            d = annonce_date(m.group(1), m.group(2), m.group(3), m.group(4), published)
            prices_part = chunk[m.end():]
        elif re.search(LENDEMAIN_RE, chunk, re.I):
            d = published + timedelta(days=1)
            prices_part = chunk
        else:
            continue  # date d'application introuvable : rien n'est deviné
        if d is None or not (published <= d <= published + timedelta(days=ANNONCE_MAX_DAYS)):
            continue
        prices = annonce_prices(prices_part[:600])
        if not prices:
            continue
        if newest[0] == stamp:
            newest = (stamp, True)
        if best is None or d > best[0]:
            best = (d, prices, annonce_variations(prices_part[:600]))
    if not heads:
        # Filet 1 : plus aucune mise à jour datée → la page a changé de structure.
        raise SourceError("Structure de l'article de L'essentiel changée : plus aucune mise à jour datée "
                          "(« 21.12.2026 lu 17:59 ») n'est reconnue", immediate=True)
    if newest and not newest[1] and newest[0].date() >= today - timedelta(days=1):
        # Filet 2 : nouvelle mise à jour illisible (texte ou liste de prix d'une autre forme).
        raise SourceError(f"Nouvelle mise à jour de L'essentiel ({newest[0]:%d/%m à %H:%M}) illisible : "
                          "le format de l'article a peut-être changé", immediate=True)
    act = ACTUALISE_RE.search(text)
    if act and MOIS_FR.get(act.group(2).lower()):
        try:
            updated = date(int(act.group(3)), MOIS_FR[act.group(2).lower()], int(act.group(1)))
        except ValueError:
            updated = None
        # Filet 3 : « Actualisé le 21/12 » alors que la dernière mise à jour reconnue date d'un
        # autre jour → une mise à jour a été ajoutée sous une forme que le bot ne reconnaît pas.
        if updated and newest and updated > newest[0].date() and updated >= today - timedelta(days=1):
            raise SourceError(f"L'essentiel indique une mise à jour le {updated:%d/%m}, mais le bot n'y trouve "
                              f"aucune mise à jour datée après le {newest[0]:%d/%m}", immediate=True)
    else:
        log("  ⚠️ L'essentiel : mention « Actualisé … » introuvable (contrôle n°3 sauté).")
    if best is None:
        raise SourceError("Aucune section datée avec des prix lisibles sur L'essentiel")
    d, prices, variations = best
    check_annonce(prices, variations, d, known or {})
    return ({f: check_range("lessentiel_lu", f, v) for f, v in prices.items()},
            {f: d for f in prices})


STATEC_FUELS = {"DIE": "diesel", "SP95": "sp95", "SP98": "sp98"}


def parse_statec_lu(raws):
    """Interface officielle du STATEC (SDMX, format « jsondata ») : une série par carburant, une
    observation par date de changement de prix. On garde la plus récente de chaque carburant ;
    sa date est le jour où le prix s'applique."""
    prices, dates = {}, {}
    for raw in raws:
        try:
            data = json.loads(raw)["data"]
            st = data["structures"][0]
            periods = [v["id"] for v in st["dimensions"]["observation"][0]["values"]]
            dims = st["dimensions"]["series"]
            pos = next(i for i, d in enumerate(dims) if d["id"] == "MOTOR_ENERGY")
            labels = [v["id"] for v in dims[pos]["values"]]
            series = data["dataSets"][0]["series"]
        except (ValueError, KeyError, IndexError, TypeError, StopIteration):
            raise SourceError("Réponse du STATEC de forme inattendue")
        for key, serie in series.items():
            fuel = STATEC_FUELS.get(labels[int(key.split(":")[pos])])
            if fuel is None:
                continue
            obs = [(periods[int(i)], v[0]) for i, v in (serie.get("observations") or {}).items()
                   if v and isinstance(v[0], (int, float)) and _RE_DAY.match(periods[int(i)])]
            if not obs:
                continue
            day, value = max(obs)
            prices[fuel] = check_range("statec_lu", fuel, Decimal(str(value)).quantize(Decimal("0.001")))
            dates[fuel] = date.fromisoformat(day)
    if set(prices) != set(STATEC_FUELS.values()):
        raise SourceError(f"STATEC : carburants manquants ({', '.join(sorted(set(STATEC_FUELS.values()) - set(prices)))})")
    return prices, dates


def parse_spf_be(html):
    """Tarif officiel : « Produits pétroliers : tarif valable à partir du JJ.MM.AAAA »."""
    soup = BeautifulSoup(html, "html.parser")
    text = " ".join(soup.get_text(" ").split())
    m = re.search(r"valable\s+(?:à|a)\s+partir\s+du\s+(\d{1,2}[./]\d{1,2}[./]\d{4})",
                  text, re.IGNORECASE)
    valid_from = parse_date(m.group(1)) if m else None

    rows = soup.select("tbody#petrolTable_data tr") or soup.find_all("tr")
    prices = {}
    for row in rows:
        cells = row.find_all("td")
        if len(cells) < 2:
            continue
        label = cell_text(cells[0]).lower()
        price = parse_price(cell_text(cells[1]))
        if price is None:
            continue
        fuel = None
        if "95" in label and "e10" in label:
            fuel = "sp95"
        elif "98" in label and "e5" in label:
            fuel = "sp98"
        elif "diesel" in label and "b7" in label:
            fuel = "diesel"
        elif "chauffage" in label and "partir de 2000" in label:
            fuel = "mazout"
        if fuel:
            prices[fuel] = check_range("spf_be", fuel, price)

    missing = [FUEL_LABELS[f] for f in FUELS if f not in prices]
    if missing:
        raise SourceError(f"Prix manquants sur le site du SPF Économie : {', '.join(missing)}")
    return prices, {f: valid_from for f in FUELS}


def parse_fr_stations(raw):
    """Flux officiel des ~10 000 stations françaises : médiane des prix des stations
    hors autoroute (pop = "R") et, séparément, des stations d'autoroute (pop = "A").
    Même méthode pour les deux : prix de moins de FR_MAX_AGE_DAYS jours, ruptures et
    valeurs aberrantes exclues. Clés : diesel/sp95/sp98 (route), diesel_a/sp95_a/sp98_a."""
    try:
        data = json.loads(raw)
    except ValueError as e:
        raise SourceError(f"Réponse illisible de prix-carburants.gouv.fr : {e}")
    if isinstance(data, dict):
        data = data.get("results", [])
    if not isinstance(data, list):
        raise SourceError("Format inattendu des données de prix-carburants.gouv.fr")

    keys = {"diesel": "gazole", "sp95": "e10", "sp98": "sp98"}
    cutoff = datetime.now(timezone.utc) - timedelta(days=FR_MAX_AGE_DAYS)
    values = {fuel + suffix: [] for suffix in ("", "_a") for fuel in keys}
    for station in data:
        if not isinstance(station, dict) or station.get("pop") not in ("R", "A"):
            continue
        suffix = "" if station.get("pop") == "R" else "_a"
        for fuel, key in keys.items():
            price, updated = station.get(f"{key}_prix"), station.get(f"{key}_maj")
            if price is None or not updated:
                continue
            if station.get(f"{key}_rupture_type") == "temporaire":
                continue
            try:
                when = datetime.fromisoformat(str(updated))
                price = Decimal(str(price))
            except (ValueError, ArithmeticError):
                continue
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            if when < cutoff or not (PRICE_MIN <= price <= PRICE_MAX):
                continue  # prix périmé ou aberrant d'une station isolée : ignoré
            values[fuel + suffix].append(price)

    prices = {}
    for fuel, vals in values.items():
        minimum = FR_MIN_STATIONS_AUTOROUTE if fuel.endswith("_a") else FR_MIN_STATIONS
        if len(vals) < minimum:
            raise SourceError(f"Trop peu de stations à jour pour le {FUEL_LABELS[fuel]} "
                              f"sur prix-carburants.gouv.fr ({len(vals)}, minimum {minimum})")
        prices[fuel] = check_range("fr_stations", fuel, statistics.median(vals))
    log("  🇫🇷 Stations retenues : "
        + ", ".join(f"{FUEL_LABELS[f]} {len(v)}" for f, v in values.items()))
    today = now_local().date()
    return prices, {fuel: today for fuel in prices}


def parse_fr_fioul(raw):
    """Bulletin pétrolier hebdomadaire de la Commission européenne (prix avec taxes) :
    ligne « France », colonne « Gas oil de chauffage », date du relevé en tête de fichier."""
    import zipfile
    from openpyxl import load_workbook
    # Sécurité : un fichier Excel est une archive ZIP. On vérifie sa taille une fois décompressé
    # avant de l'ouvrir (protège contre une « bombe » de décompression), et openpyxl lit le XML
    # via defusedxml (protège contre les pièges XML).
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            if sum(i.file_size for i in z.infolist()) > MAX_XLSX_UNZIPPED:
                raise SourceError("Fichier du Bulletin pétrolier refusé : trop volumineux une fois décompressé")
    except zipfile.BadZipFile as e:
        raise SourceError(f"Fichier du Bulletin pétrolier illisible : {e!r}")
    try:
        workbook = load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
    except Exception as e:
        raise SourceError(f"Fichier du Bulletin pétrolier illisible : {e!r}")
    rows = list(workbook.worksheets[0].iter_rows(values_only=True))

    col = None
    for row in rows[:5]:
        for i, cell in enumerate(row):
            text = str(cell).lower() if cell is not None else ""
            if "chauffage" in text or "heating gas oil" in text:
                col = i
                break
        if col is not None:
            break
    if col is None:
        raise SourceError("Colonne « Gas oil de chauffage » introuvable dans le Bulletin pétrolier")

    bulletin_date, divisor = None, Decimal(1)
    for row in rows[:5]:
        for cell in row:
            if bulletin_date is None:
                bulletin_date = bulletin_cell_date(cell)
        unit = row[col] if len(row) > col else None
        if isinstance(unit, str) and unit.strip().lower().replace(" ", "") == "1000l":
            divisor = Decimal(1000)

    for row in rows:
        if row and isinstance(row[0], str) and row[0].strip().lower() == "france":
            value = row[col] if len(row) > col else None
            if value is None:
                raise SourceError("Prix du fioul France absent du Bulletin pétrolier")
            price = Decimal(str(value)) / divisor
            return ({"mazout": check_range("fr_fioul", "mazout", price)},
                    {"mazout": bulletin_date})
    raise SourceError("Ligne « France » introuvable dans le Bulletin pétrolier")


def bulletin_cell_date(cell):
    """Date du Bulletin pétrolier, quelle que soit la façon dont la Commission l'enregistre :
    vraie date Excel (jusqu'au 07/12/2026), texte « 2026-12-14 » (depuis le 16/12/2026),
    texte « 14/12/2026 » ou « 14.12.2026 », ou numéro de série Excel."""
    found = None
    if isinstance(cell, datetime):
        found = cell.date()
    elif isinstance(cell, date):
        found = cell
    elif isinstance(cell, (int, float)) and not isinstance(cell, bool) and 40000 < cell < 80000:
        found = date(1899, 12, 30) + timedelta(days=int(cell))
    elif isinstance(cell, str):
        text = cell.strip()
        for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d.%m.%Y", "%d-%m-%Y", "%Y-%m-%d %H:%M:%S"):
            try:
                found = datetime.strptime(text, fmt).date()
                break
            except ValueError:
                pass
    if found and 2020 <= found.year <= 2100:
        return found
    return None


PARSERS = {"guichet_lu": parse_guichet_lu, "petrol_lu": parse_petrol_lu, "statec_lu": parse_statec_lu,
           "lessentiel_lu": parse_lessentiel_lu, "spf_be": parse_spf_be,
           "fr_stations": parse_fr_stations, "fr_fioul": parse_fr_fioul}


def fetch_source(name, known_lu=None):
    source = SOURCES[name]
    try:
        opts = {"timeout": source.get("timeout", REQUEST_TIMEOUT), "params": source.get("params"),
                "attempts": source.get("attempts", REQUEST_ATTEMPTS)}
        raw = fetch((source.get("urls") or [source["url"]])[0], **opts)
        if name == "lessentiel_lu":
            prices, dates = PARSERS[name](raw, known=known_lu)
        elif source.get("urls"):
            raws = [raw] + [fetch(u, **opts) for u in source["urls"][1:]]
            prices, dates = PARSERS[name](raws)
        else:
            prices, dates = PARSERS[name](raw)
        return prices, {f: plausible_date(d) for f, d in dates.items()}
    except SourceError as e:
        return e
    except Exception as e:  # bug de parsing inattendu : traité comme un échec de source
        return SourceError(f"Erreur inattendue : {e!r}")


def known_lu_prices(cache):
    """Prix connus du Luxembourg {carburant: (prix, date)}, pour vérifier les annonces de L'essentiel."""
    known = {}
    for fuel, e in (cache or {}).get("prices", {}).get("lu", {}).items():
        try:
            known[fuel] = (Decimal(e["value"]), date.fromisoformat(e["date"]) if e.get("date") else None)
        except (KeyError, ValueError, ArithmeticError):
            continue
    return known


def fetch_all(names, cache=None):
    known_lu = known_lu_prices(cache)
    with ThreadPoolExecutor(max_workers=len(names)) as pool:
        futures = {name: pool.submit(fetch_source, name, known_lu) for name in names}
        return {name: f.result() for name, f in futures.items()}


# ─── Cache ──────────────────────────────────────────────────────────
def empty_cache():
    return {"version": 2, "prices": {"lu": {}, "be": {}, "fr": {}}, "health": {}, "incidents": {},
            "fioul_watch": {}, "last_notif": {}, "pending": {}}


def load_cache():
    if not CACHE_FILE.exists():
        return empty_cache()
    try:
        data = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as e:
        log(f"⚠️ Cache illisible ({e}) — on repart de zéro.")
        return empty_cache()

    if data.get("version") == 2:
        for key, value in empty_cache().items():
            data.setdefault(key, value)
        for country in ("lu", "be", "fr"):
            data["prices"].setdefault(country, {})
        return data

    # Très ancien format (V1, avant octobre 2026) : {"lu": {...}, "be": {...}}
    cache = empty_cache()
    for country in ("lu", "be"):
        for fuel, value in (data.get(country) or {}).items():
            if fuel in FUELS and isinstance(value, (int, float)):
                cache["prices"][country][fuel] = {"value": str(Decimal(str(value))), "date": None}
    log("Ancien cache converti au nouveau format.")
    return cache


def save_cache(cache):
    tmp = CACHE_FILE.with_suffix(".tmp")
    tmp.write_text(redact(json.dumps(cache, indent=2, ensure_ascii=False, sort_keys=True)) + "\n",
                   encoding="utf-8")
    os.replace(tmp, CACHE_FILE)


def append_history(rows):
    """Historique des prix (history.csv), lu par la page des graphiques. Écrit seulement après
    l'envoi de la notification : le site ne montre jamais un prix avant la notification."""
    if not rows:
        return
    new_file = not HISTORY_FILE.exists()
    with HISTORY_FILE.open("a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["detecte_le", "source", "carburant",
                             "ancien_prix", "nouveau_prix", "valable_des"])
        writer.writerows(rows)


# ─── Envois ─────────────────────────────────────────────────────────
def send_ntfy(url, title, message, priority="high", tags=""):
    """Retourne (succès, erreur). Aucun lien « Click » : toucher la notif ouvre toujours l'app ntfy
    (la page des graphiques reste un lien secondaire, en bas du message)."""
    if not url:
        log(f"⚠️ Canal ntfy non configuré — message non envoyé :\n{title}\n{message}")
        return True, None
    headers = {"Title": title.encode("utf-8"), "Priority": priority, "Tags": tags}
    try:
        r = requests.post(
            url,
            data=message.encode("utf-8"),
            headers=headers,
            timeout=15,
        )
        r.raise_for_status()
        return True, None
    except requests.RequestException as e:
        log(f"❌ Envoi ntfy échoué : {e}")
        return False, str(e)


def send_mail(subject, body):
    if not (MAIL_ADDRESS and MAIL_APP_PASSWORD):
        log("⚠️ MAIL_ADDRESS ou MAIL_APP_PASSWORD non configuré — mail non envoyé.")
        return True
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = MAIL_ADDRESS
    msg["To"] = MAIL_ADDRESS
    msg.set_content(body)
    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30,
                              context=ssl.create_default_context()) as server:
            server.login(MAIL_ADDRESS, MAIL_APP_PASSWORD)
            server.send_message(msg)
        log(f"📧 Mail envoyé : {subject}")
        return True
    except Exception as e:
        log(f"❌ Envoi du mail échoué : {e!r}")
        return False


def send_alert_once(title, body):
    """Alerte ponctuelle (pas d'incident suivi) : mail + canal d'alertes."""
    send_mail(f"URGENT !!!! Fuel Alert Bot — {title}", body)
    send_ntfy(NTFY_ALERT_URL, f"🔧 {title}", body, priority="urgent", tags="warning")


def send_info(title, body):
    """Simple information sur le canal d'alertes (pas d'incident suivi, pas de mail)."""
    ok, _ = send_ntfy(NTFY_ALERT_URL, title, body, priority="default", tags="information_source")  # ℹ️ ajouté par ntfy
    return ok


class Alerts:
    """Incidents suivis dans le cache (mail + canal d'alertes) : une alerte à l'ouverture, un rappel
    toutes les 24 h, un message « Résolu » à la fermeture."""

    def __init__(self, cache, now):
        self.incidents = cache["incidents"]
        self.now = now
        self.resolved = []

    def open(self, key, title, body):
        if key not in self.incidents:
            self.incidents[key] = {
                "title": title, "body": body,
                "opened": self.now.isoformat(timespec="seconds"),
                "mail_sent": False, "ntfy_sent": False,
                "last_sent": None, "reminder": False,
            }
            log(f"🚨 Incident ouvert : {title}")

    def resolve(self, key):
        incident = self.incidents.pop(key, None)
        if incident:
            self.resolved.append(incident)
            log(f"✅ Incident résolu : {incident['title']}")

    def any_open(self):
        return bool(self.incidents)

    def flush(self):
        for inc in self.incidents.values():
            if inc["mail_sent"] and inc["ntfy_sent"] and inc["last_sent"]:
                if self.now - datetime.fromisoformat(inc["last_sent"]) >= timedelta(hours=REMINDER_HOURS):
                    inc.update(mail_sent=False, ntfy_sent=False, reminder=True)

            prefix = "(Rappel) " if inc["reminder"] else ""
            body = (f"{inc['body']}\n\nIncident ouvert le {fmt_dt(inc['opened'])}.\n"
                    "Le bot continue de tourner et t'enverra un message « Résolu » "
                    "dès que le problème disparaît.")
            sent_now = False
            if not inc["mail_sent"]:
                inc["mail_sent"] = send_mail(f"URGENT !!!! Fuel Alert Bot — {prefix}{inc['title']}", body)
                sent_now = sent_now or inc["mail_sent"]
            if not inc["ntfy_sent"]:
                inc["ntfy_sent"], _ = send_ntfy(NTFY_ALERT_URL, f"🔧 {prefix}{inc['title']}", body,
                                                priority="urgent", tags="warning")
                sent_now = sent_now or inc["ntfy_sent"]
            if sent_now and inc["mail_sent"] and inc["ntfy_sent"]:
                inc["last_sent"] = self.now.isoformat(timespec="seconds")

        for inc in self.resolved:
            body = (f"Le problème suivant est résolu :\n\n{inc['title']}\n\n"
                    f"Ouvert le {fmt_dt(inc['opened'])}, résolu le {fmt_dt(self.now)}.")
            send_mail(f"✅ Résolu — Fuel Alert Bot — {inc['title']}", body)
            send_ntfy(NTFY_ALERT_URL, f"✅ Résolu : {inc['title']}", body,
                      priority="default", tags="white_check_mark")


# ─── Santé des sources ──────────────────────────────────────────────
def new_health():
    return {"fails": 0, "since": None, "last_error": None}


def update_source_health(cache, alerts, name, result, now):
    health = cache["health"].setdefault(name, new_health())
    source = SOURCES[name]

    if isinstance(result, SourceError):
        if name in MEASURE_SOURCES and result.immediate:
            # Source en mesure seulement : jamais d'alerte immédiate, même pour un prix aberrant
            # (rien ne dépend d'elle) ; alerte seulement après fail_threshold échecs (≈ 24 h).
            result = SourceError(str(result))
        health["fails"] += 1
        health["since"] = health["since"] or now.isoformat(timespec="seconds")
        health["last_error"] = str(result)
        log(f"  ❌ {source['label']} : {result} (échec n°{health['fails']})")
        threshold = source.get("fail_threshold") or (FR_FAIL_THRESHOLD if source.get("display_only")
                                                     else FAIL_THRESHOLD)
        if result.immediate or health["fails"] >= threshold:
            since = datetime.fromisoformat(health["since"])
            if result.immediate and name == "lessentiel_lu":
                title = ("Annonce incohérente sur L'essentiel" if "incohérente" in str(result)
                         else "L'essentiel illisible (format de l'article changé ?)")
            elif result.immediate:
                title = f"Prix aberrant sur {source['label']}"
            elif source.get("display_only"):
                title = f"{source['label']} en échec ({health['fails']} tentatives d'affilée)"
            elif minutes_between(since, now) >= 120:
                title = f"{source['label']} en échec depuis {minutes_between(since, now) // 60} h"
            else:
                title = f"{source['label']} en échec depuis {minutes_between(since, now)} min"
            body = (f"Source : {source['label']}\n"
                    f"Adresse : {source['url']}\n"
                    f"Premier échec : {fmt_dt(since)}\n"
                    f"Échecs consécutifs : {health['fails']}\n"
                    f"Dernière erreur : {result}\n\n"
                    + (source["relay"] if source.get("relay") else
                       "Tant que ce problème dure, les prix de cette source ne sont plus mis à jour. "
                       "Les autres sources continuent de fonctionner normalement."))
            alerts.open(f"source:{name}", title, body)
        return

    if health["fails"]:
        log(f"  ✅ {source['label']} répond de nouveau après {health['fails']} échec(s).")
    cache["health"][name] = new_health()
    alerts.resolve(f"source:{name}")

    _, dates = result
    missing = [FUEL_LABELS[f] for f, d in dates.items() if d is None]
    if missing:
        alerts.open(
            f"date:{name}",
            f"Date de validité illisible sur {source['label']}",
            f"Les prix de {source['label']} sont lus correctement, mais pas leur date de "
            f"validité ({', '.join(missing)}). La notification affichera « ? » à la place "
            f"de la date.\nAdresse : {source['url']}",
        )
    else:
        alerts.resolve(f"date:{name}")


def update_ntfy_health(cache, alerts, ok, error, now):
    health = cache["health"].setdefault("ntfy", new_health())
    if ok:
        cache["health"]["ntfy"] = new_health()
        alerts.resolve("ntfy")
        return
    health["fails"] += 1
    health["since"] = health["since"] or now.isoformat(timespec="seconds")
    health["last_error"] = error
    if health["fails"] >= NTFY_FAIL_THRESHOLD:
        since = datetime.fromisoformat(health["since"])
        alerts.open(
            "ntfy",
            "Les notifications de prix ne partent plus",
            f"ntfy refuse les notifications de prix depuis {fmt_dt(since)} "
            f"({health['fails']} tentatives).\nDernière erreur : {error}\n\n"
            "Les changements de prix détectés seront renvoyés automatiquement "
            "dès que ntfy les accepte de nouveau.",
        )


# ─── Notification de prix ───────────────────────────────────────────
def date_line(flag, entries):
    def d(fuel):
        entry = entries.get(fuel)
        return entry["date"] if entry else None

    carb_dates = [d(f) for f in CARBURANTS]
    if all(x == carb_dates[0] for x in carb_dates):
        carb = f"Carburants dès le {fmt_date(carb_dates[0])}"
    else:
        carb = ", ".join(f"{FUEL_LABELS[f]} dès le {fmt_date(d(f))}" for f in CARBURANTS)
    return f"📅 {flag} {carb} · Mazout dès le {fmt_date(d('mazout'))}"


def fr_date_line(entries, fioul_published=None):
    def d(fuel):
        entry = entries.get(fuel)
        return entry["date"] if entry else None
    mazout = f"Mazout : prix du {fmt_date(d('mazout'))}"
    if fioul_published:
        mazout += f", publié le {fmt_date(fioul_published)}"
    return f"📅 🇫🇷 Carburants relevés le {fmt_date(d('diesel'))} · {mazout}"


def fr_changed_keys(current_fr, old_fr):
    """Prix français qui ont bougé depuis la notif précédente."""
    return [k for k, e in current_fr.items()
            if e is not None and old_fr.get(k) is not None
            and trunc3(e["value"]) != trunc3(old_fr[k])]


def fr_lines(fuel, current_fr, old_fr, recalls_fr):
    """Lignes France : hausse/baisse calculée depuis la notif précédente, comme LU/BE."""
    def line(key, suffix):
        entry, old = current_fr.get(key), old_fr.get(key)
        changed = entry is not None and old is not None and trunc3(entry["value"]) != trunc3(old)
        return f"{price_line('🇫🇷', entry, old, changed, recalls_fr.get(key))} {suffix}"
    if fuel == "mazout":
        return [line("mazout", "moyenne nationale")]
    return [line(fuel, "hors autoroute"), line(fuel + "_a", "sur autoroute 🛣️")]


def trophy(entries):
    """Pays le moins cher parmi ceux qui ont un prix (comparaison à 3 décimales)."""
    names = {"lu": "🏆 Go Lux. !", "be": "🏆 Go Belgique !", "fr": "🏆 Go France !"}
    prices = {c: trunc3(e["value"]) for c, e in entries.items() if e}
    if len(prices) < 2:
        return None
    best = min(prices.values())
    winners = [c for c, v in prices.items() if v == best]
    return names[winners[0]] if len(winners) == 1 else "🤝 Égalité !"


def variation(new, old):
    delta = trunc3(new) - trunc3(old)
    return f"📈 Hausse de +{delta:.3f}€" if delta > 0 else f"📉 Baisse de {abs(delta):.3f}€"


def price_line(flag, entry, old, changed, recall=None, corrected=None):
    """Notif du changement : « Baisse de … ». Notif suivante : « Stable - Baisse de … le 18/12 »
    (rappel, au cas où la première se serait perdue). Notif d'après : « Stable ».
    corrected : prix annoncé précédemment (L'essentiel) et corrigé par le prix officiel
    → « ✏️ Correction : 1.745€ (au lieu de 1.754€) »."""
    if entry is None:
        return f"{flag} n/d"
    value = entry["value"]
    if corrected is not None and changed:
        return f"{flag} ✏️ Correction : {fmt_price(value)} (au lieu de {fmt_price(corrected)})"
    if old is None:
        status = "🆕 Nouveau"
    elif changed:
        status = variation(value, old)
    elif recall and trunc3(Decimal(recall["new"])) == trunc3(value):
        when = f" le {fmt_date(date.fromisoformat(recall['date']))}" if recall.get("date") else ""
        if recall.get("correction"):
            status = f"⚖️ Stable - ✏️ Correction{when}"
        else:
            status = f"⚖️ Stable - {variation(value, Decimal(recall['old']))}{when}"
    else:
        status = "⚖️ Stable"
    return f"{flag} {fmt_price(value)} ({status})"


def notif_changes(current, old_values, changed, corrections=None):
    """Changements annoncés par une notif, gardés pour le rappel dans la suivante."""
    record = {"lu": {}, "be": {}, "fr": {}}
    keys = [(c, f) for c, f in changed if old_values[c].get(f) is not None]
    keys += [("fr", k) for k in fr_changed_keys(current["fr"], old_values["fr"])]
    for country, fuel in keys:
        entry = current[country][fuel]
        record[country][fuel] = {
            "old": str(old_values[country][fuel]),
            "new": str(entry["value"]),
            "date": entry["date"].isoformat() if entry.get("date") else None,
        }
        if (country, fuel) in (corrections or {}):
            record[country][fuel]["correction"] = True
    return record


def build_notification(current, old_values, changed, fioul_published=None, recalls=None, corrections=None):
    recalls, corrections = recalls or {}, corrections or {}
    lu_changed = any(country == "lu" for country, _ in changed)
    be_changed = any(country == "be" for country, _ in changed)
    only_corrections = lu_changed and all(k in corrections for k in changed if k[0] == "lu")
    if only_corrections and not be_changed:
        subtitle = "✏️ 🇱🇺 Correction du prix annoncé précédemment"
    elif lu_changed and be_changed:
        subtitle = "🇱🇺🇧🇪 Les deux pays changent leurs prix !"
    elif lu_changed:
        subtitle = "🇱🇺 Le Luxembourg change ses prix !"
    else:
        subtitle = "🇧🇪 La Belgique change ses prix !"

    lines = [subtitle, "",
             date_line("🇱🇺", current["lu"]),
             date_line("🇧🇪", current["be"]),
             fr_date_line(current["fr"], fioul_published),
             ""]

    for fuel, emoji, label in (("diesel", "🟡", "DIESEL"), ("sp95", "🟢", "SP95"),
                               ("sp98", "🔵", "SP98"), ("mazout", "🔥", "MAZOUT CHAUFFAGE")):
        entries = {c: current[c].get(fuel) for c in ("lu", "be", "fr")}
        winner = trophy(entries)
        lines.append(f"{emoji} {label} | {winner}" if winner else f"{emoji} {label}")
        for country, flag in (("lu", "🇱🇺"), ("be", "🇧🇪")):
            lines.append(price_line(flag, entries[country], old_values[country].get(fuel),
                                    (country, fuel) in changed,
                                    recalls.get(country, {}).get(fuel),
                                    corrections.get((country, fuel))))
        lines.extend(fr_lines(fuel, current["fr"], old_values["fr"], recalls.get("fr", {})))
        lines.append("")

    if GRAPH_URL:
        lines.append(f"📈 Voir l'évolution des prix :\n{GRAPH_URL}")

    return "⛽️ Alerte Carburants", "\n".join(lines).strip()


# ─── Chaîne des 5 min ───────────────────────────────────────────────
def check_revived_chain(now):
    """Si le watchdog a dû relancer la chaîne, on prévient (sauf premier démarrage)."""
    if os.environ.get("REVIVED") != "true":
        return
    last_seen = os.environ.get("LAST_SEEN", "").strip()
    if not last_seen:
        return
    seen = datetime.fromisoformat(last_seen.replace("Z", "+00:00")).astimezone(TZ)
    gap = minutes_between(seen, now)
    if gap >= CHAIN_GAP_ALERT_MIN:
        send_alert_once(
            f"Chaîne des 5 min interrompue pendant {gap} min",
            f"Dernier run avant l'arrêt : {fmt_dt(seen)}.\n"
            f"Chaîne relancée automatiquement par le watchdog le {fmt_dt(now)}.\n"
            "Cause la plus probable : une panne GitHub Actions (githubstatus.com).\n"
            "Aucune action n'est nécessaire de ta part.",
        )


# ─── Cloisonnement : les sites sont lus sur une machine SANS aucun secret ───
# La machine « lecture » télécharge et lit les sites, puis transmet uniquement des chiffres et des
# dates. La machine « bot » (qui détient les secrets) ne touche jamais au contenu des sites : elle
# revérifie chaque valeur reçue avant de s'en servir.
SOURCE_FUELS = {"guichet_lu": FUELS, "petrol_lu": FUELS, "lessentiel_lu": CARBURANTS, "statec_lu": CARBURANTS,
                "spf_be": FUELS,
                "fr_stations": ("diesel", "diesel_a", "sp95", "sp95_a", "sp98", "sp98_a"),
                "fr_fioul": ("mazout",)}
LECTURE_FAIL_THRESHOLD = 6   # 6 passages d'affilée sans lecture (≈ 30 min) → alerte
_RE_PRICE = re.compile(r"^\d{1,2}\.\d{1,6}$")
_RE_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def serialize_results(results):
    out = {}
    for name, result in results.items():
        if isinstance(result, SourceError):
            out[name] = {"ok": False, "error": str(result)[:300], "immediate": bool(result.immediate)}
        else:
            prices, dates = result
            out[name] = {"ok": True, "prices": {f: str(v) for f, v in prices.items()},
                         "dates": {f: (d.isoformat() if d else None) for f, d in dates.items()}}
    return {"v": 1, "sources": out}


def deserialize_results(raw):
    """Résultats de la machine « lecture », revérifiés un par un. None si inutilisables."""
    if not raw or len(raw) > 100_000:
        return None
    try:
        data = json.loads(raw)
        sources = data["sources"] if data.get("v") == 1 else None
        if not isinstance(sources, dict):
            return None
    except (ValueError, TypeError, AttributeError, KeyError):
        return None
    today = now_local().date()
    results = {}
    for name, item in sources.items():
        if name not in SOURCE_FUELS or not isinstance(item, dict):
            continue
        if not item.get("ok"):
            msg = re.sub(r"[\x00-\x1f\x7f]", " ", str(item.get("error", "Échec de lecture")))[:300]
            results[name] = SourceError(msg, immediate=item.get("immediate") is True)
            continue
        try:
            prices, dates = {}, {}
            for fuel, value in (item.get("prices") or {}).items():
                if fuel not in SOURCE_FUELS[name] or not isinstance(value, str) or not _RE_PRICE.match(value):
                    raise SourceError(f"Valeur transmise invalide pour {SOURCES[name]['label']}")
                prices[fuel] = check_range(name, fuel, Decimal(value))
            for fuel in prices:
                d = (item.get("dates") or {}).get(fuel)
                dates[fuel] = (plausible_date(date.fromisoformat(d), today)
                               if isinstance(d, str) and _RE_DAY.match(d) else None)
            if not prices:
                raise SourceError(f"Aucun prix transmis pour {SOURCES[name]['label']}")
            results[name] = (prices, dates)
        except SourceError as e:
            results[name] = e
        except (ValueError, ArithmeticError):
            results[name] = SourceError(f"Valeur transmise invalide pour {SOURCES[name]['label']}")
    return results


def needs_france(cache, results):
    """La France n'est lue que si un prix LU/BE diffère du cache (donc notif possible)."""
    for name in MAIN_SOURCES:
        result = results.get(name)
        if result is None or isinstance(result, SourceError):
            continue
        country = SOURCES[name]["country"]
        for fuel, value in result[0].items():
            known = cache["prices"][country].get(fuel)
            if known is None or trunc3(Decimal(known["value"])) != trunc3(value):
                return True
    return False


def lecture_main():
    """Machine « lecture » : lit les sites et transmet les résultats. Aucun secret ici."""
    log("Lecture des sites (machine sans secret)…")
    cache = load_cache()
    results = fetch_all(MAIN_SOURCES + ("fr_fioul",) + MEASURE_SOURCES, cache)
    if needs_france(cache, results):
        log("  Un prix a bougé : lecture de la France aussi.")
        results.update(fetch_all(("fr_stations",)))
    for name, result in results.items():
        log(f"  {'❌' if isinstance(result, SourceError) else '✅'} {SOURCES[name]['label']}"
            + (f" : {result}" if isinstance(result, SourceError) else ""))
    payload = json.dumps(serialize_results(results), ensure_ascii=True, separators=(",", ":"))
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a", encoding="utf-8") as f:
            f.write(f"resultats={payload}\n")
    else:
        print(payload)
    return 0


def update_lecture_health(cache, alerts, ok, now):
    health = cache["health"].setdefault("lecture", new_health())
    if ok:
        if health["fails"]:
            log(f"  ✅ La lecture des sites fonctionne de nouveau après {health['fails']} échec(s).")
        cache["health"]["lecture"] = new_health()
        alerts.resolve("lecture")
        return
    health["fails"] += 1
    health["since"] = health["since"] or now.isoformat(timespec="seconds")
    log(f"  ❌ Résultats de lecture indisponibles ce passage (échec n°{health['fails']}) — "
        "prix précédents conservés.")
    if health["fails"] >= LECTURE_FAIL_THRESHOLD:
        alerts.open("lecture", "La lecture des sites ne fonctionne plus",
                    f"La machine qui lit les sites n'a transmis aucun résultat utilisable depuis "
                    f"{fmt_dt(health['since'])} ({health['fails']} passages d'affilée).\n"
                    "Les prix ne sont plus mis à jour tant que ce problème dure. "
                    "Regarde l'onglet Actions : l'étape « Lire les sites » est probablement en échec.")


# ─── Garde-fou : un écart énorme doit être confirmé avant d'être annoncé ───
FLAGS = {"lu": "🇱🇺", "be": "🇧🇪", "fr": "🇫🇷"}


def guard_jump(cache, alerts, now, country, fuel, previous, value):
    """True si la nouvelle valeur peut être acceptée maintenant. Un écart de plus de JUMP_LIMIT
    n'est accepté qu'une fois relu identique au moins JUMP_CONFIRM_MINUTES plus tard."""
    pending = cache.setdefault("pending", {})
    key = f"{country}:{fuel}"
    label = f"{FUEL_LABELS[fuel]} {FLAGS[country]}"
    if previous is None or abs(value - previous) <= JUMP_LIMIT:
        if pending.pop(key, None):
            log(f"  ✅ Écart inhabituel non confirmé ({label}) : valeur revenue à la normale, ignoré.")
            alerts.resolve(f"jump:{key}")
        return True
    entry = pending.get(key)
    if entry and trunc3(Decimal(entry["value"])) == trunc3(value):
        waited = minutes_between(datetime.fromisoformat(entry["first_seen"]), now)
        if waited >= JUMP_CONFIRM_MINUTES:
            del pending[key]
            log(f"  ✅ Écart confirmé après {waited} min : {label} {fmt_price(previous)} → {fmt_price(value)}")
            alerts.resolve(f"jump:{key}")
            return True
        log(f"  ⏳ Écart inhabituel en attente de confirmation ({waited}/{JUMP_CONFIRM_MINUTES} min) : "
            f"{label} {fmt_price(previous)} → {fmt_price(value)}")
        return False
    pending[key] = {"value": str(value), "first_seen": now.isoformat(timespec="seconds")}
    log(f"  ⏳ Écart inhabituel détecté : {label} {fmt_price(previous)} → {fmt_price(value)} — "
        f"en attente de confirmation ({JUMP_CONFIRM_MINUTES} min).")
    alerts.open(
        f"jump:{key}",
        f"Écart inhabituel : {label} {fmt_price(previous)} → {fmt_price(value)}",
        f"Le prix {label} a bougé de plus de {fmt_price(JUMP_LIMIT)} d'un coup "
        f"({fmt_price(previous)} → {fmt_price(value)}).\n"
        f"Par sécurité (erreur du site ou site piraté), rien n'est annoncé tout de suite : le bot "
        f"attend de relire la même valeur au moins {JUMP_CONFIRM_MINUTES} min plus tard.\n"
        "Si elle se confirme, la notification partira normalement et tu recevras « Résolu ». "
        "Tu n'as rien à faire.",
    )
    return False


# ─── Luxembourg : annonce (L'essentiel), référence (ministère), secours (petrol.lu) ───
LU_SOURCES = ("guichet_lu", "petrol_lu")
ANNONCE_MAX_DAYS = 2        # une annonce vaut pour aujourd'hui, demain ou après-demain, jamais au-delà
ANNONCE_MISS_ALERT = 3      # 3 changements officiels d'affilée sans annonce → l'article n'est plus suivi


def choose_lu(primary, backup, known):
    """guichet.public.lu en priorité. petrol.lu seulement s'il ne répond pas, et jamais pour
    revenir à un prix plus ancien que celui déjà connu (secours en retard → prix connu gardé)."""
    if not isinstance(primary, SourceError):
        return "guichet_lu", primary
    if isinstance(backup, SourceError):
        return None, None
    prices, dates = backup
    kept_p, kept_d = {}, {}
    for fuel, value in prices.items():
        known_date = known.get(fuel, {}).get("date")
        if known_date and (dates.get(fuel) is None or dates[fuel] < known_date):
            continue
        kept_p[fuel], kept_d[fuel] = value, dates.get(fuel)
    log("  ↪️ guichet.public.lu indisponible : prix du Luxembourg lus sur petrol.lu (secours)"
        + ("" if len(kept_p) == len(prices) else " — valeurs en retard ignorées"))
    return ("petrol_lu", (kept_p, kept_d)) if kept_p else (None, None)


def keep_known_lu(result, known):
    """Jamais revenir à un prix plus ancien que celui déjà connu (ex. le ministère pas encore à jour
    à minuit alors que l'annonce de la veille est déjà appliquée)."""
    if result is None:
        return None
    prices, dates = result
    kept_p, kept_d = {}, {}
    for fuel, value in prices.items():
        known_date = known.get(fuel, {}).get("date")
        if known_date and dates.get(fuel) and dates[fuel] < known_date:
            continue
        kept_p[fuel], kept_d[fuel] = value, dates.get(fuel)
    return (kept_p, kept_d) if kept_p else None


def apply_lu_announcement(cache, alerts, official, annonce, known, today):
    """Essence 95/98 et diesel : l'annonce de L'essentiel (vers 18h la veille) est prise quand elle
    porte sur une date PLUS RÉCENTE que celle du ministère. À minuit, le ministère affiche la même
    date : il redevient la référence. Prix identique → rien n'est envoyé ; prix différent → notif
    « Correction ». Renvoie (prix officiels restants, prix annoncés retenus, corrections,
    carburants dont le nouveau prix officiel n'avait pas été annoncé)."""
    off_p, off_d = official if official else ({}, {})
    if isinstance(annonce, SourceError) or annonce is None:
        ann_p, ann_d = {}, {}
    else:
        ann_p, ann_d = annonce
    used_p, used_d = {}, {}
    for fuel, value in ann_p.items():
        d = ann_d.get(fuel)
        if d is None or not (today <= d <= today + timedelta(days=ANNONCE_MAX_DAYS)):
            continue
        known_date = known.get(fuel, {}).get("date")
        if known_date and d < known_date:
            continue
        if fuel in off_p and off_d.get(fuel) and off_d[fuel] >= d:
            continue  # le ministère affiche déjà ce jour-là : c'est lui qui fait foi
        used_p[fuel], used_d[fuel] = value, d

    # Suivi des annonces : prix annoncés retenus, corrections, prix officiels non annoncés.
    watch = cache.setdefault("annonce_lu", {"ratees": 0})
    applied = watch.setdefault("appliquees", {})
    cached = cache["prices"]["lu"]
    for fuel in used_p:
        applied[fuel] = {"value": str(used_p[fuel]), "date": used_d[fuel].isoformat()}
    for fuel in CARBURANTS:
        if fuel in used_p and (fuel not in cached or Decimal(cached[fuel]["value"]) != used_p[fuel]):
            if watch["ratees"]:
                log("  ✅ L'essentiel annonce de nouveau les prix à l'avance.")
            watch["ratees"] = 0
            alerts.resolve("annonce:lessentiel_lu")
            break
    corrections, unannounced = {}, []
    for fuel in CARBURANTS:
        if fuel not in off_p or fuel in used_p or fuel not in cached:
            continue
        if trunc3(Decimal(cached[fuel]["value"])) == trunc3(off_p[fuel]):
            continue
        d = off_d.get(fuel)
        a = applied.get(fuel)
        if a and d and a["date"] == d.isoformat() and trunc3(Decimal(a["value"])) == trunc3(Decimal(cached[fuel]["value"])):
            corrections[("lu", fuel)] = Decimal(a["value"])
            log(f"  ✏️ {FUEL_LABELS[fuel]} : prix officiel {fmt_price(off_p[fuel])} au lieu de {fmt_price(Decimal(a['value']))} "
                "annoncé par L'essentiel — le prix officiel corrige l'annonce.")
            continue
        unannounced.append(fuel)   # message envoyé seulement après la notif (jamais pour un prix en quarantaine)

    rest_p = {f: v for f, v in off_p.items() if f not in used_p}
    rest_d = {f: off_d.get(f) for f in rest_p}
    return ((rest_p, rest_d) if rest_p else None), ((used_p, used_d) if used_p else None), corrections, unannounced


def report_unannounced(cache, alerts, current, fuels, annonce_ko):
    """Après une notif envoyée : nouveau prix officiel du Luxembourg que L'essentiel n'avait pas
    annoncé → message sur le canal d'alertes ; 3 fois de suite → alerte « n'annonce plus »."""
    watch = cache.setdefault("annonce_lu", {"ratees": 0})
    for fuel in fuels:
        entry = current["lu"][fuel]
        d = entry["date"]
        change = f"{fuel}:{trunc3(entry['value'])}:{d}"
        if watch.get("dernier") == change:
            continue
        watch["dernier"] = change
        watch["ratees"] += 1
        log(f"  ⏱️ {FUEL_LABELS[fuel]} : nouveau prix officiel non annoncé à l'avance "
            f"({watch['ratees']} fois d'affilée).")
        if watch["ratees"] >= ANNONCE_MISS_ALERT:
            alerts.open("annonce:lessentiel_lu",
                        "L'essentiel n'annonce plus les prix du Luxembourg",
                        f"Les {watch['ratees']} derniers changements de prix du Luxembourg n'avaient pas été "
                        "annoncés la veille par L'essentiel. L'article suivi a peut-être été remplacé par un "
                        f"nouveau.\nAdresse suivie : {SOURCES['lessentiel_lu']['url']}\n\n"
                        "Les notifications du Luxembourg continuent normalement, mais à minuit (site de "
                        "l'État) au lieu de 18h.")
        else:
            send_info("Prix du Luxembourg non annoncé par L'essentiel",
                      f"{FUEL_LABELS[fuel]} {fmt_price(entry['value'])} dès le {fmt_date(d)} : ce prix n'avait pas "
                      "été annoncé la veille par L'essentiel" + (" (site injoignable)." if annonce_ko else ".")
                      + "\nLa notification part quand même, grâce au site de l'État."
                      f"\n(Alerte si cela arrive {ANNONCE_MISS_ALERT} fois de suite.)")
        break  # un seul message par passage


def update_lu_health(cache, alerts, ok, now):
    """Alerte rapide (≈ 1 h) si NI le ministère NI petrol.lu ne répondent (sans eux, plus de prix
    officiels du Luxembourg ; L'essentiel n'est qu'une annonce)."""
    health = cache["health"].setdefault("lu", new_health())
    if ok:
        if health["fails"]:
            log(f"  ✅ Prix du Luxembourg de nouveau disponibles après {health['fails']} échec(s).")
        cache["health"]["lu"] = new_health()
        alerts.resolve("source:lu")
        return
    health["fails"] += 1
    health["since"] = health["since"] or now.isoformat(timespec="seconds")
    if health["fails"] >= FAIL_THRESHOLD:
        since = datetime.fromisoformat(health["since"])
        alerts.open("source:lu", f"Prix du Luxembourg indisponibles depuis {minutes_between(since, now)} min",
                    "Ni guichet.public.lu (source principale) ni petrol.lu (secours) ne répondent.\n"
                    f"Premier échec : {fmt_dt(since)}\n"
                    "Les prix du Luxembourg ne sont plus mis à jour tant que ce problème dure. "
                    "La Belgique et la France continuent normalement.")


PUB_SOURCES = {"lessentiel_lu": "L'essentiel", "statec_lu": "STATEC", "guichet_lu": "guichet.public.lu",
               "petrol_lu": "petrol.lu"}


def track_lu_publications(cache, now, results):
    """Mesure : heure à laquelle chaque nouveau prix apparaît sur L'essentiel, le STATEC,
    guichet.public.lu et petrol.lu (précision : un passage, soit 5 min). Résultats gardés dans le cache (« publications_lu »)."""
    watch = cache.setdefault("pub_watch", {})
    entries = cache.setdefault("publications_lu", [])
    for name in PUB_SOURCES:
        result = results.get(name)
        if result is None or isinstance(result, SourceError):
            continue
        seen = watch.setdefault(name, {})
        for fuel, value in result[0].items():
            v = str(trunc3(value))
            if seen.get(fuel) == v:
                continue
            first_reading = fuel not in seen
            seen[fuel] = v
            if first_reading:
                continue  # première lecture : simple point de départ, pas un changement
            entry = None
            for e in reversed(entries):
                others = [e[k] for k in PUB_SOURCES if k != name and e.get(k)]
                if (e["carburant"] == fuel and e["prix"] == v and not e.get(name) and others
                        and minutes_between(datetime.fromisoformat(min(others)), now) <= 72 * 60):
                    entry = e
                    break
            if entry is None:
                entry = {"carburant": fuel, "prix": v, **{k: None for k in PUB_SOURCES}}
                entries.append(entry)
            entry[name] = now.isoformat(timespec="minutes")
            seen_at = sorted((datetime.fromisoformat(entry[k]), PUB_SOURCES[k]) for k in PUB_SOURCES if entry.get(k))
            log(f"  ⏱️ {FUEL_LABELS[fuel]} {v} € : "
                + ", ".join(f"{site} à {t:%d/%m %H:%M}" for t, site in seen_at))
    del entries[:-60]


# ─── Programme principal ────────────────────────────────────────────
def finish(cache, alerts, now):
    # Heure du passage, lue par l'encadré « État du bot » de la page des graphiques.
    cache["derniere_verification"] = now.isoformat(timespec="seconds")
    check_revived_chain(now)
    alerts.flush()
    save_cache(cache)
    if alerts.any_open():
        log(f"⚠️ Incident(s) en cours : {', '.join(i['title'] for i in alerts.incidents.values())}")
        return 1
    return 0


def main():
    now = now_local()
    log("Vérification des prix…")
    cache = load_cache()
    alerts = Alerts(cache, now)
    cloisonne = "RESULTATS_LECTURE" in os.environ
    if cloisonne:
        # Mode normal sur GitHub : les sites ont été lus par la machine « lecture ».
        read = deserialize_results(os.environ.get("RESULTATS_LECTURE", ""))
        update_lecture_health(cache, alerts, read is not None, now)
        if read is None:
            return finish(cache, alerts, now)
        results = {n: read.get(n, SourceError("Source non transmise par la lecture"))
                   for n in MAIN_SOURCES + ("fr_fioul",) + MEASURE_SOURCES}
    else:
        # Lancement manuel ou test : lecture directe.
        read = None
        results = fetch_all(MAIN_SOURCES + ("fr_fioul",) + MEASURE_SOURCES, cache)
    fioul_result = results.pop("fr_fioul")

    # Sources abandonnées (ex. carbu.com) : leurs incidents sont retirés SANS message « Résolu »
    # (le problème n'est pas résolu : la source n'est simplement plus utilisée).
    for key in [k for k in alerts.incidents if k.split(":", 1)[0] in ("source", "date")]:
        name = key.split(":", 1)[1]
        if name not in SOURCES and name != "lu":
            log(f"  ℹ️ Source abandonnée « {name} » : son incident est retiré (plus utilisée).")
            alerts.incidents.pop(key)
    for name in [n for n in cache["health"] if n not in SOURCES and n not in ("ntfy", "lecture", "lu")]:
        del cache["health"][name]

    for name, result in results.items():
        update_source_health(cache, alerts, name, result, now)

    # Luxembourg : mesure des heures de publication, puis choix des prix (ministère ou petrol.lu).
    track_lu_publications(cache, now, results)
    for name in MEASURE_SOURCES:
        results.pop(name, None)   # mesure seulement : jamais de notification
    known_lu = {f: {"date": date.fromisoformat(e["date"]) if e.get("date") else None}
                for f, e in cache["prices"]["lu"].items()}
    lu_name, lu_result = choose_lu(results.pop("guichet_lu"), results.pop("petrol_lu"), known_lu)
    update_lu_health(cache, alerts, lu_name is not None, now)
    # Essence et diesel : l'annonce de la veille (L'essentiel, ~18h) passe devant tant que le
    # ministère n'affiche pas encore ce jour-là ; à minuit, le ministère confirme ou corrige.
    lu_annonce_ko = isinstance(results.get("lessentiel_lu"), SourceError)
    lu_result, annonce, corrections, unannounced = apply_lu_announcement(cache, alerts, keep_known_lu(lu_result, known_lu),
                                               results.pop("lessentiel_lu", None), known_lu, now.date())
    lu = {}
    if annonce:
        log("  📣 Prix annoncés pour le " + fmt_date(next(iter(annonce[1].values())))
            + " par L'essentiel : " + ", ".join(f"{FUEL_LABELS[f]} {fmt_price(v)}" for f, v in annonce[0].items()))
        lu["lessentiel_lu"] = annonce
    if lu_name and lu_result:
        lu[lu_name] = lu_result
    results = {**lu, **results}

    # Surveillance du Bulletin pétrolier à chaque run (14 Ko), uniquement pour dater sa
    # publication. Un échec ici ne compte pas : seuls les échecs au moment des notifs comptent.
    watch = cache.setdefault("fioul_watch", {})
    if isinstance(fioul_result, SourceError):
        log(f"  ℹ️ Bulletin pétrolier non consulté ce run : {fioul_result}")
    else:
        bulletin_date = fioul_result[1].get("mazout")
        bulletin_iso = bulletin_date.isoformat() if bulletin_date else None
        if bulletin_date:
            # Date lue correctement : un incident « date illisible » ouvert plus tôt est clos tout de suite,
            # sans attendre la prochaine notif. (On n'en ouvre jamais ici : seule la lecture des notifs compte.)
            alerts.resolve("date:fr_fioul")
        if bulletin_iso and watch.get("bulletin_date") != bulletin_iso:
            first_seen = bool(watch)  # au tout premier passage, la date de publication est inconnue
            watch.clear()
            watch["bulletin_date"] = bulletin_iso
            watch["published"] = now.date().isoformat() if first_seen else None
            log(f"  🇫🇷 Nouveau Bulletin pétrolier (prix du {fmt_date(bulletin_date)})"
                + (f", publié le {fmt_date(now.date())}." if first_seen else " — date de publication inconnue."))

    # Valeurs connues (cache) puis remplacées par les valeurs fraîches des sources OK.
    current = {"lu": {}, "be": {}, "fr": {}}
    for country in ("lu", "be", "fr"):
        for fuel, entry in cache["prices"][country].items():
            current[country][fuel] = {
                "value": Decimal(entry["value"]),
                "date": date.fromisoformat(entry["date"]) if entry.get("date") else None,
            }
    old_values = {c: {f: e["value"] for f, e in current[c].items()} for c in current}

    changed, history_rows = [], []
    for name, result in results.items():
        if isinstance(result, SourceError):
            continue
        prices, dates = result
        country = SOURCES[name]["country"]
        log(f"  ✅ {SOURCES[name]['label']} : "
            + ", ".join(f"{FUEL_LABELS[f]} {fmt_price(v)} (dès le {fmt_date(dates.get(f))})"
                        for f, v in prices.items()))
        for fuel, value in prices.items():
            previous = old_values[country].get(fuel)
            if not guard_jump(cache, alerts, now, country, fuel, previous, value):
                continue  # écart énorme pas encore confirmé : ancien prix conservé
            if previous is None or trunc3(previous) != trunc3(value):
                changed.append((country, fuel))
                history_rows.append([
                    now.isoformat(timespec="seconds"), name, fuel,
                    "" if previous is None else str(previous), str(value),
                    dates[fuel].isoformat() if dates.get(fuel) else "",
                ])
            current[country][fuel] = {"value": value, "date": dates.get(fuel)}

    commit_prices = True
    if changed:
        log("  🚨 Changement détecté : "
            + ", ".join(f"{c.upper()} {FUEL_LABELS[f]}" for c, f in changed))
        # La France n'est interrogée qu'au moment d'envoyer une notif (affichage seulement).
        if cloisonne:
            fr_results = {"fr_stations": read["fr_stations"]} if "fr_stations" in read else {}
            if not fr_results:
                log("  🇫🇷 Prix France non transmis ce passage — valeurs précédentes conservées.")
        else:
            fr_results = fetch_all(("fr_stations",))
        fr_results["fr_fioul"] = fioul_result
        for name, result in fr_results.items():
            update_source_health(cache, alerts, name, result, now)
            if isinstance(result, SourceError):
                log("  🇫🇷 Valeurs précédentes conservées pour cette source.")
                continue
            prices, dates = result
            log(f"  ✅ {SOURCES[name]['label']} : "
                + ", ".join(f"{FUEL_LABELS[f]} {fmt_price(v)}" for f, v in prices.items()))
            for fuel, value in prices.items():
                if guard_jump(cache, alerts, now, "fr", fuel, old_values["fr"].get(fuel), value):
                    current["fr"][fuel] = {"value": value, "date": dates.get(fuel)}
        mazout_fr = current["fr"].get("mazout")
        fioul_published = None
        if (mazout_fr and mazout_fr["date"] and watch.get("published")
                and watch.get("bulletin_date") == mazout_fr["date"].isoformat()):
            fioul_published = date.fromisoformat(watch["published"])
        corrections = {k: v for k, v in corrections.items() if k in changed}
        title, message = build_notification(current, old_values, changed, fioul_published,
                                            cache.get("last_notif"), corrections)
        ok, error = send_ntfy(NTFY_URL, title, message, priority="high",
                              tags="fuelpump,rotating_light")
        update_ntfy_health(cache, alerts, ok, error, now)
        if ok:
            log(f"  ✅ Notification envoyée : {title}")
            cache["last_notif"] = notif_changes(current, old_values, changed, corrections)
            report_unannounced(cache, alerts, current,
                               [f for f in unannounced if ("lu", f) in changed], lu_annonce_ko)
            # La France entre aussi dans l'historique (pour la page des graphiques).
            for key in fr_changed_keys(current["fr"], old_values["fr"]):
                entry = current["fr"][key]
                history_rows.append([
                    now.isoformat(timespec="seconds"),
                    "fr_fioul" if key == "mazout" else "fr_stations", key,
                    str(old_values["fr"][key]), str(entry["value"]),
                    entry["date"].isoformat() if entry.get("date") else "",
                ])
        else:
            commit_prices = False  # on retentera au prochain run
            log("  Prix NON enregistrés — la notification sera renvoyée au prochain run.")
    else:
        log("  Aucun changement de prix.")

    if commit_prices:
        for country in ("lu", "be", "fr"):
            cache["prices"][country] = {
                fuel: {"value": str(e["value"]), "date": e["date"].isoformat() if e["date"] else None}
                for fuel, e in current[country].items()
            }
        append_history(history_rows)

    return finish(cache, alerts, now)


if __name__ == "__main__":
    arg = sys.argv[1] if len(sys.argv) > 1 else ""
    if arg == "--lire":
        sys.exit(lecture_main())
    if arg == "--chain-error":
        send_alert_once(
            "La chaîne des 5 min n'arrive pas à lancer le run suivant",
            "GitHub refuse depuis 15 minutes de démarrer le run suivant (erreur de son côté).\n"
            "Le bot continue d'essayer toutes les minutes, pendant 5h30 au maximum : "
            "tu n'as rien à faire.\n"
            "Tu recevras un message « Résolu » dès que la chaîne repartira.",
        )
        sys.exit(0)
    if arg == "--chain-resolved":
        minutes = sys.argv[2] if len(sys.argv) > 2 else "?"
        body = (f"GitHub a de nouveau accepté de lancer le run suivant, après {minutes} min "
                "de refus.\nLa chaîne des 5 min est repartie toute seule.")
        send_mail("✅ Résolu — Fuel Alert Bot — La chaîne des 5 min est repartie", body)
        send_ntfy(NTFY_ALERT_URL, "✅ Résolu : la chaîne des 5 min est repartie", body,
                  priority="default", tags="white_check_mark")
        sys.exit(0)
    if arg == "--chain-giveup":
        send_alert_once(
            "La chaîne des 5 min est arrêtée — action nécessaire",
            "GitHub refuse depuis 5h30 de démarrer le run suivant : le bot a dû abandonner.\n"
            "Relance la chaîne à la main : onglet Actions → Fuel Price Checker → "
            "Run workflow.\n"
            "(Le Watchdog peut aussi la relancer, mais GitHub ne le déclenche que rarement.)",
        )
        sys.exit(0)
    sys.exit(main())
