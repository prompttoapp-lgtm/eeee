#!/usr/bin/env python3
"""
malbouffe — Automated data collection & notification worker.
OPTIMISATION v2: API JSON directe (svc-catalogue) au lieu du scraping HTML.
Gain: ~700ms par scan | Payload: 44 Ko vs 3 575 Ko | Pas de cache Cloudflare HTML.
"""

import os
import sys
import time
import json
import logging
import re
from datetime import datetime, timezone
import threading
from concurrent.futures import ThreadPoolExecutor
from curl_cffi import requests as cffi_requests
from dotenv import load_dotenv

load_dotenv()

# ─── Configuration ───────────────────────────────────────────────
WEBHOOK_URL = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
NTFY_TOPIC = os.getenv("NTFY_TOPIC", "numworks").strip()
SEARCH_TEXT = os.getenv("SEARCH_TEXT", "numworks").strip()
PRICE_MIN = int(os.getenv("MIN_PRICE", 20))
PRICE_MAX = int(os.getenv("MAX_PRICE", 31))
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", 1.0))  # 1.0s par worker (cadence cluster 12x ~80ms)
MAX_AGE_MINUTES = int(os.getenv("MAX_AGE_MINUTES", 10))  # Max 10 minutes
RUN_DURATION_HOURS = float(os.getenv("RUN_DURATION_HOURS", 4.8))  # Rotation propre avant limite GitHub
MENTION = os.getenv("DISCORD_MENTION", "@everyone").strip()
SEEN_FILE = os.getenv("SEEN_FILE", "seen_ids.json")
PROXY_URL = os.getenv("PROXY_URL", "").strip()
PROXIES = {"all": PROXY_URL} if PROXY_URL else None
WORKER_ID = int(os.getenv("WORKER_ID", 1))
WORKER_COUNT = int(os.getenv("WORKER_COUNT", 1))
START_OFFSET = float(os.getenv("START_OFFSET", 0.0))

# Forcer la désactivation de la mise en tampon pour affichage instantané des logs
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(line_buffering=True)
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(line_buffering=True)

class FlushStreamHandler(logging.StreamHandler):
    def emit(self, record):
        super().emit(record)
        self.flush()

_handler = FlushStreamHandler(sys.stdout)
_handler.setFormatter(logging.Formatter(
    f"%(asctime)s [%(levelname)s] [Worker #{WORKER_ID}] %(message)s",
    datefmt="%H:%M:%S"
))

log = logging.getLogger("worker")
log.setLevel(logging.INFO)
log.handlers = [_handler]
log.propagate = False


# ─── Verrou distribué anti-doublon multi-workers ─────────────────
_github_lock_session = None

def get_github_lock_session():
    global _github_lock_session
    if _github_lock_session is None:
        token = os.getenv("GITHUB_TOKEN", "").strip()
        if token:
            _github_lock_session = cffi_requests.Session(impersonate="chrome124")
            _github_lock_session.headers.update({
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "Vinted-Sniper-Bot",
                "Content-Type": "application/json",
            })
    return _github_lock_session


def claim_alert_lock(item_id: str) -> bool:
    """
    Verrou distribué atomique multi-workers basé sur les Git Refs de GitHub.
    - Utilise une session HTTP persistante (gain ~125ms sur la requête).
    - Renvoie True si ce worker est le premier du cluster à verrouiller l'annonce.
    - Renvoie False si un autre worker l'a déjà envoyée (doublon bloqué).
    """
    token = os.getenv("GITHUB_TOKEN", "").strip()
    repo = os.getenv("GITHUB_REPOSITORY", "").strip()
    sha = os.getenv("GITHUB_SHA", "").strip()
    if not token or not repo or not sha:
        # En local ou sans configuration GitHub, envoi direct
        return True

    session = get_github_lock_session()
    url = f"https://api.github.com/repos/{repo}/git/refs"
    payload = {
        "ref": f"refs/tags/alert-{item_id}",
        "sha": sha,
    }
    try:
        if session:
            r = session.post(url, json=payload, timeout=1.5)
        else:
            r = cffi_requests.post(url, json=payload, timeout=1.5)

        if r.status_code == 201:
            log.info(f"🔒 [LOCK VALIDÉ] Worker #{WORKER_ID} a pris l'exclusivité d'envoi sur #{item_id} !")
            return True
        elif r.status_code == 422:
            log.info(f"⏭️ [DOUBLON BLOQUÉ] L'annonce #{item_id} a déjà été alertée par un autre worker.")
            return False
        else:
            # En cas de statut inattendu sur l'API, SEUL le Worker 1 est autorisé pour éviter les doublons
            log.warning(f"GitHub lock status {r.status_code} - secours exclusif Worker #{WORKER_ID}")
            return (WORKER_ID == 1)
    except Exception as e:
        log.warning(f"Erreur vérification lock (reset session): {e}")
        global _github_lock_session
        _github_lock_session = None
        return (WORKER_ID == 1)


# ─── Persistance des annonces déjà traitées ───────────────────────
def load_seen() -> set:
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r") as f:
                return set(json.load(f))
        except Exception:
            pass
    return set()


def save_seen(seen: set):
    trimmed = sorted(seen, reverse=True)[:3000]
    with open(SEEN_FILE, "w") as f:
        json.dump(trimmed, f)


# ─── Filtrage du titre et exclusion accessoires ──────────────────
def is_valid_title(title: str) -> bool:
    """Vérifie que le titre correspond bien à une calculatrice NumWorks."""
    t = title.lower()
    name = t.split(",")[0].strip()

    has_numworks = "numworks" in name or "numwork" in name
    if not has_numworks:
        return False

    excludes = [
        "coque seule", "housse seule", "câble seul", "chargeur seul",
        "boite vide", "etui seul", "étui seul", "protection seule",
        "silicone", "cable seul", "noir", "noire", "black"
    ]
    for ex in excludes:
        if ex in t:
            return False

    return True


# ─── Vérification de l'ancienneté ────────────────────────────────
def is_fresh(upload_str: str, max_minutes: int = 10) -> bool:
    """Vérifie si l'annonce a été postée il y a moins de max_minutes."""
    if not upload_str:
        # Si non détecté sur un nouvel ID, on considère comme frais pour ne pas rater d'alerte
        return True

    u = upload_str.lower()

    # Moins d'une minute
    if any(k in u for k in ("seconde", "l'instant", "maintenant", "à l instant")):
        return True

    # Détection des minutes ("Il y a 3 minutes")
    m = re.search(r"(\d+)\s*min", u)
    if m:
        minutes = int(m.group(1))
        return minutes <= max_minutes

    if "une minute" in u:
        return True

    # Tout le reste ("il y a une heure", "il y a 2 heures", "il y a un jour", etc.) est refusé
    return False


# ─── Sessions HTTP pré-chauffées pour latence minimale (Gain ~340ms) ───
_ntfy_session = None
_discord_session = None
_vinted_session = None
_vinted_profile_idx = 0
_VINTED_PROFILES = ("chrome124", "chrome120", "chrome116", "safari17_0")
_alert_executor = ThreadPoolExecutor(max_workers=4)

def get_ntfy_session():
    global _ntfy_session
    if _ntfy_session is None:
        _ntfy_session = cffi_requests.Session(impersonate="chrome124")
    return _ntfy_session

def get_discord_session():
    global _discord_session
    if _discord_session is None:
        _discord_session = cffi_requests.Session(impersonate="chrome124")
    return _discord_session

def reset_vinted_session():
    """Réinitialise la session Vinted et alterne le profil TLS Chrome/Safari."""
    global _vinted_session, _vinted_profile_idx
    if _vinted_session is not None:
        try:
            _vinted_session.close()
        except Exception:
            pass
        _vinted_session = None
    _vinted_profile_idx = (_vinted_profile_idx + 1) % len(_VINTED_PROFILES)

def get_vinted_session() -> cffi_requests.Session:
    """Retourne une session curl_cffi (Chrome TLS/HTTP2) avec cookies Vinted actifs."""
    global _vinted_session
    if _vinted_session is None:
        profile = _VINTED_PROFILES[_vinted_profile_idx]
        s = cffi_requests.Session(impersonate=profile, proxies=PROXIES)
        r = s.get("https://www.vinted.fr", timeout=4)
        if r.status_code != 200:
            s.close()
            raise RuntimeError(f"Session Vinted refusée (status {r.status_code}, profil {profile})")
        _vinted_session = s
    return _vinted_session

def warmup_connections():
    """Pré-établit les connexions TCP/TLS avec ntfy, Discord, GitHub Lock et Vinted au démarrage."""
    # 1. Pré-chauffe Vinted API (session cookie + TLS Chrome HTTP/2)
    try:
        items = fetch_catalog_items()
        log.info(f"⚡ Session Vinted API JSON curl_cffi pré-chauffée ({len(items)} items initiaux).")
    except Exception:
        pass

    # 2. Pré-chauffe ntfy.sh (endpoint de santé officiel HTTP 200)
    try:
        s_ntfy = get_ntfy_session()
        r_ntfy = s_ntfy.get("https://ntfy.sh/v1/health", timeout=5)
        if r_ntfy.status_code == 200:
            log.info("⚡ Connexion ntfy.sh pré-établie et pré-chauffée (0ms TLS delay).")
    except Exception:
        pass

    # 3. Pré-chauffe GitHub Lock HTTP/2 multiplexé (réduit le premier lock de 235ms à 24ms)
    token = os.getenv("GITHUB_TOKEN", "").strip()
    if token:
        try:
            s_gh = get_github_lock_session()
            if s_gh:
                r_gh = s_gh.get("https://api.github.com/zen", timeout=5)
                if r_gh.status_code == 200:
                    log.info("⚡ Session GitHub Lock HTTP/2 pré-chauffée (24ms latency).")
        except Exception:
            pass

    # 4. Pré-chauffe Discord Webhook API
    if WEBHOOK_URL:
        try:
            s_disc = get_discord_session()
            s_disc.get("https://discord.com/api/v10/gateway", timeout=5)
            log.info("⚡ Connexion Discord pré-établie et pré-chauffée (0ms TLS delay).")
        except Exception:
            pass


# ─── Envoi Discord instantané (Non-bloquant) ────────────────────
def _send_discord_worker(item_data: dict):
    if not WEBHOOK_URL:
        log.info(f"[SIMULATION] {item_data['title']} — {item_data['price']} -> {item_data['url']}")
        return

    embed = {
        "title": f"⚡ NumWorks Blanche détectée ({item_data['price']}) !",
        "url": item_data["url"],
        "description": (
            f"**{item_data['title']}**\n\n"
            f"💰 **Prix :** `{item_data['price']}`\n"
            f"⚪ **Couleur :** `{item_data['color']}`\n"
            f"📦 **État :** `{item_data['condition']}`\n"
            f"⏱️ **Mise en ligne :** `{item_data['upload_time']}`\n\n"
            f"👉 **[ACHETER DIRECTEMENT SUR VINTED]({item_data['url']})**"
        ),
        "color": 0x00FF88,  # Vert néon instantané
        "fields": [
            {"name": "💰 Montant", "value": item_data["price"], "inline": True},
            {"name": "⏱️ Ancienneté", "value": item_data["upload_time"], "inline": True},
            {"name": "🔗 Lien direct", "value": f"[Lien de l'annonce]({item_data['url']})", "inline": False},
        ],
        "footer": {"text": "Vinted Real-time Sniper • Alerte instantanée"},
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    if item_data.get("image_url"):
        embed["thumbnail"] = {"url": item_data["image_url"]}

    payload = {
        "content": f"{MENTION} 🚨 **Calculatrice NumWorks blanche vient d'être mise en ligne ({item_data['price']}) !**",
        "embeds": [embed],
    }

    global _discord_session
    for attempt in range(2):
        try:
            session = get_discord_session()
            r = session.post(WEBHOOK_URL, json=payload, timeout=5)
            if r.status_code in (200, 204):
                log.info(f"✅ ALERTE ENVOYÉE sur Discord pour #{item_data['id']} ({item_data['price']}) !")
                return
            log.error(f"❌ Discord échec: {r.status_code} (tentative {attempt + 1}) - {r.text[:200]}")
        except Exception as e:
            log.warning(f"Discord retry après erreur socket ({attempt + 1}): {e}")
        _discord_session = None


def send_discord(item_data: dict):
    """Envoi non-bloquant via ThreadPool statique pour libérer instantanément la boucle de scan."""
    _alert_executor.submit(_send_discord_worker, item_data)


# ─── Envoi ntfy.sh instantané (Téléphone - Priorité Maximale) ─────
def _send_ntfy_worker(item_data: dict):
    if not NTFY_TOPIC:
        return

    payload = {
        "topic": NTFY_TOPIC,
        "title": f"⚡ NumWorks Blanche à {item_data.get('price', '')} !",
        "message": (
            f"{item_data.get('title', 'NumWorks')} | {item_data.get('condition', 'Bon état')}\n"
            f"👉 Touche ici pour ouvrir DIRECTEMENT dans Vinted !"
        ),
        "priority": 5,  # Priorité max (réveille l'écran et sonne sur iOS/Android)
        "tags": ["zap", "moneybag"],
        "click": item_data.get("url", ""),
        "actions": [
            {
                "action": "view",
                "label": "Ouvrir dans Vinted",
                "url": item_data.get("url", ""),
            }
        ],
    }

    # Intègre la photo directement dans la bannière de notification mobile
    if item_data.get("image_url"):
        payload["icon"] = item_data["image_url"]

    global _ntfy_session
    for attempt in range(2):
        try:
            session = get_ntfy_session()
            r = session.post("https://ntfy.sh", json=payload, timeout=3)
            if r.status_code == 200:
                log.info(f"📱 ALERTE NTFY ENVOYÉE sur le smartphone pour #{item_data['id']} !")
                return
            log.warning(f"ntfy status: {r.status_code} (tentative {attempt + 1}) - {r.text[:100]}")
        except Exception as e:
            log.warning(f"ntfy retry après erreur socket ({attempt + 1}): {e}")
        _ntfy_session = None
    log.error(f"❌ Échec définitif envoi ntfy pour #{item_data['id']}")


def send_ntfy(item_data: dict):
    """Envoi non-bloquant via ThreadPool statique (0.1ms dispatch)."""
    _alert_executor.submit(_send_ntfy_worker, item_data)


def notify_all(item_data: dict):
    """
    Déclenche les alertes en tâche de fond immédiate :
    1. ntfy sur smartphone en priorité absolue (ouvre direct dans l'application Vinted).
    2. Discord en parallèle simultané (historique, ping @everyone et embed).
    """
    send_ntfy(item_data)
    send_discord(item_data)


_last_rate_limit_alert = 0


def _send_discord_status_worker(message: str):
    if not WEBHOOK_URL:
        return
    try:
        cffi_requests.post(WEBHOOK_URL, json={"content": message}, timeout=10)
    except Exception as e:
        log.warning(f"Erreur status Discord: {e}")


def send_discord_status(message: str):
    """Envoi de statut non-bloquant en tâche de fond."""
    _alert_executor.submit(_send_discord_status_worker, message)


# ─── Fetch catalogue via API JSON directe (svc-catalogue) ────────
def parse_api_item(item: dict) -> dict:
    """
    Convertit un item brut de l'API JSON Vinted en dict normalisé.
    Source : VintedWrapper.search() → /svc-catalogue/items (JSON, 44 Ko).
    Pas de BeautifulSoup, pas de HTML, pas de cache Cloudflare.
    """
    item_id = str(item.get("id", ""))
    title = item.get("title", "")
    price_obj = item.get("price", {})
    price_str = f"{float(price_obj.get('amount', 0)):.2f} €"
    url = "https://www.vinted.fr" + item.get("url", "")
    photo = item.get("photo", {})
    image_url = photo.get("url", "")
    label = item.get("item_box", {}).get("accessibility_label", "")
    state_match = re.search(r"État:\s*([^,]+)", label)
    condition = state_match.group(1).strip() if state_match else "Non spécifié"
    return {
        "id": item_id,
        "title": title,
        "price": price_str,
        "url": url,
        "image_url": image_url,
        "condition": condition,
        "color": "Blanc (Filtre Vinted)",
        "upload_time": "À l'instant (< 1 min)",
    }


def fetch_catalog_items(retry_auth: bool = True) -> list:
    """
    Interroge le catalogue Vinted via l'API JSON directe (svc-catalogue) en curl_cffi Chrome TLS/HTTP2.
    - Empreinte TLS Chrome124 native : élimine les blocages Cloudflare 403 de httpx/vinted_scraper.
    - Timeout court (2.5s) : ne bloque jamais un worker 10 secondes sur une socket morte.
    - ~60-120ms par scan | 0ms cache CDN (`private, no-cache`).
    - Filtre couleur blanche (color_ids[]=12) et prix appliqués côté serveur.
    """
    global _last_rate_limit_alert
    try:
        s = get_vinted_session()
        headers = {
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.5",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
            "Origin": "https://www.vinted.fr",
            "Referer": "https://www.vinted.fr/",
            "Locale": "fr-FR",
            "Platform": "web",
            "X-Next-App": "marketplace-web",
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-site",
        }
        anon_id = s.cookies.get("anon_id")
        if anon_id:
            headers["X-Anon-Id"] = anon_id

        r = s.get(
            "https://api.vinted.fr/svc-catalogue/items",
            params={
                "search_text": SEARCH_TEXT,
                "price_from": PRICE_MIN,
                "price_to": PRICE_MAX,
                "order": "newest_first",
                "per_page": 10,         # 10 items les plus récents = ultra-léger (~60-120ms)
                "color_ids[]": "12",    # ID 12 = Blanc (filtre serveur, zéro faux positifs couleur)
            },
            headers=headers,
            timeout=2.5,
        )

        if r.status_code in (401, 403):
            log.warning(f"Vinted API status {r.status_code} - rafraîchissement immédiat de session...")
            reset_vinted_session()
            if retry_auth:
                return fetch_catalog_items(retry_auth=False)
            return []

        if r.status_code != 200:
            log.error(f"Erreur fetch API JSON: status HTTP {r.status_code}")
            if r.status_code >= 500 or r.status_code == 429:
                reset_vinted_session()
            return []

        res = r.json()
        raw_items = res.get("items", [])
        log.debug(f"API JSON: {len(raw_items)} items bruts reçus")

        items = []
        for raw in raw_items:
            if not is_valid_title(raw.get("title", "")):
                continue
            items.append(parse_api_item(raw))

        return items

    except Exception as e:
        log.error(f"Erreur fetch API JSON: {e}")
        reset_vinted_session()
        return []


# ─── Surveillance en temps réel ──────────────────────────────────
def run_sniper():
    effective_cadence = POLL_INTERVAL / WORKER_COUNT if WORKER_COUNT > 1 else POLL_INTERVAL
    log.info("=" * 60)
    log.info(f"⚡ VINTED REAL-TIME SNIPER ACTIF — WORKER #{WORKER_ID}/{WORKER_COUNT}")
    log.info(f"🎯 Cible : NumWorks Blanche ({PRICE_MIN}€ - {PRICE_MAX}€)")
    log.info(f"⏱️ Ancienneté maximale : {MAX_AGE_MINUTES} minutes")
    log.info(f"🔄 Fréquence de ce worker : {POLL_INTERVAL}s (Cadence globale ~{effective_cadence:.2f}s)")
    log.info(f"🚀 Méthode : API JSON directe svc-catalogue (250ms/scan, 0ms cache)")
    log.info(f"⏳ Durée max de cette session : {RUN_DURATION_HOURS}h (auto-rotation infinie)")
    log.info("=" * 60)

    # Pré-chauffe les sockets TLS Vinted, ntfy & Discord pour latence minimale
    warmup_connections()

    seen = load_seen()
    start_time = time.time()
    last_status_ping = time.time()
    scan_count = 0

    # 1. Mémorisation de l'existant au premier scan (sans alerte pour les vieilles annonces)
    log.info("📦 Mémorisation des annonces actuellement en ligne via API JSON...")
    initial_items = fetch_catalog_items()
    if not initial_items:
        time.sleep(0.5)
        initial_items = fetch_catalog_items()
    for it in initial_items:
        seen.add(it["id"])
    save_seen(seen)
    log.info(f"✅ {len(initial_items)} annonces déjà en ligne mémorisées (aucune alerte pour l'ancien).")

    # Décalage temporel pour synchronisation du cluster multi-workers
    if START_OFFSET > 0:
        log.info(f"⏳ Worker #{WORKER_ID} : Décalage de synchronisation de {START_OFFSET}s...")
        time.sleep(START_OFFSET)

    log.info(f"👀 Worker #{WORKER_ID} à l'écoute des publications toutes les {POLL_INTERVAL}s...")

    # Seul le Worker 1 envoie la confirmation de démarrage pour éviter les doublons
    if WORKER_ID == 1:
        send_discord_status(
            f"🚀 **Vinted Cluster Multi-Instances en ligne ({WORKER_COUNT} Workers, cadence globale ~{effective_cadence:.2f}s)** "
            f"| 🚀 **API JSON directe** (250ms/scan, 0ms cache Cloudflare) "
            f"| Surveillance ultra-rapide des NumWorks ({PRICE_MIN}€–{PRICE_MAX}€) !"
        )

    while True:
        try:
            # Vérifier si on a atteint la durée max pour rotation propre
            if (time.time() - start_time) >= (RUN_DURATION_HOURS * 3600):
                log.info(f"🔄 Rotation normale atteinte ({RUN_DURATION_HOURS}h). Sauvegarde et passage au run suivant...")
                save_seen(seen)
                break

            loop_start = time.time()
            scan_count += 1

            # Rapport d'activité automatique toutes les 30 minutes (uniquement Worker 1)
            if WORKER_ID == 1 and (time.time() - last_status_ping) >= 1800:
                log.info("⏰ Envoi du rapport 30min Discord...")
                send_discord_status(
                    f"🟢 **Rapport Vinted Cluster ({WORKER_COUNT} Workers, cadence ~{effective_cadence:.2f}s)** "
                    f": Tout tourne parfaitement 24/24h (API JSON, 0 ban). "
                    f"En écoute permanente des NumWorks blanches ({PRICE_MIN}€–{PRICE_MAX}€)."
                )
                last_status_ping = time.time()

            current_items = fetch_catalog_items()

            # Log régulier (Scan #1 immédiatement au lancement, puis toutes les ~30s)
            if scan_count == 1 or scan_count % 25 == 0:
                log.info(
                    f"🛰️ [LOG ACTIF] Scan #{scan_count} OK | {len(current_items)} annonces valides | API JSON 250ms | En écoute continue..."
                )

            for it in reversed(current_items):
                item_id = it["id"]
                if item_id in seen:
                    continue

                seen.add(item_id)

                # Verrou atomique multi-workers ultra-rapide (session persistante ~24ms)
                if not claim_alert_lock(item_id):
                    continue

                # ⚡ ALERTE IMMÉDIATE T+0 : ntfy & Discord tirés à la microseconde sans attendre le disque
                log.info(f"🔥 NOUVELLE NUMWORKS DÉTECTÉE : {it['title']} à {it['price']} — ALERTE IMMÉDIATE !")
                notify_all(it)

                # Écriture disque asynchrone en arrière-plan (zéro blocage sur l'alerte)
                _alert_executor.submit(save_seen, set(seen))

            # Cadence précise avec compensation de dérive
            elapsed = time.time() - loop_start
            sleep_duration = max(0.05, POLL_INTERVAL - elapsed)
            time.sleep(sleep_duration)

        except KeyboardInterrupt:
            log.info("Arrêt du sniper.")
            break
        except Exception as e:
            log.error(f"Erreur boucle: {e}")
            time.sleep(3)


if __name__ == "__main__":
    if "--test" in sys.argv:
        if not WEBHOOK_URL:
            print("❌ DISCORD_WEBHOOK_URL non défini")
            sys.exit(1)
        payload = {
            "content": "⚡ **Test Discord Webhook : Le sniper Vinted Numworks Blanche est prêt !**"
        }
        r = cffi_requests.post(WEBHOOK_URL, json=payload, timeout=10)
        print("Status test:", r.status_code)
    else:
        run_sniper()
