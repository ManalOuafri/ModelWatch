#!/usr/bin/env bash
# Télécharge les données sources de ModelWatch dans data/raw/ (T0.3, point d'entrée §2.4).
#
#   - yellow_tripdata_2024-10, 2024-11, 2024-12 (Parquet) : chemin batch
#   - yellow_tripdata_2025-01, 2025-02 (Parquet)          : rejeu temps réel
#   - taxi_zone_lookup.csv                                 : dimension des 265 zones
#
# Usage : scripts/download_data.sh [--force]
#   --force   retélécharge aussi les fichiers déjà présents
# Variable : DATA_DIR (défaut : data/raw, relatif à la racine du repo)
#
# Idempotent : un fichier déjà présent et valide n'est pas retéléchargé.
# Chaque fichier est écrit d'abord dans <nom>.part puis renommé : un fichier
# final existe donc seulement s'il est complet.
# Code de sortie ≠ 0 si un téléchargement ou une vérification échoue.

set -euo pipefail

BASE_URL="https://d37ci6vzurychx.cloudfront.net"
TRIP_MONTHS=(2024-10 2024-11 2024-12 2025-01 2025-02)
ZONES_FILE="taxi_zone_lookup.csv"
ZONES_HEADER='"LocationID","Borough","Zone","service_zone"'
ZONES_COUNT=265

log() { echo "[download_data] $*"; }
fail() { echo "[download_data] ERREUR : $*" >&2; exit 1; }

usage() { sed -n '2,16p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }

# --- Arguments ---------------------------------------------------------------
FORCE=0
for arg in "$@"; do
    case "$arg" in
        --force) FORCE=1 ;;
        -h | --help) usage; exit 0 ;;
        *) echo "Option inconnue : $arg (voir --help)" >&2; exit 2 ;;
    esac
done

command -v curl > /dev/null || fail "curl est requis"

# Toujours travailler depuis la racine du repo, d'où que le script soit lancé.
cd "$(dirname "${BASH_SOURCE[0]}")/.."
DATA_DIR="${DATA_DIR:-data/raw}"
mkdir -p "$DATA_DIR"

# Restes d'un lancement précédent interrompu brutalement (jamais des fichiers complets).
rm -f "$DATA_DIR"/*.part

# Un téléchargement interrompu (Ctrl-C, erreur) ne laisse pas de .part derrière lui.
CURRENT_PART=""
trap 'if [[ -n "$CURRENT_PART" ]]; then rm -f "$CURRENT_PART"; fi' EXIT

# --- Vérifications -----------------------------------------------------------

# Un fichier Parquet commence et finit par la signature « PAR1 » :
# un fichier tronqué ou une page d'erreur HTML ne passe pas.
is_valid_parquet() {
    local f="$1"
    [[ -s "$f" ]] &&
        [[ "$(head -c 4 "$f")" == "PAR1" ]] &&
        [[ "$(tail -c 4 "$f")" == "PAR1" ]]
}

# Le référentiel des zones a l'en-tête attendu et exactement 265 zones.
is_valid_zones() {
    local f="$1"
    [[ -s "$f" ]] &&
        [[ "$(head -n 1 "$f" | tr -d '\r')" == "$ZONES_HEADER" ]] &&
        [[ "$(tail -n +2 "$f" | grep -c .)" -eq "$ZONES_COUNT" ]]
}

# --- Téléchargement ----------------------------------------------------------

# download <url> <fichier> <fonction de vérification>
download() {
    local url="$1" dest="$2" check="$3"

    if [[ -f "$dest" && "$FORCE" -eq 0 ]]; then
        if "$check" "$dest"; then
            log "déjà présent : $dest"
            return
        fi
        log "fichier présent mais invalide, nouveau téléchargement : $dest"
    fi

    CURRENT_PART="$dest.part"
    rm -f "$CURRENT_PART"
    log "téléchargement : $url"
    curl --fail --location --silent --show-error \
        --retry 3 --retry-delay 5 --connect-timeout 30 \
        --output "$CURRENT_PART" "$url" ||
        fail "échec du téléchargement de $url"
    "$check" "$CURRENT_PART" || fail "fichier téléchargé invalide : $url"
    mv -f "$CURRENT_PART" "$dest"
    CURRENT_PART=""
    log "ok : $dest"
}

files=()
for month in "${TRIP_MONTHS[@]}"; do
    name="yellow_tripdata_${month}.parquet"
    download "$BASE_URL/trip-data/$name" "$DATA_DIR/$name" is_valid_parquet
    files+=("$DATA_DIR/$name")
done
download "$BASE_URL/misc/$ZONES_FILE" "$DATA_DIR/$ZONES_FILE" is_valid_zones
files+=("$DATA_DIR/$ZONES_FILE")

# --- Résumé ------------------------------------------------------------------
log "résumé (octets, sha256, fichier) :"
for f in "${files[@]}"; do
    size="$(wc -c < "$f" | tr -d ' ')"
    if command -v sha256sum > /dev/null; then
        hash="$(sha256sum "$f" | cut -d ' ' -f 1)"
    else
        hash="(sha256sum absent)"
    fi
    log "  $size  $hash  $f"
done
log "terminé : ${#files[@]} fichiers dans $DATA_DIR"
