"""Lecture du sel du trip_id (§2.1). Le sel est un secret : jamais dans Git ni dans les logs."""

import os

MIN_SALT_LENGTH = 32


def get_salt() -> str:
    """Renvoie TRIP_ID_SALT (variable d'environnement, remplie depuis .env).

    Erreur claire s'il est absent ou trop court, pour ne jamais calculer de
    trip_id avec un sel vide (qui rendrait les identifiants devinables).
    """
    salt = os.environ.get("TRIP_ID_SALT", "")
    if not salt:
        raise RuntimeError("TRIP_ID_SALT est absent ou vide : le définir dans .env (voir .env.example)")
    if len(salt) < MIN_SALT_LENGTH:
        raise RuntimeError(f"TRIP_ID_SALT est trop court ({MIN_SALT_LENGTH} caractères minimum)")
    return salt
