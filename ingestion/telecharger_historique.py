"""Téléchargement par blocs avec reprise et vérification de l'archive de janvier."""
import hashlib
import json
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import requests

NOM = "202501-citibike-tripdata.zip"
URL = "https://s3.amazonaws.com/tripdata/" + NOM
DOSSIER = Path(__file__).resolve().parents[1] / "data/raw/citibike"


def main():
    DOSSIER.mkdir(parents=True, exist_ok=True)
    cible = DOSSIER / NOM
    if cible.exists():
        print("Archive déjà présente :", cible)
        return
    entete = requests.head(URL, timeout=30)
    entete.raise_for_status()
    taille = int(entete.headers["Content-Length"])
    etag = entete.headers["ETag"]
    cache = DOSSIER / hashlib.sha256(etag.encode()).hexdigest()[:16]
    cache.mkdir(exist_ok=True)
    bloc = 4 * 1024**2

    def recevoir(debut):
        fin = min(debut + bloc, taille) - 1
        fichier = cache / str(debut)
        if fichier.exists() and fichier.stat().st_size == fin - debut + 1:
            return fichier
        for essai in range(4):
            try:
                headers = {"Range": f"bytes={debut}-{fin}", "If-Match": etag}
                with requests.get(URL, headers=headers, stream=True, timeout=60) as r:
                    r.raise_for_status()
                    if r.headers.get("Content-Range") != f"bytes {debut}-{fin}/{taille}":
                        raise ValueError("Plage de téléchargement inattendue")
                    contenu = r.content
                    if len(contenu) != fin - debut + 1:
                        raise OSError("Bloc incomplet")
                    fichier.write_bytes(contenu)
                    return fichier
            except (requests.RequestException, OSError):
                if essai == 3:
                    raise
                time.sleep(2 ** essai)

    temporaire = cible.with_suffix(".zip.part")
    empreinte = hashlib.sha256()
    with ThreadPoolExecutor(max_workers=6) as pool, temporaire.open("wb") as sortie:
        for fichier in pool.map(recevoir, range(0, taille, bloc)):
            contenu = fichier.read_bytes()
            sortie.write(contenu)
            empreinte.update(contenu)
            print(f"{sortie.tell() / taille:.0%}", flush=True)
    with zipfile.ZipFile(temporaire) as archive:
        if temporaire.stat().st_size != taille or archive.testzip() is not None:
            raise ValueError("Archive invalide")
    temporaire.rename(cible)
    bilan = dict(url=URL, date_utc=datetime.now(timezone.utc).isoformat(),
                 octets=taille, sha256=empreinte.hexdigest(), etag=etag,
                 conditions="https://citibikenyc.com/data-sharing-policy")
    cible.with_suffix(".manifest.json").write_text(json.dumps(bilan, indent=2), encoding="utf8")
    for debut in range(0, taille, bloc):
        (cache / str(debut)).unlink()
    cache.rmdir()
    print("Archive vérifiée :", cible)


if __name__ == "__main__":
    main()
