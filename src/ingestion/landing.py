"""Etapa 1: baixa os arquivos originais para a landing zone, sem alterá-los."""
import logging

import requests

from src import config

log = logging.getLogger(__name__)


def download_all(force: bool = False) -> None:
    for taxi_type in config.TAXI_TYPES:
        for month in config.MONTHS:
            dest = config.landing_file(taxi_type, month)
            if dest.exists() and not force:
                log.info("já existe, ignorando: %s", dest.name)
                continue
            dest.parent.mkdir(parents=True, exist_ok=True)
            url = config.SOURCE_URL.format(taxi_type=taxi_type, month=month)
            log.info("baixando %s", url)
            tmp = dest.with_suffix(".tmp")
            with requests.get(url, stream=True, timeout=120) as resp:
                resp.raise_for_status()
                with open(tmp, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        fh.write(chunk)
            tmp.rename(dest)  # evita arquivo parcial caso o download falhe
