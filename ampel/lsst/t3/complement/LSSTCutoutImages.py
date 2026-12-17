#!/usr/bin/env python
# File:                Ampel-ZTF/ampel/ztf/t3/complement/ZTFCutoutImages.py
# Author:              Jakob van Santen <jakob.van.santen@desy.de>
# Date:                18.09.2020
# Last Modified Date:  18.09.2020
# Last Modified By:    Jakob van Santen <jakob.van.santen@desy.de>
import json
from base64 import b64decode
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Literal

from requests_toolbelt.sessions import (  # type: ignore[import-untyped]
    BaseUrlSession,
)

from ampel.abstract.AbsBufferComplement import AbsBufferComplement
from ampel.catalogmatch.base.CatalogMatchUnit import retry_transient_errors
from ampel.struct.AmpelBuffer import AmpelBuffer
from ampel.struct.T3Store import T3Store


class LSSTCutoutImages(AbsBufferComplement):
    """
    Add cutout images from LSST archive database
    """

    #: Which detection to retrieve cutouts for
    eligible: Literal["first", "last", "brightest", "all"] = "last"

    archive_url: str = "https://lsst-archive.ampel.zeuthen.desy.de/api/lsst/archive/v1/"
    insecure: bool = False

    #: optional cache directory
    cache_dir: str | None = None

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)

        self.session = BaseUrlSession(base_url=self.archive_url)
        self._cache_dir = Path(self.cache_dir) if self.cache_dir else None
        if self._cache_dir:
            self._cache_dir.mkdir(parents=True, exist_ok=True)

    @retry_transient_errors()
    def fetch_cutout(self, diaSourceId: int) -> None | dict[str, Any]:
        response = self.session.get(
            f"alert/{diaSourceId}/cutouts", verify=not self.insecure
        )
        if response.status_code == 404:
            return None

        response.raise_for_status()
        return response.json()

    @staticmethod
    def unpack_response(response: dict[str, Any]) -> dict[str, Any]:
        return {
            k: b64decode(response[k])
            for k in ["cutoutScience", "cutoutTemplate", "cutoutDifference"]
        }

    def get_cutout(self, diaSourceId: int) -> None | dict[str, bytes]:
        if not self._cache_dir:
            resp = self.fetch_cutout(diaSourceId)
            return self.unpack_response(resp) if resp else None
        cache_file = self._cache_dir / f"{diaSourceId}.cache"
        if cache_file.exists():
            resp = json.loads(cache_file.read_text())
        else:
            resp = self.fetch_cutout(diaSourceId)
            if not resp:
                return None
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            tmp_file = cache_file.with_suffix(".tmp")
            tmp_file.write_text(json.dumps(resp))
            tmp_file.replace(cache_file)
        return {
            k: b64decode(resp[k])
            for k in ["cutoutScience", "cutoutTemplate", "cutoutDifference"]
        }

    def complement(self, records: Iterable[AmpelBuffer], t3s: T3Store) -> None:  # noqa: ARG002
        for record in records:
            if (photopoints := record.get("t0")) is None:
                raise ValueError(f"{type(self).__name__} requires t0 records")
            pps = sorted(
                [pp for pp in photopoints if "LSST_DP" in pp.get("tag", [])],
                key=lambda pp: pp["body"]["midpointMjdTai"],
            )
            if not pps:
                return

            def _diasource_id(pp) -> int:
                body = pp.get("body", {})
                dsid = body.get("diaSourceId")
                if dsid is None:
                    raise KeyError(
                        f"No diaSourceId in photopoint body keys={list(body.keys())}"
                    )
                return int(dsid)

            if self.eligible == "last":
                candids = [_diasource_id(pps[-1])]
            elif self.eligible == "first":
                candids = [_diasource_id(pps[0])]
            elif self.eligible == "brightest":
                candids = [
                    _diasource_id(max(pps, key=lambda pp: pp["body"]["psfFlux"]))
                ]
            else:  # all
                candids = [_diasource_id(pp) for pp in pps]

            cutouts = {candid: self.get_cutout(candid) for candid in candids}

            if "extra" not in record or record["extra"] is None:
                record["extra"] = {self.__class__.__name__: cutouts}
            else:
                record["extra"][self.__class__.__name__] = cutouts
