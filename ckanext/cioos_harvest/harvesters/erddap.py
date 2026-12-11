"""Harvest the ISO 19115-2 records of every public dataset on an ERDDAP server.

The harvest source URL is the server's ERDDAP root, e.g.
``https://seagull-erddap.glos.org/erddap``.  gather_stage lists the public
datasets from ``tabledap/allDatasets`` and downloads each dataset's ISO 19115-2
record (``metadata/iso19115/xml/<datasetID>_iso19115.xml``).

ERDDAP generates these records on every request, stamping today's date in
gmd:dateStamp and in citation dates the dataset does not set itself, so a
record counts as changed only if it differs once that date is removed.  Only
new and changed records are queued (no fetch stage: gather already has their
content), with gmd:dateStamp set to the time the change was seen, so
ckanext-spatial's metadata-date check lets them through.

EOVs come from the record's CF standard names (cioos-commons
eovs/standard_names.json); that keyword block lists the dataset's variables,
so it is not copied to the keywords.
"""

import csv
import hashlib
import io
import logging
import re
from datetime import UTC, datetime

import requests
from ckan.plugins.core import implements
from lxml import etree
from sqlalchemy.orm import aliased

from ckan import model
from ckanext.cioos_harvest.harvesters.base import singleton_new
from ckanext.cioos_harvest.harvesters.eov_keywords import eovs_from_standard_names
from ckanext.cioos_harvest.harvesters.iso19115_2 import ISO19115_2Harvester
from ckanext.harvest.interfaces import IHarvester
from ckanext.harvest.model import HarvestObject
from ckanext.harvest.model import HarvestObjectExtra as HOExtra

log = logging.getLogger(__name__)

_NS = {
    "gmd": "http://www.isotc211.org/2005/gmd",
    "gco": "http://www.isotc211.org/2005/gco",
}
_XML_DECLARATION = re.compile(r"^\s*<\?xml[^>]*\?>\s*")
_DATESTAMP = re.compile(
    r"<gmd:dateStamp>\s*<gco:(Date|DateTime)>([^<]*)</gco:\1>\s*</gmd:dateStamp>"
)
_CONTENT_HASH = "erddap_content_hash"


def stable_content(xml):
    """``xml`` without ERDDAP's generation date: gmd:dateStamp's value,
    wherever it appears as a gco:Date or gco:DateTime."""
    match = _DATESTAMP.search(xml)
    if not match:
        return xml
    return re.sub(
        r"<gco:(Date|DateTime)>%s</gco:\1>" % re.escape(match.group(2)), "", xml
    )


def content_hash(xml):
    return hashlib.sha1(stable_content(xml).encode("utf-8")).hexdigest()


def restamp(xml, when):
    """Set gmd:dateStamp to ``when`` (an ISO 8601 datetime)."""
    return _DATESTAMP.sub(
        "<gmd:dateStamp><gco:DateTime>%s</gco:DateTime></gmd:dateStamp>" % when,
        xml,
        count=1,
    )


def cf_standard_names(xml):
    """Keywords of the record's "CF Standard Name Table" thesaurus."""
    tree = etree.fromstring(xml.encode("utf-8"))
    return tree.xpath(
        ".//gmd:MD_Keywords[starts-with(gmd:thesaurusName/gmd:CI_Citation"
        "/gmd:title/gco:CharacterString, 'CF Standard Name')]"
        "/gmd:keyword/gco:CharacterString/text()",
        namespaces=_NS,
    )


class ERDDAPHarvester(ISO19115_2Harvester):
    implements(IHarvester)

    __new__ = singleton_new

    def info(self):
        return {
            "name": "erddap",
            "title": "ERDDAP",
            "description": (
                "The ISO 19115-2 metadata of every public dataset on an ERDDAP "
                "server. Source URL: the ERDDAP root, e.g. "
                "https://example.org/erddap"
            ),
        }

    @staticmethod
    def erddap_url(source_url):
        """The ERDDAP root from a source URL (tolerates a trailing
        ``/`` or ``/index.html``)."""
        return re.sub(r"/(index\.html)?$", "", source_url.strip())

    @staticmethod
    def _get(session, url):
        response = session.get(url, timeout=60)
        response.raise_for_status()
        return response.text

    def _public_iso_urls(self, session, erddap):
        """ISO record URLs of the server's public datasets."""
        text = self._get(
            session,
            erddap
            + '/tabledap/allDatasets.csv?datasetID,iso19115&accessible="public"',
        )
        rows = list(csv.reader(io.StringIO(text)))
        if not rows or rows[0][:2] != ["datasetID", "iso19115"]:
            raise ValueError("not an ERDDAP allDatasets table")
        # rows[1] holds the units; allDatasets lists itself, without ISO record
        return {iso for _, iso, *_ in rows[2:] if iso}

    # ------------------------------------------------------------------
    # Gather stage
    # ------------------------------------------------------------------

    def gather_stage(self, harvest_job):
        self.harvest_job = harvest_job
        self._set_source_config(harvest_job.source.config)
        erddap = self.erddap_url(harvest_job.source.url)
        session = requests.Session()

        try:
            remote = self._public_iso_urls(session, erddap)
        except (requests.RequestException, ValueError, csv.Error) as err:
            self._save_gather_error(
                "Could not list the datasets of %s: %r" % (erddap, err), harvest_job
            )
            return None
        if not remote:
            # never read an empty list as "every dataset was deleted"
            self._save_gather_error("%s lists no public dataset" % erddap, harvest_job)
            return None

        # ISO URL -> (guid, package_id, content hash) of the current objects
        location, digest = aliased(HOExtra), aliased(HOExtra)
        query = (
            model.Session.query(
                HarvestObject.guid,
                HarvestObject.package_id,
                location.value,
                digest.value,
            )
            .join(location, HarvestObject.extras)
            .join(digest, HarvestObject.extras)
            .filter(location.key == "waf_location")
            .filter(digest.key == _CONTENT_HASH)
            .filter(HarvestObject.current.is_(True))
            .filter(HarvestObject.harvest_source_id == harvest_job.source.id)
        )
        harvested = {url: (guid, pkg, sha) for guid, pkg, url, sha in query}

        seen_at = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        ids = []
        new = changed = 0
        for url in remote:
            try:
                content = _XML_DECLARATION.sub("", self._get(session, url))
            except requests.RequestException as err:
                # keeps the dataset: it is still listed
                self._save_gather_error(
                    "Could not download %s: %r" % (url, err), harvest_job
                )
                continue
            sha = content_hash(content)
            # A new record's guid is a placeholder: the import replaces it with
            # the record's fileIdentifier, refusing one another source holds.
            placeholder = hashlib.md5(url.encode("utf-8")).hexdigest()
            guid, package_id, old_sha = harvested.get(url, (placeholder, None, None))
            if sha == old_sha:
                continue
            status = "change" if package_id else "new"
            obj = HarvestObject(
                job=harvest_job,
                guid=guid,
                package_id=package_id,
                content=restamp(content, seen_at),
                extras=[
                    HOExtra(key="status", value=status),
                    HOExtra(key="waf_location", value=url),
                    HOExtra(key="waf_modified_date", value=seen_at),
                    HOExtra(key=_CONTENT_HASH, value=sha),
                ],
            )
            obj.save()
            ids.append(obj.id)
            new += status == "new"
            changed += status == "change"

        deleted = harvested.keys() - remote
        for url in deleted:
            guid, package_id, _ = harvested[url]
            model.Session.query(HarvestObject).filter_by(
                guid=guid, harvest_source_id=harvest_job.source.id
            ).update({"current": False}, False)
            obj = HarvestObject(
                job=harvest_job,
                guid=guid,
                package_id=package_id,
                extras=[HOExtra(key="status", value="delete")],
            )
            obj.save()
            ids.append(obj.id)

        log.info(
            "%s: %d datasets, %d new, %d changed, %d deleted",
            erddap,
            len(remote),
            new,
            changed,
            len(deleted),
        )
        return ids

    def fetch_stage(self, harvest_object):
        # gather_stage stored the content
        return True

    # ------------------------------------------------------------------
    # Package dict construction
    # ------------------------------------------------------------------

    def get_package_dict(self, iso_values, harvest_object):
        standard_names = cf_standard_names(harvest_object.content)
        if standard_names:
            iso_values["keywords"] = [
                item
                for item in iso_values.get("keywords", [])
                if item.get("keyword") != standard_names
            ]
        iso_values["eov"] = eovs_from_standard_names(standard_names)
        package_dict = super().get_package_dict(iso_values, harvest_object)
        # ERDDAP repeats the dataset's infoUrl in every contact
        unique = {}
        for resource in package_dict.get("resources", []):
            unique.setdefault((resource.get("url"), resource.get("name")), resource)
        package_dict["resources"] = list(unique.values())
        return package_dict
