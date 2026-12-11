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

The cited contacts come from the dataset's ACDD global attributes
(``info/<datasetID>/index.json``, fetched for queued records only) rather
than the ISO record: ERDDAP writes ``creator_name`` as the organisation when
``creator_type`` is not "person", and leaves ``creator_institution`` out.
"""

import csv
import hashlib
import io
import json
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
_GLOBAL_ATTRIBUTES = "erddap_global_attributes"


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


def global_attributes(info):
    """NC_GLOBAL attributes of an ERDDAP ``info/<datasetID>/index.json``."""
    return {
        name: value
        for kind, variable, name, _, value in info["table"]["rows"]
        if kind == "attribute" and variable == "NC_GLOBAL"
    }


# ISO 19115-3 CI_RoleCode values (the schema's cited-responsible-party roles)
_ISO_ROLES = {
    role.lower(): role
    for role in (
        "author",
        "custodian",
        "distributor",
        "originator",
        "owner",
        "pointOfContact",
        "principalInvestigator",
        "processor",
        "publisher",
        "resourceProvider",
        "user",
        "sponsor",
        "coAuthor",
        "collaborator",
        "editor",
        "mediator",
        "rightsHolder",
        "contributor",
        "funder",
        "stakeholder",
    )
}

# prefix -> (role, *_type when unset). ACDD: a creator or publisher name is a
# person unless its type says otherwise. Contributors have no type in ACDD or
# IOOS; like ERDDAP's ISO writer, their names are taken as organisations.
_PARTIES = {
    "creator": ("originator", "person"),
    "contributor": ("contributor", "institution"),
    "publisher": ("publisher", "person"),
}
_FIELDS = ("name", "type", "institution", "email", "url", "role")


def _split(value):
    return [item.strip() for item in value.split(",")]


def cited_parties(attributes):
    """cited-responsible-party from the ACDD / IOOS global attributes:
    ``creator_*`` (originator), ``contributor_*`` and ``publisher_*``, each
    with ``_name``, ``_type``, ``_institution``, ``_email`` and ``_url``.

    A name is a person only when its ``_type`` is "person"; the organisation
    is ``_institution``, else the name of a non-person. ``contributor_role``
    gives the role when it is an ISO role code (else "contributor"). IOOS
    lists several contributors comma-separated: the contributor attributes are
    split only when ``contributor_role`` has as many items as
    ``contributor_name``, so names containing a comma stay whole.
    """
    parties = []
    for prefix, (default_role, default_type) in _PARTIES.items():
        values = {f: attributes.get("%s_%s" % (prefix, f), "") for f in _FIELDS}
        count = len(_split(values["name"]))
        if count > 1 and len(_split(values["role"])) == count:
            entries = [
                {
                    f: (items[i] if len(items) == count else values[f])
                    for f, items in ((f, _split(values[f])) for f in _FIELDS)
                }
                for i in range(count)
            ]
        else:
            entries = [values]
        for entry in entries:
            is_person = (entry["type"] or default_type).lower() == "person"
            person = entry["name"] if is_person else ""
            organisation = entry["institution"] or ("" if is_person else entry["name"])
            if not (person or organisation):
                continue
            parties.append(
                {
                    "individual-name": person,
                    "organisation-name": organisation,
                    "contact-info_email": entry["email"],
                    "contact-info_online-resource": entry["url"],
                    "role": [_ISO_ROLES.get(entry["role"].lower(), default_role)],
                }
            )
    return parties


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

    def _public_datasets(self, session, erddap):
        """{ISO record URL: datasetID} of the server's public datasets."""
        text = self._get(
            session,
            erddap
            + '/tabledap/allDatasets.csv?datasetID,iso19115&accessible="public"',
        )
        rows = list(csv.reader(io.StringIO(text)))
        if not rows or rows[0][:2] != ["datasetID", "iso19115"]:
            raise ValueError("not an ERDDAP allDatasets table")
        # rows[1] holds the units; allDatasets lists itself, without ISO record
        return {iso: dataset_id for dataset_id, iso, *_ in rows[2:] if iso}

    def _global_attributes(self, session, erddap, dataset_id):
        """The dataset's NC_GLOBAL attributes, or None if ERDDAP fails."""
        url = "%s/info/%s/index.json" % (erddap, dataset_id)
        try:
            return global_attributes(json.loads(self._get(session, url)))
        except (requests.RequestException, ValueError, KeyError) as err:
            log.warning("Could not read %s, using the ISO contacts: %r", url, err)
            return None

    # ------------------------------------------------------------------
    # Gather stage
    # ------------------------------------------------------------------

    def gather_stage(self, harvest_job):
        self.harvest_job = harvest_job
        self._set_source_config(harvest_job.source.config)
        erddap = self.erddap_url(harvest_job.source.url)
        session = requests.Session()

        try:
            remote = self._public_datasets(session, erddap)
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
        for url, dataset_id in remote.items():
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
            extras = [
                HOExtra(key="status", value=status),
                HOExtra(key="waf_location", value=url),
                HOExtra(key="waf_modified_date", value=seen_at),
                HOExtra(key=_CONTENT_HASH, value=sha),
            ]
            attributes = self._global_attributes(session, erddap, dataset_id)
            if attributes is not None:
                extras.append(
                    HOExtra(key=_GLOBAL_ATTRIBUTES, value=json.dumps(attributes))
                )
            obj = HarvestObject(
                job=harvest_job,
                guid=guid,
                package_id=package_id,
                content=restamp(content, seen_at),
                extras=extras,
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
        attributes = self._get_object_extra(harvest_object, _GLOBAL_ATTRIBUTES)
        parties = cited_parties(json.loads(attributes)) if attributes else []
        if parties:
            iso_values["cited-responsible-party"] = parties
        package_dict = super().get_package_dict(iso_values, harvest_object)
        # ERDDAP repeats the dataset's infoUrl in every contact
        unique = {}
        for resource in package_dict.get("resources", []):
            unique.setdefault((resource.get("url"), resource.get("name")), resource)
        package_dict["resources"] = list(unique.values())
        return package_dict
