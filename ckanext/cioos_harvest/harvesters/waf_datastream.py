import hashlib
import json as json_stdlib
import logging
from pathlib import Path

import requests
from ckan.plugins.core import implements
from ckantoolkit import config
from lxml import etree
from sqlalchemy.orm import aliased

from ckan import model
from ckanext.cioos_harvest.harvesters.base import singleton_new
from ckanext.cioos_harvest.harvesters.iso19115_2 import ISO19115_2Harvester
from ckanext.harvest.interfaces import IHarvester
from ckanext.harvest.model import HarvestObject
from ckanext.harvest.model import HarvestObjectExtra as HOExtra

log = logging.getLogger(__name__)


class DatastreamSitemapHarvester(ISO19115_2Harvester):
    """
    A Harvester for DataStream's ISO 19115-2 sitemap.

    Inherits ISO 19115-2 parsing, Cohere translation and CIOOS field handling
    from ISO19115_2Harvester and adds DataStream-specific processing: DOI
    normalization, licence from gmd:useLimitation, and a single
    "Access DataStream" resource.
    """

    implements(IHarvester)

    __new__ = singleton_new

    # Every record carries a "datastream" keyword so it is easily
    # identifiable as DataStream-sourced.
    extra_keywords = ({"en": "datastream", "fr": "datastream"},)

    def info(self):
        return {
            "name": "datastream_sitemap",
            "title": "Sitemap Harvester for datastream ISO19115-2",
            "description": "site map listing datasets urls with avilable iso19115-2 xml",
        }

    # ------------------------------------------------------------------
    # License helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _extract_use_limitation_url(harvest_object):
        """Parse the first gmd:useLimitation URL from harvest_object.content.

        DataStream XML stores the license as
        ``gmd:useLimitation/gco:CharacterString`` (free-text), not as
        ``gmd:useConstraints/gmd:MD_RestrictionCode`` (controlled vocabulary).
        ckanext-spatial's ISODocument only reads the latter, so ``extras['licence']``
        ends up as an empty list and ``license_id`` is never set.

        Returns the URL string, or ``None`` if it cannot be extracted.
        """
        try:
            content = getattr(harvest_object, "content", None)
            if not isinstance(content, (str, bytes)):
                return None
            if isinstance(content, str):
                content = content.encode("utf-8")
            tree = etree.fromstring(content)
            ns = {
                "gmd": "http://www.isotc211.org/2005/gmd",
                "gco": "http://www.isotc211.org/2005/gco",
            }
            urls = tree.xpath(
                ".//gmd:MD_LegalConstraints/gmd:useLimitation"
                "/gco:CharacterString/text()",
                namespaces=ns,
            )
            return next((url.strip() for url in urls if url.strip()), None)
        except Exception as exc:
            log.debug("DataStream: could not parse useLimitation: %s", exc)
            return None

    @staticmethod
    def _lookup_license_by_url(url):
        """Reverse-lookup license fields (id, title, url) by URL.

        Checks the CKAN license register first (populated when
        ``licenses_group_url`` is configured to the CIOOS license file), then
        falls back to loading the local ``ckan_license.json`` shipped with
        ``cioos-siooc-schema``.  Trailing slashes are normalised before
        comparison.

        Returns a dict ``{'id': ..., 'title': ..., 'url': ...}`` or ``None``.
        """
        url_stripped = url.rstrip("/")

        # 1. Try CKAN license register
        try:
            register = model.Package.get_license_register()
            for lid, lic in register.items():
                if getattr(lic, "url", "").rstrip("/") == url_stripped:
                    return {
                        "id": lid,
                        "title": getattr(lic, "title", ""),
                        "url": getattr(lic, "url", url),
                    }
        except Exception:
            pass

        # 2. Fall back to the CIOOS ckan_license.json
        try:
            # waf_datastream.py: harvesters/ → cioos_harvest/ → ckanext/
            #   → ckanext-cioos_harvest/ → src_extensions/ (or src/)
            lic_path = (
                Path(__file__).parent.parent.parent.parent.parent
                / "cioos-siooc-schema"
                / "ckan_license.json"
            )
            if lic_path.exists():
                for lic_data in json_stdlib.loads(lic_path.read_text(encoding="utf-8")):
                    if lic_data.get("url", "").rstrip("/") == url_stripped:
                        return {
                            "id": lic_data["id"],
                            "title": lic_data.get("title", ""),
                            "url": lic_data.get("url", url),
                        }
        except Exception as exc:
            log.debug("DataStream: CIOOS license file lookup failed: %s", exc)

        return None
    # ------------------------------------------------------------------
    # DOI normalisation
    # ------------------------------------------------------------------

    @staticmethod
    def _normalise_doi_url(identifier):
        """Return *identifier* as a fully-qualified HTTPS URL.

        DataStream XML sometimes stores the identifier as a bare DOI path
        (e.g. ``10.25976/rbmo-8i70``) rather than a full URL.  Everything
        downstream (resource URL, citation, unique-resource-identifier-full)
        needs a proper URL, so we normalise here.

        Rules (applied in order):
        1. Already a URL (starts with ``http://`` or ``https://``) — return
           as-is (but upgrade http → https for consistency).
        2. Starts with ``doi:`` — strip the prefix and prepend
           ``https://doi.org/``.
        3. Anything else — assume it is a bare DOI path and prepend
           ``https://doi.org/``.
        """
        if not identifier:
            return identifier
        identifier = identifier.strip()
        if identifier.lower().startswith("https://"):
            return identifier
        if identifier.lower().startswith("http://"):
            return "https://" + identifier[7:]
        if identifier.lower().startswith("doi:"):
            return "https://doi.org/" + identifier[4:]
        # bare DOI path or anything else
        log.debug("DataStream: normalising bare identifier to DOI URL: %s", identifier)
        return "https://doi.org/" + identifier

    # ------------------------------------------------------------------
    # Package dict construction
    # ------------------------------------------------------------------

    def get_package_dict(self, iso_values, harvest_object):
        # ----------------------------------------------------------------
        # Step 2 — Normalise the DOI identifier to a full HTTPS URL
        # ----------------------------------------------------------------
        if iso_values.get("unique-resource-identifier"):
            iso_values["unique-resource-identifier"] = self._normalise_doi_url(
                iso_values["unique-resource-identifier"]
            )
        doi_url = iso_values.get("unique-resource-identifier", "")

        package_dict = super().get_package_dict(iso_values, harvest_object)

        # ----------------------------------------------------------------
        # Step 6.5 — License: useLimitation → licence extra / use-constraints / license_id
        # ----------------------------------------------------------------
        # DataStream XML stores the license as gmd:useLimitation/gco:CharacterString
        # (a free-text URL), not as gmd:useConstraints/gmd:MD_RestrictionCode.
        # ckanext-spatial's ISODocument only reads useConstraints, so extras['licence']
        # ends up as '[]' and license_id is never resolved by the base class.
        # We parse the raw XML directly, fix the extras, and do a URL-based
        # license ID lookup against the CIOOS ckan_license.json.
        _license_url = self._extract_use_limitation_url(harvest_object)
        if _license_url:
            # Fix extras.licence (set by ckanext-spatial as empty list → '[]')
            for extra_item in package_dict.get("extras", []):
                if extra_item["key"] == "licence":
                    extra_item["value"] = _license_url
                    break
            else:
                package_dict.setdefault("extras", []).append(
                    {"key": "licence", "value": _license_url}
                )

            # Add extras.use-constraints (mirrors plugin.py ISpatialHarvester logic)
            if not any(
                extra_item["key"] == "use-constraints"
                for extra_item in package_dict.get("extras", [])
            ):
                package_dict["extras"].append(
                    {"key": "use-constraints", "value": _license_url}
                )

            # Resolve license id/title/url by URL when the base class could not
            _lic = self._lookup_license_by_url(_license_url)
            if _lic:
                if not package_dict.get("license_id"):
                    package_dict["license_id"] = _lic["id"]
                if not package_dict.get("license_title"):
                    package_dict["license_title"] = _lic.get("title", "")
                if not package_dict.get("license_url"):
                    package_dict["license_url"] = _lic.get("url", _license_url)
            elif not package_dict.get("license_id"):
                package_dict["license_id"] = _license_url
                log.warning(
                    "license_id not resolved for URL %r — using URL as fallback",
                    _license_url,
                )

        # ----------------------------------------------------------------
        # Step 6.8 — included_in_data_catalogue
        # ----------------------------------------------------------------
        # Mark all DataStream harvested records as belonging to the DataStream
        # catalogue.  This allows the CIOOS portal to display a "View on
        # DataStream" badge and filter by catalogue membership.
        if not package_dict.get("included_in_data_catalogue"):
            package_dict["included_in_data_catalogue"] = [
                {
                    "description": "DataStream is an open access platform for water quality data",
                    "name": "DataStream",
                    "url": "https://datastream.org",
                }
            ]

        # ----------------------------------------------------------------
        # Step 8 — Fix name / id from DOI path
        # ----------------------------------------------------------------
        # WAFHarvesterISO19115_3 derives name from guid.replace('.', '-')
        # which leaves '/' un-replaced.  DataStream GUIDs are bare DOI
        # paths (e.g. '10.25976/30dz-8f05') so we replace both '.' and '/'.
        guid = iso_values.get("guid", "")
        if guid:
            name = guid.replace(".", "-").replace("/", "-")
            package_dict["name"] = name
            package_dict["id"] = name

        # ----------------------------------------------------------------
        # Step 9 — Citation as a bilingual dict
        # ----------------------------------------------------------------
        package_dict["citation"] = {"en": doi_url, "fr": doi_url}

        # ----------------------------------------------------------------
        # Step 10 — unique-resource-identifier-full
        # ----------------------------------------------------------------
        package_dict["unique-resource-identifier-full"] = [{"code": doi_url}]

        # ----------------------------------------------------------------
        # Step 11 — Single "Access DataStream" resource
        # ----------------------------------------------------------------
        package_dict["resources"] = [
            {
                "url": doi_url,
                "name": "Access DataStream",
                "name_translated": {"en": "Access DataStream"},
                "description": "",
                "description_translated": {},
                "format": "HTML",
                "resource_locator_protocol": "",
                "resource_locator_function": "",
            }
        ]

        return package_dict


    # ------------------------------------------------------------------
    # Gather stage
    # ------------------------------------------------------------------

    def gather_stage(self, harvest_job, collection_package_id=None):
        log = logging.getLogger(__name__ + ".WAF.gather")
        log.debug("WafHarvester gather_stage for job: %r", harvest_job)

        self.harvest_job = harvest_job

        # Get source URL
        source_url = harvest_job.source.url

        self._set_source_config(harvest_job.source.config)

        ######  Get current harvest object out of db ######

        url_to_modified_db = {}  ## mapping of url to last_modified in db
        url_to_ids = {}  ## mapping of url to guid in db

        HOExtraAlias1 = aliased(HOExtra)
        HOExtraAlias2 = aliased(HOExtra)
        query = (
            model.Session.query(
                HarvestObject.guid,
                HarvestObject.package_id,
                HOExtraAlias1.value,
                HOExtraAlias2.value,
            )
            .join(HOExtraAlias1, HarvestObject.extras)
            .join(HOExtraAlias2, HarvestObject.extras)
            .filter(HOExtraAlias1.key == "waf_modified_date")
            .filter(HOExtraAlias2.key == "waf_location")
            .filter(HarvestObject.current.is_(True))
            .filter(HarvestObject.harvest_source_id == harvest_job.source.id)
        )

        for guid, package_id, modified_date, url in query:
            url_to_modified_db[url] = modified_date
            url_to_ids[url] = (guid, package_id)

        ######  Get current list of records from source ######

        # Get contents of sitemap.xml
        # https://datastream.org/dataset/sitemap.xml
        try:
            sitemap_response = requests.get(source_url, timeout=60)
            sitemap_response.raise_for_status()
        except requests.exceptions.RequestException as err:
            self._save_gather_error(
                "Unable to get content for URL: %s: %r" % (source_url, err), harvest_job
            )
            return None

        sitemape_content = sitemap_response.text

        # using dataset urls, generate url to xml metadata files. aka add /iso19115.xml to end
        url_to_modified_harvest = {}  ## mapping of url to last_modified in harvest
        try:
            # convert xml content to lxml etree
            sitemap_tree = etree.fromstring(str.encode(sitemape_content))
            for url_node in sitemap_tree.findall(
                ".//{http://www.sitemaps.org/schemas/sitemap/0.9}url"
            ):
                loc_node = url_node.find(
                    ".//{http://www.sitemaps.org/schemas/sitemap/0.9}loc"
                )
                last_modified_node = url_node.find(
                    ".//{http://www.sitemaps.org/schemas/sitemap/0.9}lastmod"
                )
                # DataStream serves metadata under a language path
                # (https://datastream.org/en-ca/dataset/{uuid}/iso19115.xml);
                # matches the URLs already stored by production harvests.
                base_url = loc_node.text
                if (
                    "/dataset/" in base_url
                    and "/en-ca/" not in base_url
                    and "/fr-ca/" not in base_url
                ):
                    base_url = base_url.replace("/dataset/", "/en-ca/dataset/", 1)
                url = base_url + "/iso19115.xml"
                modified_date = last_modified_node.text
                url_to_modified_harvest[url] = modified_date
        except Exception as err:
            msg = "Error extracting URLs from %s, error was %r" % (source_url, err)
            self._save_gather_error(msg, harvest_job)
            return None

        ######  Compare source and db ######

        harvest_locations = set(url_to_modified_harvest.keys())
        old_locations = set(url_to_modified_db.keys())

        new = harvest_locations - old_locations
        delete = old_locations - harvest_locations
        possible_changes = old_locations & harvest_locations
        change = []

        for item in possible_changes:
            if (
                not url_to_modified_harvest[item]
                or not url_to_modified_db[item]  # if there is no date assume change
                or url_to_modified_harvest[item] > url_to_modified_db[item]
            ):
                change.append(item)

        def create_extras(url, date, status):
            extras = [
                HOExtra(key="waf_modified_date", value=date),
                HOExtra(key="waf_location", value=url),
                HOExtra(key="status", value=status),
            ]
            if collection_package_id:
                extras.append(
                    HOExtra(key="collection_package_id", value=collection_package_id)
                )
            return extras

        ids = []
        for location in new:
            guid = hashlib.md5(location.encode("utf8", "ignore")).hexdigest()
            obj = HarvestObject(
                job=harvest_job,
                extras=create_extras(
                    location, url_to_modified_harvest[location], "new"
                ),
                guid=guid,
            )
            obj.save()
            ids.append(obj.id)

        for location in change:
            obj = HarvestObject(
                job=harvest_job,
                extras=create_extras(
                    location, url_to_modified_harvest[location], "change"
                ),
                guid=url_to_ids[location][0],
                package_id=url_to_ids[location][1],
            )
            obj.save()
            ids.append(obj.id)

        for location in delete:
            obj = HarvestObject(
                job=harvest_job,
                extras=create_extras("", "", "delete"),
                guid=url_to_ids[location][0],
                package_id=url_to_ids[location][1],
            )
            model.Session.query(HarvestObject).filter_by(
                guid=url_to_ids[location][0]
            ).update({"current": False}, False)

            obj.save()
            ids.append(obj.id)

        if len(ids) > 0:
            log.debug(
                f"{len(ids)} objects sent to the next stage: {len(new)} new, {len(change)} change, {len(delete)} delete"
            )
            return ids
        else:
            if config.get("ckan.harvest.status_mail.all", False):
                self._save_gather_error("No records to change", harvest_job)
            else:
                log.debug("No records to change")
            return []
