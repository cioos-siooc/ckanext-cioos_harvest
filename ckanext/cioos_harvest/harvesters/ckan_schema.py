"""
CIOOS CKAN Schema Harvester.

A harvester for CKAN instances that don't have a matching schema.
This harvester maps remote fields to CIOOS schema fields.
"""

import datetime
import logging

import requests
from ckan.lib.helpers import json
from ckan.logic import NotFound, ValidationError, get_action
from ckan.plugins import toolkit
from urllib3.contrib import pyopenssl

from ckan import model
from ckanext.cioos_harvest.harvesters.base import (
    ContentFetchError,
    ContentNotFoundError,
    RemoteResourceError,
    SearchError,
    from_json,
    get_extra,
    sanitize_tag,
)
from ckanext.cioos_harvest.harvesters.eov_keywords import eovs_from_keywords
from ckanext.harvest.harvesters.base import HarvesterBase
from ckanext.harvest.model import HarvestObject

log = logging.getLogger(__name__)

# Open Government Canada (open.canada.ca) codes -> CIOOS (ISO 19115) codes.
_OPEN_CANADA_PROGRESS = {
    "completed": "completed",
    "ongoing": "onGoing",
    "historical_archive": "historicalArchive",
    "planned": "planned",
    "under_development": "underDevelopment",
    "obsolete": "obsolete",
    "required": "required",
}
_OPEN_CANADA_FREQUENCY = {
    "as_needed": "asNeeded",
    "not_planned": "notPlanned",
    "unknown": "unknown",
    "irregular": "irregular",
    "continual": "continual",
    "P1D": "daily",
    "P1W": "weekly",
    "P2W": "fortnightly",
    "P1M": "monthly",
    "P3M": "quarterly",
    "P6M": "biannually",
    "P1Y": "annually",
}
# CanWIN (DataCite-style) codes -> CIOOS (ISO 19115) codes.
_CANWIN_PROGRESS = {
    "Complete": "completed",
    "In Progress": "onGoing",
    "Planned": "planned",
}
_CANWIN_FREQUENCY = {
    "Not planned": "notPlanned",
    "As needed": "asNeeded",
    "Continual": "continual",
    "Irregular": "irregular",
    "Unknown": "unknown",
    "Daily": "daily",
    "Weekly": "weekly",
    "Monthly": "monthly",
    "Annually": "annually",
}
_CANWIN_DATE_TYPE = {
    "Created": "creation",
    "Issued": "publication",
    "Updated": "revision",
}
_CIOOS_ROLES = {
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
}


def _english(value):
    """Return the English side of an Open Canada ``{"en": ..., "fr": ...}``
    value (possibly JSON-encoded), or the value itself if not bilingual."""
    if isinstance(value, str) and value.startswith("{"):
        try:
            value = json.loads(value)
        except ValueError:
            return value
    if isinstance(value, dict):
        return value.get("en") or value.get("fr")
    return value


def _open_canada_contact(value, role, individual_name=None):
    """Open Canada contact (JSON ``{"en": {organization_name, ...}}``) ->
    a CIOOS responsible-party dict, or None if there is no organisation."""
    contact = _english(value)
    if not isinstance(contact, dict) or not contact.get("organization_name"):
        return None
    party = {
        "organisation-name": contact["organization_name"],
        "contact-info_email": contact.get("electronic_mail_address", ""),
        "role": [role],
    }
    if individual_name:
        party["individual-name"] = individual_name
    return party


def _date(value):
    """``"2022-06-28 00:00:00"`` -> ``"2022-06-28"``."""
    return value.split(" ")[0] if value else None


def clean_keywords(keywords):
    """Sanitize ``{lang: [tag, ...]}`` keywords for CKAN's tag validator.

    Other CKANs allow characters ours rejects (``:``, ``/``, ``>``), which
    would otherwise fail the whole dataset. Empty and duplicate tags left
    after sanitizing are dropped.
    """
    if not isinstance(keywords, dict):
        return keywords
    return {
        lang: list(dict.fromkeys(filter(None, map(sanitize_tag, tags))))
        for lang, tags in keywords.items()
    }


def remote_keywords(package_dict):
    """The remote package's keywords as a fluent ``{lang: [tag, ...]}`` dict.

    A remote ``keywords`` dict (or JSON-encoded dict) is kept. A plain comma-separated string (e.g. a
    legacy CanWIN ``keywords`` extra, lifted because the CIOOS schema has a
    ``keywords`` field) is split; otherwise the remote tags are used. The same
    list goes under ``en`` and ``fr``, as remote CKANs rarely say which
    language a tag is in.
    """
    keywords = from_json(package_dict.get("keywords"))
    if isinstance(keywords, dict) and keywords:
        return keywords
    if isinstance(keywords, str) and keywords.strip():
        tags = [k.strip() for k in keywords.split(",") if k.strip()]
    else:
        tags = [
            x.get("name") or x.get("display_name") for x in package_dict.get("tags", [])
        ]
    return {"en": tags, "fr": list(tags)}


def _positions(coordinates):
    """Yield every ``[lon, lat]`` position in nested GeoJSON coordinates."""
    if coordinates and isinstance(coordinates[0], (int, float)):
        yield coordinates
        return
    for item in coordinates or []:
        yield from _positions(item)


def bbox_from_spatial(spatial):
    """GeoJSON geometry (dict or JSON string) -> the CIOOS ``bbox-*`` fields,
    or ``{}`` if it has no coordinates."""
    if isinstance(spatial, str):
        try:
            spatial = json.loads(spatial)
        except ValueError:
            return {}
    if not isinstance(spatial, dict):
        return {}
    geometries = spatial.get("geometries") or [spatial]
    positions = [p for g in geometries for p in _positions(g.get("coordinates"))]
    if not positions:
        return {}
    lons = [p[0] for p in positions]
    lats = [p[1] for p in positions]
    return {
        "bbox-west-long": str(min(lons)),
        "bbox-east-long": str(max(lons)),
        "bbox-south-lat": str(min(lats)),
        "bbox-north-lat": str(max(lats)),
    }


def map_open_canada_fields(package_dict):
    """Map Open Government Canada fields onto their CIOOS schema equivalents.

    Only fields carrying Open Canada's shapes are touched, so packages from
    other CKANs pass through unchanged. Its ``distributor`` shares the CIOOS
    field name but is a JSON string, so it is always converted (or dropped).
    """
    distributor = package_dict.get("distributor")
    if isinstance(distributor, str):
        party = _open_canada_contact(distributor, "distributor")
        package_dict["distributor"] = [party] if party else []

    if not package_dict.get("cited-responsible-party"):
        role = (package_dict.get("responsible_role") or "").split(";")[0].strip()
        party = _open_canada_contact(
            package_dict.get("contact_information"),
            role if role in _CIOOS_ROLES else "pointOfContact",
            individual_name=package_dict.get("creator"),
        )
        if party:
            package_dict["cited-responsible-party"] = [party]

    if not package_dict.get("metadata-point-of-contact"):
        org = _english(package_dict.get("metadata_contact"))
        if isinstance(org, str) and org:
            package_dict["metadata-point-of-contact"] = [
                {"organisation-name": org, "role": ["pointOfContact"]}
            ]

    begin = _date(package_dict.get("time_period_coverage_start"))
    if begin and not package_dict.get("temporal-extent"):
        package_dict["temporal-extent"] = [
            {
                "begin": begin,
                "end": _date(package_dict.get("time_period_coverage_end")) or "",
            }
        ]

    progress = _OPEN_CANADA_PROGRESS.get(package_dict.get("status"))
    if progress and not package_dict.get("progress"):
        package_dict["progress"] = progress

    frequency = _OPEN_CANADA_FREQUENCY.get(package_dict.get("frequency"))
    if frequency and not package_dict.get("frequency-of-update"):
        package_dict["frequency-of-update"] = frequency

    if not package_dict.get("dataset-reference-date"):
        dates = [
            {"type": date_type, "value": _date(package_dict.get(key))}
            for key, date_type in (
                ("date_published", "publication"),
                ("date_modified", "revision"),
            )
            if package_dict.get(key)
        ]
        if dates:
            package_dict["dataset-reference-date"] = dates


def _canwin_party(name, affiliation, email, orcid, role):
    """A CanWIN creator/contributor -> a CIOOS responsible-party dict."""
    party = {
        "individual-name": name,
        "organisation-name": affiliation or "",
        "contact-info_email": email or "",
        "role": [role],
    }
    if orcid:
        party.update(
            {
                "individual-uri_authority": "ORCID",
                "individual-uri_code-space": "orcid.org",
                "individual-uri_code": orcid,
            }
        )
    return party


def map_canwin_fields(package_dict):
    """Map CanWIN (canwin-datahub.ad.umanitoba.ca) fields onto their CIOOS
    schema equivalents.

    CanWIN uses a DataCite-style scheming schema; only packages carrying its
    ``creatorName`` list are touched, so other CKANs pass through unchanged.
    Must run before the remote ``groups`` are dropped: CanWIN's theme groups
    name the EOVs.
    """
    creators = package_dict.get("creatorName")
    if not isinstance(creators, list):
        return

    if not package_dict.get("cited-responsible-party"):
        parties = [
            _canwin_party(
                c.get("author"),
                c.get("creatorAffiliation"),
                c.get("creatorEmail"),
                c.get("creatorNameIdentifier"),
                "author",
            )
            for c in creators
            if c.get("author")
        ]
        parties += [
            _canwin_party(
                c.get("contributorName"),
                c.get("affiliation"),
                c.get("email"),
                c.get("nameIdentifier"),
                "contributor",
            )
            for c in package_dict.get("contributors") or []
            if c.get("contributorName")
        ]
        package_dict["cited-responsible-party"] = parties

    if not package_dict.get("metadata-point-of-contact") and (
        package_dict.get("contributorName")
    ):
        package_dict["metadata-point-of-contact"] = [
            _canwin_party(
                package_dict["contributorName"],
                package_dict.get("dataCuratorAffiliation"),
                package_dict.get("dataCuratorEmail"),
                None,
                "pointOfContact",
            )
        ]

    if package_dict.get("startDate") and not package_dict.get("temporal-extent"):
        package_dict["temporal-extent"] = [
            {
                "begin": package_dict["startDate"],
                "end": package_dict.get("endDate") or "",
            }
        ]

    progress = _CANWIN_PROGRESS.get(package_dict.get("status"))
    if progress and not package_dict.get("progress"):
        package_dict["progress"] = progress

    frequency = _CANWIN_FREQUENCY.get(package_dict.get("frequency"))
    if frequency and not package_dict.get("frequency-of-update"):
        package_dict["frequency-of-update"] = frequency

    if package_dict.get("Date") and not package_dict.get("dataset-reference-date"):
        date_type = _CANWIN_DATE_TYPE.get(package_dict.get("dateType"), "revision")
        package_dict["dataset-reference-date"] = [
            {"type": date_type, "value": package_dict["Date"]}
        ]

    # CanWIN's SPDX ids are the ids of our licence list.
    if not package_dict.get("license_id") and package_dict.get("rightsIdentifier"):
        package_dict["license_id"] = package_dict["rightsIdentifier"]

    if not package_dict.get("eov"):
        terms = [
            g.get("title") or g.get("name") for g in package_dict.get("groups") or []
        ]
        terms += [t.get("name") for t in package_dict.get("tags") or []]
        eovs = eovs_from_keywords({"en": [t for t in terms if t]})
        if eovs:
            package_dict["eov"] = eovs


class CIOOSCKANSchemaHarvester(HarvesterBase):
    """
    A Harvester for CKAN instances without matching schema.

    This harvester maps remote CKAN fields to CIOOS schema fields,
    handling multilingual fields, keywords, and other CIOOS-specific
    metadata requirements.
    """

    config = None

    api_version = 2
    action_api_version = 3

    def _get_action_api_offset(self):
        return "/api/%d/action" % self.action_api_version

    def _get_search_api_offset(self):
        return "%s/package_search" % self._get_action_api_offset()

    def _get_content(self, url, params=None):
        if params is None:
            params = {}

        headers = {}
        api_key = self.config.get("api_key")
        if api_key:
            headers["Authorization"] = api_key

        pyopenssl.inject_into_urllib3()

        try:
            http_response = requests.get(
                url, headers=headers, params=params, timeout=(10, 120)
            )
            http_response.raise_for_status()
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 404:
                raise ContentNotFoundError("HTTP error: %s" % e.response.status_code)
            else:
                raise ContentFetchError("HTTP error: %s" % e.response.status_code)
        except requests.exceptions.Timeout as e:
            raise ContentFetchError("HTTP timeout: %s" % str(e))
        except requests.exceptions.TooManyRedirects as e:
            raise ContentFetchError("HTTP too many redirects: %s" % str(e))
        except requests.exceptions.RequestException as e:
            raise ContentFetchError("HTTP request exception: %s" % str(e))
        except Exception as e:
            raise ContentFetchError("HTTP general exception: %s" % e)
        return http_response.text

    def _get_group(self, base_url, group):
        url = base_url + self._get_action_api_offset() + "/group_show?id=" + group["id"]
        try:
            content = self._get_content(url)
            data = json.loads(content)
            if self.action_api_version == 3:
                return data.pop("result")
            return data
        except (ContentFetchError, ValueError):
            log.debug("Could not fetch/decode remote group")
            raise RemoteResourceError("Could not fetch/decode remote group")

    def _get_organization(self, base_url, org_name):
        url = (
            base_url
            + self._get_action_api_offset()
            + "/organization_show?id="
            + org_name
        )
        try:
            content = self._get_content(url)
            content_dict = json.loads(content)
            return content_dict["result"]
        except (ContentFetchError, ValueError, KeyError):
            log.debug("Could not fetch/decode remote organization")
            raise RemoteResourceError("Could not fetch/decode remote organization")

    def _set_config(self, config_str):
        if config_str:
            self.config = json.loads(config_str)
            if "api_version" in self.config:
                self.api_version = int(self.config["api_version"])

            log.debug("Using config: %r", self.config)
        else:
            self.config = {}

    def info(self):
        return {
            "name": "ckan_schema",
            "title": "CKAN Schema",
            "description": "Harvests remote CKAN instances without matching schema",
            "form_config_interface": "Text",
        }

    def validate_config(self, config):
        if not config:
            return config

        try:
            config_obj = json.loads(config)

            if "api_version" in config_obj:
                try:
                    int(config_obj["api_version"])
                except ValueError:
                    raise ValueError("api_version must be an integer")

            if "default_tags" in config_obj:
                if not isinstance(config_obj["default_tags"], list):
                    raise ValueError("default_tags must be a list")
                if config_obj["default_tags"] and not isinstance(
                    config_obj["default_tags"][0], dict
                ):
                    raise ValueError("default_tags must be a list of dictionaries")

            if "default_groups" in config_obj:
                if not isinstance(config_obj["default_groups"], list):
                    raise ValueError(
                        "default_groups must be a *list* of group names/ids"
                    )
                if config_obj["default_groups"] and not isinstance(
                    config_obj["default_groups"][0], str
                ):
                    raise ValueError(
                        "default_groups must be a list of group "
                        "names/ids (i.e. strings)"
                    )

                # Check if default groups exist
                context = {"model": model, "user": toolkit.c.user}
                config_obj["default_group_dicts"] = []
                for group_name_or_id in config_obj["default_groups"]:
                    try:
                        group = get_action("group_show")(
                            context, {"id": group_name_or_id}
                        )
                        # save the dict to the config object, as we'll need it
                        # in the import_stage of every dataset
                        config_obj["default_group_dicts"].append(group)
                    except NotFound:
                        raise ValueError("Default group not found")
                config = json.dumps(config_obj)

            if "default_extras" in config_obj:
                if not isinstance(config_obj["default_extras"], dict):
                    raise ValueError("default_extras must be a dictionary")

            if (
                "organizations_filter_include" in config_obj
                and "organizations_filter_exclude" in config_obj
            ):
                raise ValueError(
                    "Harvest configuration cannot contain both "
                    "organizations_filter_include and "
                    "organizations_filter_exclude"
                )

            if (
                "groups_filter_include" in config_obj
                and "groups_filter_exclude" in config_obj
            ):
                raise ValueError(
                    "Harvest configuration cannot contain both "
                    "groups_filter_include and groups_filter_exclude"
                )

            remote_dataset_types = config_obj.get("remote_dataset_types", [])
            if not isinstance(remote_dataset_types, list) or not all(
                isinstance(t, str) and t.strip() for t in remote_dataset_types
            ):
                raise ValueError("remote_dataset_types must be a list of strings")

            if "user" in config_obj:
                # Check if user exists
                context = {"model": model, "user": toolkit.c.user}
                try:
                    get_action("user_show")(context, {"id": config_obj.get("user")})
                except NotFound:
                    raise ValueError("User not found")

            for key in ("read_only", "force_all"):
                if key in config_obj:
                    if not isinstance(config_obj[key], bool):
                        raise ValueError("%s must be boolean" % key)

        except ValueError as e:
            raise e

        return config

    def gather_stage(self, harvest_job):
        log.debug(
            "In CIOOSCKANSchemaHarvester gather_stage (%s)", harvest_job.source.url
        )
        toolkit.requires_ckan_version(min_version="2.0")
        get_all_packages = True

        self._set_config(harvest_job.source.config)

        # Get source URL
        remote_ckan_base_url = harvest_job.source.url.rstrip("/")

        # Filter in/out datasets from particular organizations
        fq_terms = []
        org_filter_include = self.config.get("organizations_filter_include", [])
        org_filter_exclude = self.config.get("organizations_filter_exclude", [])
        if org_filter_include:
            fq_terms.append(
                " OR ".join(
                    "organization:%s" % org_name for org_name in org_filter_include
                )
            )
        elif org_filter_exclude:
            fq_terms.extend(
                "-organization:%s" % org_name for org_name in org_filter_exclude
            )

        groups_filter_include = self.config.get("groups_filter_include", [])
        groups_filter_exclude = self.config.get("groups_filter_exclude", [])
        if groups_filter_include:
            fq_terms.append(
                " OR ".join(
                    "groups:%s" % group_name for group_name in groups_filter_include
                )
            )
        elif groups_filter_exclude:
            fq_terms.extend(
                "-groups:%s" % group_name for group_name in groups_filter_exclude
            )

        # Remote CKANs with several scheming types (e.g. CanWIN's projects,
        # publications and instruments) return them all from package_search.
        remote_dataset_types = self.config.get("remote_dataset_types", [])
        if remote_dataset_types:
            fq_terms.append("+dataset_type:(%s)" % " OR ".join(remote_dataset_types))

        # Ideally we can request from the remote CKAN only those datasets
        # modified since the last completely successful harvest.
        last_error_free_job = self.last_error_free_job(harvest_job)
        log.debug("Last error-free job: %r", last_error_free_job)
        if last_error_free_job and not self.config.get("force_all", False):
            get_all_packages = False

            # Request only the datasets modified since
            last_time = last_error_free_job.gather_started
            # Note: SOLR works in UTC, and gather_started is also UTC, so
            # this should work as long as local and remote clocks are
            # relatively accurate. Going back a little earlier, just in case.
            get_changes_since = (last_time - datetime.timedelta(hours=1)).isoformat()
            log.info("Searching for datasets modified since: %s UTC", get_changes_since)

            fq_since_last_time = f"metadata_modified:[{get_changes_since}Z TO *]"

            try:
                pkg_dicts = self._search_for_datasets(
                    remote_ckan_base_url, fq_terms + [fq_since_last_time]
                )
            except SearchError as e:
                log.info(
                    "Searching for datasets changed since last time gave an error: %s",
                    e,
                )
                get_all_packages = True

            if not get_all_packages and not pkg_dicts:
                log.info(
                    "No datasets have been updated on the remote "
                    "CKAN instance since the last harvest job %s",
                    last_time,
                )
                return []

        # Fall-back option - request all the datasets from the remote CKAN
        if get_all_packages:
            # Request all remote packages
            try:
                pkg_dicts = self._search_for_datasets(remote_ckan_base_url, fq_terms)
            except SearchError as e:
                log.info("Searching for all datasets gave an error: %s", e)
                self._save_gather_error(
                    "Unable to search remote CKAN for datasets:%s url:%s"
                    "terms:%s" % (e, remote_ckan_base_url, fq_terms),
                    harvest_job,
                )
                return None
        if not pkg_dicts:
            self._save_gather_error(
                "No datasets found at CKAN: %s" % remote_ckan_base_url, harvest_job
            )
            return []

        # Create harvest objects for each dataset
        try:
            package_ids = set()
            object_ids = []
            for pkg_dict in pkg_dicts:
                if pkg_dict["id"] in package_ids:
                    log.info(
                        "Discarding duplicate dataset %s - probably due "
                        "to datasets being changed at the same time as "
                        "when the harvester was paging through",
                        pkg_dict["id"],
                    )
                    continue
                package_ids.add(pkg_dict["id"])

                log.debug(
                    "Creating HarvestObject for %s %s", pkg_dict["name"], pkg_dict["id"]
                )
                obj = HarvestObject(
                    guid=pkg_dict["id"], job=harvest_job, content=json.dumps(pkg_dict)
                )
                obj.save()
                object_ids.append(obj.id)

            return object_ids
        except Exception as e:
            self._save_gather_error("%r" % str(e), harvest_job)

    def _search_for_datasets(self, remote_ckan_base_url, fq_terms=None):
        """
        Does a dataset search on a remote CKAN and returns the results.

        Deals with paging to return all the results, not just the first page.
        """
        base_search_url = remote_ckan_base_url + self._get_search_api_offset()
        params = {"rows": "100", "start": "0"}
        # There is the worry that datasets will be changed whilst we are paging
        # through them.
        # * In SOLR 4.7 there is a cursor, but not using that yet
        #   because few CKANs are running that version yet.
        # * However we sort, then new names added or removed before the current
        #   page would cause existing names on the next page to be missed or
        #   double counted.
        # * Another approach might be to sort by metadata_modified and always
        #   ask for changes since (and including) the date of the last item of
        #   the day before. However if the entire page is of the exact same
        #   time, then you end up in an infinite loop asking for the same page.
        # * We choose a balanced approach of sorting by ID, which means
        #   datasets are only missed if some are removed, which is far less
        #   likely than any being added. If some are missed then it is assumed
        #   they will harvested the next time anyway. When datasets are added,
        #   we are at risk of seeing datasets twice in the paging, so we detect
        #   and remove any duplicates.
        params["sort"] = "id asc"
        if fq_terms:
            params["fq"] = " ".join(fq_terms)

        use_default_schema = self.config.get("use_default_schema", False)
        package_type = self.config.get("force_package_type", None)
        if use_default_schema:
            params["use_default_schema"] = use_default_schema

        pkg_dicts = []
        pkg_ids = set()
        previous_content = None
        while True:
            url = base_search_url
            log.debug("Searching for CKAN datasets: %s", url)
            try:
                content = self._get_content(url, params)
            except ContentFetchError as e:
                raise SearchError(
                    "Error sending request to search remote "
                    "CKAN instance %s using URL %r. Error: %s"
                    % (remote_ckan_base_url, url, e)
                )

            if previous_content and content == previous_content:
                raise SearchError("The paging doesn't seem to work. URL: %s" % url)
            try:
                response_dict = json.loads(content)
            except ValueError:
                raise SearchError(
                    "Response from remote CKAN was not JSON: %r" % content
                )
            try:
                pkg_dicts_page = response_dict.get("result", {}).get("results", [])
            except ValueError:
                raise SearchError(
                    "Response JSON did not contain result/results: %r" % response_dict
                )

            # Weed out any datasets found on previous pages (should datasets be
            # changing while we page)
            ids_in_page = set(p["id"] for p in pkg_dicts_page)
            duplicate_ids = ids_in_page & pkg_ids
            if duplicate_ids:
                pkg_dicts_page = [
                    p for p in pkg_dicts_page if p["id"] not in duplicate_ids
                ]
            pkg_ids |= ids_in_page

            pkg_dicts.extend(pkg_dicts_page)

            if len(pkg_dicts_page) == 0:
                break

            for p in pkg_dicts_page:
                if p["type"] and package_type:
                    p["type"] = package_type

            params["start"] = str(int(params["start"]) + int(params["rows"]))

        return pkg_dicts

    def fetch_stage(self, harvest_object):
        # Nothing to do here - we got the package dict in the search in the
        # gather stage
        return True

    def import_stage(self, harvest_object):
        log.debug("In CIOOSCKANSchemaHarvester import_stage")

        base_context = {
            "model": model,
            "session": model.Session,
            "user": self._get_user_name(),
        }
        if not harvest_object:
            log.error("No harvest object received")
            return False

        if harvest_object.content is None:
            self._save_object_error(
                "Empty content for object %s" % harvest_object.id,
                harvest_object,
                "Import",
            )
            return False

        self._set_config(harvest_object.job.source.config)

        try:
            package_dict = json.loads(harvest_object.content)

            if package_dict.get("type") == "harvest":
                log.warning("Remote dataset is a harvest source, ignoring...")
                return True

            # Before the remote groups are dropped: it reads EOVs from them.
            map_canwin_fields(package_dict)

            # Set default tags if needed
            default_tags = self.config.get("default_tags", [])
            if default_tags:
                if "tags" not in package_dict:
                    package_dict["tags"] = []
                package_dict["tags"].extend(
                    [t for t in default_tags if t not in package_dict["tags"]]
                )

            remote_groups = self.config.get("remote_groups", None)
            if remote_groups not in ("only_local", "create"):
                # Ignore remote groups
                package_dict.pop("groups", None)
            else:
                if "groups" not in package_dict:
                    package_dict["groups"] = []

                # check if remote groups exist locally, otherwise remove
                validated_groups = []

                for group_ in package_dict["groups"]:
                    try:
                        try:
                            if "id" in group_:
                                data_dict = {"id": group_["id"]}
                                group = get_action("group_show")(
                                    base_context.copy(), data_dict
                                )
                            else:
                                raise NotFound

                        except NotFound:
                            if "name" in group_:
                                data_dict = {"id": group_["name"]}
                                group = get_action("group_show")(
                                    base_context.copy(), data_dict
                                )
                            else:
                                raise NotFound
                        # Found local group
                        validated_groups.append(
                            {"id": group["id"], "name": group["name"]}
                        )

                    except NotFound:
                        log.info("Group %s is not available", group_)
                        if remote_groups == "create":
                            try:
                                group = self._get_group(
                                    harvest_object.source.url, group_
                                )
                            except RemoteResourceError:
                                log.error("Could not get remote group %s", group_)
                                continue

                            for key in [
                                "packages",
                                "created",
                                "users",
                                "groups",
                                "tags",
                                "extras",
                                "display_name",
                            ]:
                                group.pop(key, None)

                            get_action("group_create")(base_context.copy(), group)
                            log.info("Group %s has been newly created", group_)
                            validated_groups.append(
                                {"id": group["id"], "name": group["name"]}
                            )

                package_dict["groups"] = validated_groups

            # Local harvest source organization
            source_dataset = get_action("package_show")(
                base_context.copy(), {"id": harvest_object.source.id}
            )
            local_org = source_dataset.get("owner_org")

            remote_orgs = self.config.get("remote_orgs", None)

            if remote_orgs not in ("only_local", "create"):
                # Assign dataset to the source organization
                package_dict["owner_org"] = local_org
            else:
                if "owner_org" not in package_dict:
                    package_dict["owner_org"] = None

                # check if remote org exist locally, otherwise remove
                validated_org = None
                remote_org = package_dict["owner_org"]

                if remote_org:
                    try:
                        data_dict = {"id": remote_org}
                        org = get_action("organization_show")(
                            base_context.copy(), data_dict
                        )
                        validated_org = org["id"]
                    except NotFound:
                        log.info("Organization %s is not available", remote_org)
                        if remote_orgs == "create":
                            try:
                                try:
                                    org = self._get_organization(
                                        harvest_object.source.url, remote_org
                                    )
                                except RemoteResourceError:
                                    # fallback if remote CKAN exposes organizations as groups
                                    # this especially targets older versions of CKAN
                                    org = self._get_group(
                                        harvest_object.source.url, remote_org
                                    )

                                for key in [
                                    "packages",
                                    "created",
                                    "users",
                                    "groups",
                                    "tags",
                                    "extras",
                                    "display_name",
                                    "type",
                                ]:
                                    org.pop(key, None)
                                get_action("organization_create")(
                                    base_context.copy(), org
                                )
                                log.info(
                                    "Organization %s has been newly created", remote_org
                                )
                                validated_org = org["id"]
                            except (RemoteResourceError, ValidationError):
                                log.error("Could not get remote org %s", remote_org)

                package_dict["owner_org"] = validated_org or local_org

            # Set default groups if needed
            default_groups = self.config.get("default_groups", [])
            if default_groups:
                if "groups" not in package_dict:
                    package_dict["groups"] = []
                existing_group_ids = [g["id"] for g in package_dict["groups"]]
                package_dict["groups"].extend(
                    [
                        g
                        for g in self.config["default_group_dicts"]
                        if g["id"] not in existing_group_ids
                    ]
                )

            # Set default extras if needed
            default_extras = self.config.get("default_extras", {})

            if default_extras:
                override_extras = self.config.get("override_extras", False)
                if "extras" not in package_dict:
                    package_dict["extras"] = []
                for key, value in default_extras.items():
                    existing_extra = get_extra(key, package_dict)
                    if existing_extra and not override_extras:
                        continue  # no need for the default
                    if existing_extra:
                        package_dict["extras"].remove(existing_extra)
                    # Look for replacement strings
                    if isinstance(value, str):
                        value = value.format(
                            harvest_source_id=harvest_object.job.source.id,
                            harvest_source_url=harvest_object.job.source.url.strip("/"),
                            harvest_source_title=harvest_object.job.source.title,
                            harvest_job_id=harvest_object.job.id,
                            harvest_object_id=harvest_object.id,
                            dataset_id=package_dict["id"],
                        )

                    package_dict["extras"].append({"key": key, "value": value})

            for resource in package_dict.get("resources", []):
                # Clear remote url_type for resources (eg datastore, upload) as
                # we are only creating normal resources with links to the
                # remote ones
                resource.pop("url_type", None)

                # Clear revision_id as the revision won't exist on this CKAN
                # and saving it will cause an IntegrityError with the foreign
                # key.
                resource.pop("revision_id", None)

            schema = toolkit.h.scheming_get_dataset_schema("dataset", "false")
            map_schema_fields = map(lambda x: x["field_name"], schema["dataset_fields"])
            schema_field_names = set(map_schema_fields)
            # Strip remote harvest extras so they don't shadow the local
            # values that ckanext-harvest's before_dataset_index adds to
            # the Solr index.
            _remote_harvest_keys = {
                "harvest_source_id",
                "harvest_source_url",
                "harvest_source_title",
                "harvest_object_id",
            }
            extras_not_in_schema = []

            for extra in package_dict.get("extras", []):
                if extra["key"] in _remote_harvest_keys:
                    continue
                if extra["key"] in schema_field_names:
                    package_dict[extra["key"]] = extra["value"]
                else:
                    extras_not_in_schema.append(extra)

            package_dict["extras"] = extras_not_in_schema
            map_open_canada_fields(package_dict)
            if not package_dict.get("bbox-north-lat"):
                package_dict.update(bbox_from_spatial(package_dict.get("spatial")))

            package_type = self.config.get(
                "force_package_type",
                package_dict.get("type", package_dict.get("resource-type")),
            )

            if not package_dict.get("resource-type"):
                package_dict["resource-type"] = package_type

            if not package_dict.get("metadata-language"):
                package_dict["metadata-language"] = package_dict.get(
                    "metadata_language", "en"
                )[0:2].lower()

            if not package_dict.get("xml_location_url"):
                package_dict["xml_location_url"] = harvest_object.job.source.url.strip(
                    "/"
                )

            if not package_dict.get("title_translated"):
                package_dict["title_translated"] = {
                    "en": package_dict.get("title", "Not Available"),
                    "fr": package_dict.get("title", "Not Available"),
                }

            if not package_dict.get("notes_translated"):
                package_dict["notes_translated"] = {
                    "en": package_dict.get("notes", "Not Available"),
                    "fr": package_dict.get("notes", "Not Available"),
                }

            package_dict["keywords"] = remote_keywords(package_dict)

            # Before clean_keywords: it strips the ">" and "/" that
            # eovs_from_keywords splits keyword paths on.
            if not package_dict.get("eov"):
                package_dict["eov"] = eovs_from_keywords(package_dict["keywords"]) or [
                    "other"
                ]

            package_dict["keywords"] = clean_keywords(package_dict["keywords"])

            if not package_dict.get("cited-responsible-party"):
                crp = []
                for x in package_dict.get("contacts", []):
                    org = {}
                    if x.get("organization"):
                        try:
                            org = self._get_organization(
                                harvest_object.source.url, x.get("organization")
                            )
                        except RemoteResourceError:
                            log.warning(
                                "Could not fetch organization %s for contact",
                                x.get("organization"),
                            )
                    crp.append(
                        {
                            "individual-name": x.get("name"),
                            "organisation-name": org.get("title"),
                            "contact-info_email": x.get("email"),
                            "role": [x["role"]] if x.get("role") else [],
                        }
                    )
                package_dict["cited-responsible-party"] = crp

            if not package_dict.get("metadata-point-of-contact"):
                package_dict["metadata-point-of-contact"] = [
                    x
                    for x in package_dict["cited-responsible-party"]
                    if "pointOfContact" in x.get("role", [])
                ]

            if not package_dict.get("frequency-of-update"):
                package_dict["frequency-of-update"] = "unknown"

            if not package_dict.get("progress"):
                package_dict["progress"] = package_dict.get(
                    "resource_status", "onGoing"
                )

            if not package_dict.get("dataset-reference-date"):
                package_dict["dataset-reference-date"] = [
                    {"type": x.get("type"), "value": x.get("date")}
                    for x in package_dict.get("dates", [])
                ]

            license_mapping = self.config.get("license_mapping", {})
            license_id = package_dict.get("license_id")
            if license_mapping and license_id:
                package_dict["license_id"] = license_mapping.get(license_id, license_id)

            result = self._create_or_update_package(
                package_dict, harvest_object, package_dict_form="package_show"
            )

            return result
        except ValidationError as e:
            log.exception(e)
            self._save_object_error(
                "Invalid package with GUID %s: %r"
                % (harvest_object.guid, e.error_dict),
                harvest_object,
                "Import",
            )
            return False
        except Exception as e:
            log.exception(e)
            self._save_object_error("%s" % e, harvest_object, "Import")
            return False
