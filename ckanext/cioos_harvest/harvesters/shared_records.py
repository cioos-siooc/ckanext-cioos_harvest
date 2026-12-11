"""Records that several harvest sources of one catalogue supply.

The same metadata record often reaches a catalogue through more than one
harvest source: the WAF that publishes it and a CKAN catalogue relaying it,
or two regional catalogues. Each record becomes **one** dataset:

- every source keeps its own current harvest object for the record, all
  pointing at the shared dataset (the *contributors*);
- the dataset carries the metadata of the **primary** contributor, the one
  with the highest :func:`rank`: a source's ``priority`` config (default 0),
  then whether it reads the record at its origin, then the older source;
- ``included_in_data_catalogue`` lists the primary's catalogues followed by
  one entry per other contributor, so the dataset page shows every catalogue
  the record is available from;
- the dataset is deleted only when its last contributor drops the record.

The rank is recomputed from the contributors on every import, so nothing
records which source is primary, and a tie never flips ownership.
"""

import json
import logging

import ckan.plugins.toolkit as toolkit

from ckan import model
from ckanext.cioos_harvest.harvesters.base import (
    deduplicate_catalogue_entries,
    load_json,
    make_site_catalogue_entry,
    make_source_catalogue_entry,
)
from ckanext.cioos_harvest.model.iso19115_3 import doi_from_identifiers
from ckanext.harvest.model import HarvestObject

log = logging.getLogger(__name__)

# Solr field holding the dataset's DOI (indexed by the plugin), used to find
# a copy of the record that arrived under another id.
DOI_INDEX_FIELD = "cioos_doi"


# ---------------------------------------------------------------------------
# Ranking
# ---------------------------------------------------------------------------


def _norm_url(url):
    url = (url or "").strip().lower()
    for prefix in ("https://", "http://"):
        if url.startswith(prefix):
            url = url[len(prefix) :]
    return url.rstrip("/")


def source_config(source):
    try:
        return json.loads(source.config or "{}")
    except ValueError:
        return {}


def source_priority(source):
    """The ``priority`` set in a source's config; 0 when unset or not an integer."""
    value = source_config(source).get("priority", 0)
    try:
        return int(value)
    except (TypeError, ValueError):
        log.warning(
            "Harvest source %s: priority %r is not an integer", source.id, value
        )
        return 0


def is_origin(harvest_object):
    """Whether the object read the record where it is published.

    A metadata document (WAF, CSW, DataStream) is the origin. A package from a
    remote CKAN is the origin when its catalogue list names no catalogue but
    that remote's own, so a copy the remote relays from elsewhere is not.
    """
    content = (harvest_object.content or "").lstrip()
    if not content.startswith("{"):
        return True
    remote = load_json(content)
    own = _norm_url(harvest_object.source.url)
    return all(_norm_url(c.get("url")) == own for c in _catalogues(remote))


def rank(harvest_object):
    source = harvest_object.source
    created = source.created.timestamp() if source.created else 0
    return (source_priority(source), is_origin(harvest_object), -created)


# ---------------------------------------------------------------------------
# Contributors
# ---------------------------------------------------------------------------


def contributors(package_id):
    """The current harvest object of each source supplying the dataset."""
    objects = (
        model.Session.query(HarvestObject)
        .filter(HarvestObject.package_id == package_id)
        .filter(HarvestObject.current == True)  # noqa: E712
        .order_by(HarvestObject.import_finished.desc().nullslast())
        .all()
    )
    by_source = {}
    for obj in objects:
        by_source.setdefault(obj.harvest_source_id, obj)
    return list(by_source.values())


def primary_object(package_id):
    """The contributor whose metadata the dataset carries, or None."""
    objects = contributors(package_id)
    return max(objects, key=rank) if objects else None


# ---------------------------------------------------------------------------
# Matching
# ---------------------------------------------------------------------------


def _active_package(id_or_name):
    pkg = model.Package.get(id_or_name) if id_or_name else None
    return pkg if pkg is not None and pkg.state == "active" else None


def _package_by_doi(doi):
    if not doi:
        return None
    result = toolkit.get_action("package_search")(
        {"ignore_auth": True},
        {"fq": '+%s:"%s"' % (DOI_INDEX_FIELD, doi.lower()), "rows": 1, "fl": "id"},
    )
    if result["results"]:
        return _active_package(result["results"][0]["id"])
    return None


def find_existing_package(package_dict, harvest_object, match_name=True):
    """The dataset already holding this record, or None.

    Looks up, in order: the dataset the source already supplies (set at
    gather), the package id, the name (when ``match_name``: catalogues derive
    names from metadata identifiers, sources with arbitrary slugs should not
    match on them) and the DOI.
    """
    pkg = _active_package(harvest_object.package_id) or _active_package(
        package_dict.get("id")
    )
    if pkg is None and match_name:
        pkg = _active_package(package_dict.get("name"))
    if pkg is None:
        pkg = _package_by_doi(
            doi_from_identifiers(
                load_json(package_dict.get("unique-resource-identifier-full"))
            )
        )
    return pkg


# ---------------------------------------------------------------------------
# Catalogue list
# ---------------------------------------------------------------------------


def _catalogues(package_dict):
    value = load_json(package_dict.get("included_in_data_catalogue")) or []
    if isinstance(value, dict):
        value = [value]
    return [load_json(c) for c in value if isinstance(load_json(c), dict)]


def merge_catalogues(catalogues, extra_sources):
    """``catalogues`` + one entry per extra source, this site last, deduplicated."""
    site = make_site_catalogue_entry()
    site_url = _norm_url(site.get("url"))
    entries = [c for c in catalogues if _norm_url(c.get("url")) != site_url]
    entries += [make_source_catalogue_entry(s, source_config(s)) for s in extra_sources]
    return deduplicate_catalogue_entries(entries + [site])


# ---------------------------------------------------------------------------
# Import / delete
# ---------------------------------------------------------------------------


def resolve(package_dict, harvest_object, match_name=True):
    """Return ``(package_dict, write)`` for a record other sources may supply too.

    When another source already supplies the record, the harvest object is
    linked to that dataset (``harvest_object.package_id``) and the result is:

    - this source is primary: its own dict, written onto the existing
      dataset, listing the other contributors' catalogues;
    - otherwise: the existing dataset unchanged except that its catalogue
      list gains this source; ``write`` is False when it already lists it.

    Records no other source supplies, and datasets no harvest source
    supplies (created by hand), come back unchanged.
    """
    pkg = find_existing_package(package_dict, harvest_object, match_name)
    if pkg is None:
        return package_dict, True
    others = [
        obj
        for obj in contributors(pkg.id)
        if obj.harvest_source_id != harvest_object.harvest_source_id
    ]
    if not others:
        return package_dict, True

    harvest_object.package_id = pkg.id
    harvest_object.add()

    primary = max(others + [harvest_object], key=rank)
    if primary is harvest_object:
        log.info(
            "Record %s: source %s is primary over %s",
            harvest_object.guid,
            harvest_object.source.title,
            ", ".join(o.source.title for o in others),
        )
        package_dict = dict(package_dict, id=pkg.id, name=pkg.name)
        package_dict["included_in_data_catalogue"] = merge_catalogues(
            _catalogues(package_dict), [o.source for o in others]
        )
        return package_dict, True

    log.info(
        "Record %s: source %s adds its catalogue, %s is primary",
        harvest_object.guid,
        harvest_object.source.title,
        primary.source.title,
    )
    existing = toolkit.get_action("package_show")(
        {"ignore_auth": True, "use_cache": False}, {"id": pkg.id}
    )
    catalogues = _catalogues(existing)
    listed = {_norm_url(c.get("url")) for c in catalogues}
    if _norm_url(harvest_object.source.url) in listed:
        return existing, False
    # Unchanged metadata would make ckanext-harvest skip the update and leave
    # this source without a current object for the record.
    existing.pop("metadata_modified", None)
    existing["included_in_data_catalogue"] = merge_catalogues(
        catalogues, [harvest_object.source]
    )
    return existing, True


def release(harvest_object, package_id, context):
    """Drop a source's copy of a record other sources still supply.

    Retires the source's harvest objects for the dataset and removes its
    catalogue entry, then returns True. Returns False when no other source
    supplies the dataset, so the caller deletes it as usual. If the source was
    primary, the dataset keeps its metadata until the next primary re-imports.
    """
    source_id = harvest_object.harvest_source_id
    others = [
        obj for obj in contributors(package_id) if obj.harvest_source_id != source_id
    ]
    if not others:
        return False

    model.Session.query(HarvestObject).filter(
        HarvestObject.package_id == package_id,
        HarvestObject.harvest_source_id == source_id,
    ).update({"current": False}, synchronize_session=False)
    harvest_object.current = False
    harvest_object.add()

    own = _norm_url(harvest_object.source.url)
    kept_urls = {_norm_url(o.source.url) for o in others}
    pkg = toolkit.get_action("package_show")(
        dict(context, use_cache=False), {"id": package_id}
    )
    catalogues = [
        c
        for c in _catalogues(pkg)
        if _norm_url(c.get("url")) != own or own in kept_urls
    ]
    toolkit.get_action("package_patch")(
        dict(context), {"id": package_id, "included_in_data_catalogue": catalogues}
    )
    log.info(
        "Record %s: source %s dropped it, still supplied by %s",
        harvest_object.guid,
        harvest_object.source.title,
        ", ".join(o.source.title for o in others),
    )
    return True


class SharedRecordsMixin:
    """For harvesters writing through ``HarvesterBase._create_or_update_package``."""

    # Remote names are arbitrary slugs for some sources (open.canada.ca).
    shared_record_match_name = True

    def _create_or_update_package(self, package_dict, harvest_object, *args, **kwargs):
        package_dict, write = resolve(
            package_dict, harvest_object, match_name=self.shared_record_match_name
        )
        if not write:
            # As ckanext-harvest does for an unchanged dataset: the source's
            # previous object stays current.
            return "unchanged"
        # After an update, ckanext-harvest flags every other object of the
        # dataset as not current, including the other sources' ones: restore
        # them so each source keeps its own current object.
        others = (
            [
                obj.id
                for obj in contributors(harvest_object.package_id)
                if obj.harvest_source_id != harvest_object.harvest_source_id
            ]
            if harvest_object.package_id
            else []
        )
        result = super()._create_or_update_package(
            package_dict, harvest_object, *args, **kwargs
        )
        if others:
            model.Session.query(HarvestObject).filter(
                HarvestObject.id.in_(others)
            ).update({"current": True}, synchronize_session=False)
            model.Session.commit()
        return result


def release_spatial_delete(harvester, harvest_object):
    """For spatial ``import_stage`` overrides, before the base import runs.

    True when the object deletes a record other sources still supply: only
    this source's copy was dropped and the base import must not run.
    """
    if (
        harvester._get_object_extra(harvest_object, "status") != "delete"
        or not harvest_object.package_id
    ):
        return False
    context = {
        "model": model,
        "session": model.Session,
        "user": harvester._get_user_name(),
        "ignore_auth": True,
    }
    return release(harvest_object, harvest_object.package_id, context)
