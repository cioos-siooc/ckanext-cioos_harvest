"""Map CanWIN (canwin-datahub.ad.umanitoba.ca) records onto the CIOOS schema.

CanWIN, home of the University of Manitoba's CEOS data, runs CKAN with a
DataCite-style scheming schema. Used by the ckan_schema harvester
(``ckan_schema.py``).
"""

from ckanext.cioos_harvest.harvesters.eov_keywords import eovs_from_keywords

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
