"""Map Open Government Canada (open.canada.ca) records onto the CIOOS schema.

Used by the ckan_schema harvester (``ckan_schema.py``).
"""

from ckan.lib.helpers import json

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
