"""Tests for harvesters/canwin.py."""

import json

from ckanext.cioos_harvest.harvesters.canwin import map_canwin_fields


def _canwin_package():
    """A CEOS record as CanWIN's package_search returns it (trimmed)."""
    return {
        "creatorName": [
            {
                "author": "Ehn, Jens",
                "creatorAffiliation": "Centre for Earth Observation Science - University of Manitoba",
                "creatorEmail": "",
                "creatorNameIdentifier": "https://orcid.org/0000-0002-8885-7441",
                "nameIdentifierScheme": "ORCID",
            }
        ],
        "contributors": [
            {
                "contributorName": "Diaz, Aura",
                "affiliation": "Centre for Earth Observation Science - University of Manitoba",
                "contributorType": "Researcher",
                "email": "",
                "nameIdentifier": "",
            }
        ],
        "contributorName": "Ehn, Jens",
        "contributorType": "DataCurator",
        "dataCuratorAffiliation": "",
        "dataCuratorEmail": "Jens.Ehn@umanitoba.ca",
        "startDate": "2026-05-01",
        "endDate": "2026-08-10",
        "status": "Complete",
        "frequency": "Not planned",
        "Date": "2026-12-02",
        "dateType": "Updated",
        "license_id": None,
        "rightsIdentifier": "CC-BY-4.0",
        "groups": [
            {"name": "marine", "title": "Marine"},
            {"name": "subsurface-temperature", "title": "Subsurface Temperature"},
        ],
        "tags": [{"name": "Arctic"}, {"name": "Sea Ice"}],
    }


def test_maps_canwin_fields_to_cioos_schema():
    pkg = _canwin_package()
    map_canwin_fields(pkg)

    ceos = "Centre for Earth Observation Science - University of Manitoba"
    assert pkg["cited-responsible-party"] == [
        {
            "individual-name": "Ehn, Jens",
            "organisation-name": ceos,
            "contact-info_email": "",
            "role": ["author"],
            "individual-uri_authority": "ORCID",
            "individual-uri_code-space": "orcid.org",
            "individual-uri_code": "https://orcid.org/0000-0002-8885-7441",
        },
        {
            "individual-name": "Diaz, Aura",
            "organisation-name": ceos,
            "contact-info_email": "",
            "role": ["contributor"],
        },
    ]
    assert pkg["metadata-point-of-contact"] == [
        {
            "individual-name": "Ehn, Jens",
            "organisation-name": "",
            "contact-info_email": "Jens.Ehn@umanitoba.ca",
            "role": ["pointOfContact"],
        }
    ]
    assert pkg["temporal-extent"] == [{"begin": "2026-05-01", "end": "2026-08-10"}]
    assert pkg["progress"] == "completed"
    assert pkg["frequency-of-update"] == "notPlanned"
    assert pkg["dataset-reference-date"] == [
        {"type": "revision", "value": "2026-12-02"}
    ]
    assert pkg["license_id"] == "CC-BY-4.0"
    assert pkg["eov"] == ["subSurfaceTemperature", "seaIce"]


def test_canwin_without_eov_groups_leaves_eov_unset():
    # The import stage then falls back to keywords, then "other".
    pkg = _canwin_package()
    pkg["groups"] = [{"name": "marine", "title": "Marine"}]
    pkg["tags"] = [{"name": "Arctic"}]
    map_canwin_fields(pkg)

    assert "eov" not in pkg


def test_canwin_mapper_leaves_other_ckan_packages_untouched():
    pkg = {
        "title": "x",
        "status": "ongoing",
        "cited-responsible-party": [{"organisation-name": "Org", "role": ["owner"]}],
    }
    expected = json.loads(json.dumps(pkg))
    map_canwin_fields(pkg)

    assert pkg == expected
