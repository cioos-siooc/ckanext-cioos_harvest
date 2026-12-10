"""Tests for harvesters/ckan_schema.py."""

import json

from ckanext.cioos_harvest.harvesters.ckan_schema import (
    bbox_from_spatial,
    clean_keywords,
    map_canwin_fields,
    map_open_canada_fields,
    remote_keywords,
)


def _open_canada_package():
    """A DFO record as open.canada.ca's package_search returns it (trimmed)."""
    return {
        "distributor": json.dumps(
            {
                "en": {
                    "organization_name": "Government of Canada; Fisheries and Oceans Canada",
                    "electronic_mail_address": "DataServicesDonnees@dfo-mpo.gc.ca",
                },
                "fr": {
                    "organization_name": "Gouvernement du Canada; Pêches et Océans Canada",
                    "electronic_mail_address": "DataServicesDonnees@dfo-mpo.gc.ca",
                },
            }
        ),
        "contact_information": json.dumps(
            {
                "en": {
                    "organization_name": "Government of Canada; Fisheries and Oceans Canada; CESD",
                    "electronic_mail_address": "someone@dfo-mpo.gc.ca",
                },
            }
        ),
        "creator": "Ryan Stanley",
        "responsible_role": "pointOfContact; contact",
        "metadata_contact": {
            "en": "Government of Canada; Fisheries and Oceans Canada; CESD",
            "fr": "Gouvernement du Canada; Pêches et Océans Canada; DSEC",
        },
        "time_period_coverage_start": "2022-06-28 00:00:00",
        "time_period_coverage_end": "2023-06-01 00:00:00",
        "status": "ongoing",
        "frequency": "P1Y",
        "date_published": "2024-01-01 00:00:00",
    }


def test_maps_open_canada_fields_to_cioos_schema():
    pkg = _open_canada_package()
    map_open_canada_fields(pkg)

    assert pkg["distributor"] == [
        {
            "organisation-name": "Government of Canada; Fisheries and Oceans Canada",
            "contact-info_email": "DataServicesDonnees@dfo-mpo.gc.ca",
            "role": ["distributor"],
        }
    ]
    assert pkg["cited-responsible-party"] == [
        {
            "organisation-name": "Government of Canada; Fisheries and Oceans Canada; CESD",
            "contact-info_email": "someone@dfo-mpo.gc.ca",
            "role": ["pointOfContact"],
            "individual-name": "Ryan Stanley",
        }
    ]
    assert pkg["metadata-point-of-contact"] == [
        {
            "organisation-name": "Government of Canada; Fisheries and Oceans Canada; CESD",
            "role": ["pointOfContact"],
        }
    ]
    assert pkg["temporal-extent"] == [{"begin": "2022-06-28", "end": "2023-06-01"}]
    assert pkg["progress"] == "onGoing"
    assert pkg["frequency-of-update"] == "annually"
    assert pkg["dataset-reference-date"] == [
        {"type": "publication", "value": "2024-01-01"}
    ]


def test_unknown_role_falls_back_to_point_of_contact():
    pkg = _open_canada_package()
    pkg["responsible_role"] = None
    map_open_canada_fields(pkg)

    assert pkg["cited-responsible-party"][0]["role"] == ["pointOfContact"]


def test_empty_open_canada_distributor_is_dropped():
    # A JSON-string distributor can never validate against the CIOOS
    # repeating field, so it must not reach package_create as a string.
    pkg = {"distributor": ""}
    map_open_canada_fields(pkg)

    assert pkg["distributor"] == []


def test_leaves_other_ckan_packages_untouched():
    pkg = {
        "title": "x",
        "progress": "completed",
        "cited-responsible-party": [{"organisation-name": "Org", "role": ["owner"]}],
    }
    expected = json.loads(json.dumps(pkg))
    map_open_canada_fields(pkg)

    assert pkg == expected


def test_clean_keywords_makes_open_canada_tags_valid():
    assert clean_keywords(
        {
            "en": [
                "Freshwaters > Great Lakes",
                "urn:lsid:marinespecies.org:taxname:137115",
                "Budget 2026\u20112027",
                "Freshwaters / Great Lakes",
                ">",
            ],
            "fr": ["Océan"],
        }
    ) == {
        "en": [
            "Freshwaters Great Lakes",
            "urn -lsid -marinespecies.org -taxname -137115",
            "Budget 2026-2027",
        ],
        "fr": ["Océan"],
    }


def test_bbox_from_open_canada_polygon_string():
    spatial = json.dumps(
        {
            "type": "Polygon",
            "coordinates": [
                [[-140.37, 48.11], [-122.22, 48.11], [-122.22, 54.48], [-140.37, 48.11]]
            ],
        }
    )

    assert bbox_from_spatial(spatial) == {
        "bbox-west-long": "-140.37",
        "bbox-east-long": "-122.22",
        "bbox-south-lat": "48.11",
        "bbox-north-lat": "54.48",
    }


def test_bbox_from_point_and_multipolygon():
    assert bbox_from_spatial({"type": "Point", "coordinates": [-63.5, 44.6]}) == {
        "bbox-west-long": "-63.5",
        "bbox-east-long": "-63.5",
        "bbox-south-lat": "44.6",
        "bbox-north-lat": "44.6",
    }
    multi = {
        "type": "MultiPolygon",
        "coordinates": [
            [[[-70, 40], [-60, 40], [-60, 45], [-70, 40]]],
            [[[-130, 50], [-125, 50], [-125, 55], [-130, 50]]],
        ],
    }
    assert bbox_from_spatial(multi)["bbox-west-long"] == "-130"
    assert bbox_from_spatial(multi)["bbox-north-lat"] == "55"


def test_bbox_from_missing_or_bad_spatial_is_empty():
    assert bbox_from_spatial(None) == {}
    assert bbox_from_spatial("") == {}
    assert bbox_from_spatial("not json") == {}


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
    pkg = _open_canada_package()
    expected = json.loads(json.dumps(pkg))
    map_canwin_fields(pkg)

    assert pkg == expected


def test_remote_keywords_splits_a_comma_separated_string():
    # CanWIN's legacy "keywords" extra, lifted into the fluent field.
    pkg = {"keywords": "Sea ice, Hudson Bay,", "tags": [{"name": "ignored"}]}

    assert remote_keywords(pkg) == {
        "en": ["Sea ice", "Hudson Bay"],
        "fr": ["Sea ice", "Hudson Bay"],
    }


def test_remote_keywords_keeps_a_fluent_dict_or_its_json():
    keywords = {"en": ["ocean"], "fr": ["océan"]}

    assert remote_keywords({"keywords": keywords}) == keywords
    assert remote_keywords({"keywords": json.dumps(keywords)}) == keywords


def test_remote_keywords_falls_back_to_tags():
    pkg = {"keywords": None, "tags": [{"name": "Arctic"}, {"display_name": "Ice"}]}

    assert remote_keywords(pkg) == {"en": ["Arctic", "Ice"], "fr": ["Arctic", "Ice"]}
