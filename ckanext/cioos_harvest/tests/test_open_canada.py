"""Tests for harvesters/open_canada.py."""

import json

from ckanext.cioos_harvest.harvesters.open_canada import map_open_canada_fields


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
