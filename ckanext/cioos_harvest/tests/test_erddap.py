"""Tests for the ERDDAP harvester (harvesters/erddap.py).

The golden files work like the DataStream ones (test_datastream.py, whose
helpers they reuse): ``tests/fixtures/erddap/00-xml/<datasetID>.xml`` is an
ISO 19115-2 record from GLOS's ERDDAP, ``01-ckan-package/<datasetID>.json``
the expected package dict. Pass ``--regenerate-fixtures`` to rewrite them.
"""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from ckanext.cioos_harvest.harvesters.eov_keywords import eovs_from_standard_names
from ckanext.cioos_harvest.harvesters.erddap import (
    ERDDAPHarvester,
    cf_standard_names,
    cited_parties,
    content_hash,
    global_attributes,
    restamp,
    stable_content,
)
from ckanext.cioos_harvest.tests.test_datastream import (
    _filter,
    _make_mock_harvest_object,
    _mock_translate,
    _normalise,
)

_FIXTURES_DIR = Path(__file__).parent / "fixtures" / "erddap"
_XML_DIR = _FIXTURES_DIR / "00-xml"
_INFO_DIR = _FIXTURES_DIR / "00-info"
_JSON_DIR = _FIXTURES_DIR / "01-ckan-package"

_RECORD = """<gmi:MI_Metadata xmlns:gmi="http://www.isotc211.org/2005/gmi"
  xmlns:gmd="http://www.isotc211.org/2005/gmd"
  xmlns:gco="http://www.isotc211.org/2005/gco">
  <gmd:dateStamp>
    <gco:Date>{stamp}</gco:Date>
  </gmd:dateStamp>
  <gmd:date><gmd:CI_Date><gmd:date><gco:Date>{stamp}</gco:Date></gmd:date></gmd:CI_Date></gmd:date>
  <gmd:date><gmd:CI_Date><gmd:date><gco:Date>2020-05-01</gco:Date></gmd:date></gmd:CI_Date></gmd:date>
  <gmd:descriptiveKeywords><gmd:MD_Keywords>
    <gmd:keyword><gco:CharacterString>time</gco:CharacterString></gmd:keyword>
    <gmd:keyword><gco:CharacterString>sea_water_temperature</gco:CharacterString></gmd:keyword>
    <gmd:thesaurusName><gmd:CI_Citation><gmd:title>
      <gco:CharacterString>CF Standard Name Table v77</gco:CharacterString>
    </gmd:title></gmd:CI_Citation></gmd:thesaurusName>
  </gmd:MD_Keywords></gmd:descriptiveKeywords>
  <gmd:descriptiveKeywords><gmd:MD_Keywords>
    <gmd:keyword><gco:CharacterString>Water Temperature</gco:CharacterString></gmd:keyword>
  </gmd:MD_Keywords></gmd:descriptiveKeywords>
  <gml:endPosition xmlns:gml="http://www.opengis.net/gml/3.2">{end}</gml:endPosition>
</gmi:MI_Metadata>"""


def _record(stamp="2026-12-11", end="2026-12-11T17:00:00Z"):
    return _RECORD.format(stamp=stamp, end=end)


def test_regenerated_record_is_unchanged():
    assert content_hash(_record("2026-12-11")) == content_hash(_record("2026-12-12"))


def test_other_dates_still_count():
    # the generation date is removed only from gco:Date/DateTime elements,
    # so a temporal extent ending today still changes the record
    assert content_hash(_record(end="2026-12-11T17:00:00Z")) != content_hash(
        _record(end="2026-12-11T18:00:00Z")
    )
    assert "2020-05-01" in stable_content(_record())


def test_restamp_sets_the_datestamp_only():
    restamped = restamp(_record(), "2026-12-11T19:30:00Z")
    assert (
        "<gmd:dateStamp><gco:DateTime>2026-12-11T19:30:00Z</gco:DateTime></gmd:dateStamp>"
        in restamped
    )
    assert restamped.count("<gco:Date>2026-12-11</gco:Date>") == 1


def test_cf_standard_names():
    assert cf_standard_names(_record()) == ["time", "sea_water_temperature"]


def test_eovs_from_standard_names():
    assert eovs_from_standard_names(["time", "sea_water_temperature"]) == [
        "subSurfaceTemperature"
    ]
    # a standard name can belong to several EOVs
    assert eovs_from_standard_names(
        ["sea_water_electrical_conductivity", "sea_water_temperature"]
    ) == ["subSurfaceSalinity", "subSurfaceTemperature"]
    assert eovs_from_standard_names(["air_temperature"]) == []


@pytest.mark.parametrize(
    "url",
    [
        "https://example.org/erddap",
        "https://example.org/erddap/",
        "https://example.org/erddap/index.html",
    ],
)
def test_erddap_url(url):
    assert ERDDAPHarvester.erddap_url(url) == "https://example.org/erddap"


def test_public_datasets():
    session = MagicMock()
    session.get.return_value.text = (
        "datasetID,iso19115\n"
        ",\n"
        "allDatasets,\n"
        "obs_113,https://example.org/erddap/metadata/iso19115/xml/obs_113_iso19115.xml\n"
    )
    datasets = ERDDAPHarvester()._public_datasets(session, "https://example.org/erddap")
    assert datasets == {
        "https://example.org/erddap/metadata/iso19115/xml/obs_113_iso19115.xml": "obs_113"
    }
    assert session.get.call_args.args[0] == (
        "https://example.org/erddap/tabledap/allDatasets.csv"
        '?datasetID,iso19115&accessible="public"'
    )


def test_public_datasets_rejects_other_pages():
    session = MagicMock()
    session.get.return_value.text = "<html>Error</html>"
    with pytest.raises(ValueError):
        ERDDAPHarvester()._public_datasets(session, "https://example.org/erddap")


def test_cited_parties_follow_acdd():
    # GLOS: creator_type "institution" with a person's name; the organisation
    # is creator_institution and the name is not taken as a person
    attributes = global_attributes(
        json.loads((_INFO_DIR / "obs_113.json").read_text("utf-8"))
    )
    assert cited_parties(attributes) == [
        {
            "individual-name": "",
            "organisation-name": "Chicago Park District",
            "contact-info_email": "Margaret.Warren@chicagoparkdistrict.com",
            "contact-info_online-resource": "https://www.chicagoparkdistrict.com/",
            "role": ["originator"],
        },
        {
            "individual-name": "",
            "organisation-name": "Chicago Park District",
            "contact-info_email": "",
            "contact-info_online-resource": "",
            "role": ["contributor"],
        },
        {
            "individual-name": "",
            "organisation-name": "GLOS",
            "contact-info_email": "info@glos.org",
            "contact-info_online-resource": "https://glos.org",
            "role": ["publisher"],
        },
    ]


def test_cited_parties_person_creator():
    # creator_type defaults to "person"
    assert cited_parties({"creator_name": "Jane Doe", "creator_institution": "UQAR"}) == [
        {
            "individual-name": "Jane Doe",
            "organisation-name": "UQAR",
            "contact-info_email": "",
            "contact-info_online-resource": "",
            "role": ["originator"],
        }
    ]
    assert cited_parties({}) == []


def _party(org="", person="", email="", url="", role="contributor"):
    return {
        "individual-name": person,
        "organisation-name": org,
        "contact-info_email": email,
        "contact-info_online-resource": url,
        "role": [role],
    }


def test_cited_parties_reads_every_contributor_field():
    assert cited_parties(
        {
            "contributor_name": "Jane Doe",
            "contributor_type": "Person",
            "contributor_institution": "Hakai Institute",
            "contributor_email": "jane@hakai.org",
            "contributor_url": "https://hakai.org",
            "contributor_role": "principalInvestigator",
        }
    ) == [
        _party(
            "Hakai Institute",
            "Jane Doe",
            "jane@hakai.org",
            "https://hakai.org",
            "principalInvestigator",
        )
    ]


def test_cited_parties_splits_ioos_contributor_lists():
    assert cited_parties(
        {
            "contributor_name": "GLOS, NOAA",
            "contributor_role": "funder, Ocean Observing System Contributor",
            "contributor_url": "https://glos.org, https://noaa.gov",
        }
    ) == [
        _party("GLOS", url="https://glos.org", role="funder"),
        _party("NOAA", url="https://noaa.gov"),
    ]


def test_cited_parties_keeps_names_with_a_comma_whole():
    # one role: the comma is part of the name, not a list
    assert cited_parties(
        {
            "contributor_name": "Ontario Ministry of the Environment, Conservation and Parks",
            "contributor_role": "Ocean Observing System Contributor",
            "creator_name": "Maggie Warren",
            "creator_type": "Institution",
            "creator_institution": "University of Michigan, Michigan State University",
        }
    ) == [
        _party("University of Michigan, Michigan State University", role="originator"),
        _party("Ontario Ministry of the Environment, Conservation and Parks"),
    ]


@pytest.mark.parametrize("name", sorted(p.stem for p in _XML_DIR.glob("*.xml")))
def test_package_dict_matches_expected(request, name, app):
    from ckanext.cioos_harvest.harvesters.erddap import _XML_DECLARATION
    from ckanext.spatial.harvesters.base import ISODocument

    json_path = _JSON_DIR / f"{name}.json"
    xml = _XML_DECLARATION.sub("", (_XML_DIR / f"{name}.xml").read_text("utf-8"))
    iso_values = ISODocument(xml).read_values()

    harvester = ERDDAPHarvester()
    harvester.config = {}
    harvest_object = _make_mock_harvest_object(iso_values["guid"])
    harvest_object.content = xml
    attributes = global_attributes(
        json.loads((_INFO_DIR / f"{name}.json").read_text("utf-8"))
    )
    harvest_object.extras = [
        MagicMock(key="erddap_global_attributes", value=json.dumps(attributes))
    ]
    redis = MagicMock()
    redis.hget.return_value = None
    with (
        patch(
            "ckanext.cioos_harvest.harvesters.iso19115_2.get_connection_redis",
            return_value=redis,
        ),
        patch.object(harvester, "translate_string", side_effect=_mock_translate),
        patch("ckan.model.Package.get", return_value=MagicMock(owner_org=None)),
    ):
        package_dict = harvester.get_package_dict(iso_values, harvest_object)
    result = _filter(_normalise(package_dict))

    if not json_path.exists() or request.config.getoption("--regenerate-fixtures"):
        _JSON_DIR.mkdir(parents=True, exist_ok=True)
        json_path.write_text(
            json.dumps(result, indent=2, sort_keys=True, ensure_ascii=False),
            encoding="utf-8",
        )
        pytest.skip(f"Wrote {json_path.name}: review it and re-run.")

    expected = _filter(json.loads(json_path.read_text(encoding="utf-8")))
    assert result == expected
