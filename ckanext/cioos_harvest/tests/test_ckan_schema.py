"""Tests for harvesters/ckan_schema.py."""

import json

from ckanext.cioos_harvest.harvesters.ckan_schema import (
    bbox_from_spatial,
    clean_keywords,
    remote_keywords,
)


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
