"""Tests for harvesters/eov_keywords.py."""

import json
import os

from ckanext.cioos_harvest.harvesters.eov_keywords import (
    EOV_KEYWORDS,
    eovs_from_keywords,
)

SCHEMA = os.path.join(
    os.path.dirname(__file__),
    *[os.pardir] * 4,
    "cioos-siooc-schema",
    "cioos-siooc_schema.json",
)


def test_maps_bilingual_keywords_to_eovs():
    keywords = {
        "en": ["Oceans", "Sea Surface Temperature", "Dissolved Oxygen", "Fish"],
        "fr": ["Océans", "Température de surface de la mer", "Oxygène dissous"],
    }

    assert eovs_from_keywords(keywords) == [
        "seaSurfaceTemperature",
        "oxygen",
        "fishAbundanceAndDistribution",
    ]


def test_ignores_case_accents_articles_and_splits_paths():
    assert eovs_from_keywords(
        ["La salinité", "ZOSTÈRE", "Seals/Sea Lions/Walruses", "Earth Science > Krill"]
    ) == [
        "subSurfaceSalinity",
        "seagrassCoverAndComposition",
        "marineMammalsAbundanceAndDistribution",
        "zooplanktonBiomassAndDiversity",
    ]


def test_does_not_match_inside_longer_keywords():
    # Real open.canada.ca keywords that a substring match got wrong.
    assert (
        eovs_from_keywords(
            ["Fish farming", "Sea Level Pressure", "Télémétrie acoustique"]
        )
        == []
    )


def test_every_eov_is_a_schema_choice():
    with open(SCHEMA) as f:
        schema = json.load(f)
    eov_field = next(f for f in schema["dataset_fields"] if f["field_name"] == "eov")
    choices = {c["value"] for c in eov_field["choices"]}

    assert set(EOV_KEYWORDS) <= choices
