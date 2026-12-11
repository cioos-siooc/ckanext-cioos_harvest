"""Tests for harvesters/shared_records.py (database lookups are stubbed)."""

import json
from datetime import datetime
from types import SimpleNamespace

import pytest

from ckanext.cioos_harvest.harvesters import shared_records
from ckanext.cioos_harvest.harvesters.base import deduplicate_catalogue_entries

SITE = {"name": "This site", "description": None, "url": "https://this.site"}


def make_source(id_, url, created, priority=None, title=None):
    config = {} if priority is None else {"priority": priority}
    return SimpleNamespace(
        id=id_,
        url=url,
        title=title or id_,
        config=json.dumps(config),
        created=datetime(created, 1, 1),
    )


def make_object(source, content="<xml/>", package_id=None):
    return SimpleNamespace(
        id="ho-" + source.id,
        guid="record-1",
        source=source,
        harvest_source_id=source.id,
        content=content,
        package_id=package_id,
        current=True,
        add=lambda: None,
    )


def ckan_content(*catalogue_urls):
    return json.dumps(
        {"included_in_data_catalogue": [{"url": u} for u in catalogue_urls]}
    )


@pytest.fixture
def stub(monkeypatch):
    """Stub the site entry, the existing dataset and its contributors."""
    monkeypatch.setattr(shared_records, "make_site_catalogue_entry", lambda: dict(SITE))
    state = SimpleNamespace(package=None, contributors=[], shown=None, calls=[])
    monkeypatch.setattr(
        shared_records,
        "find_existing_package",
        lambda package_dict, ho, match_name=True: state.package,
    )
    monkeypatch.setattr(shared_records, "contributors", lambda pid: state.contributors)

    def get_action(name):
        def action(context, data_dict):
            state.calls.append((name, data_dict))
            return json.loads(json.dumps(state.shown)) if name == "package_show" else {}

        return action

    monkeypatch.setattr(shared_records.toolkit, "get_action", get_action)
    return state


# --- origin and rank -------------------------------------------------------


def test_a_metadata_document_is_the_origin():
    assert shared_records.is_origin(
        make_object(make_source("waf", "https://waf", 2020))
    )


def test_a_ckan_copy_is_the_origin_when_only_its_own_catalogue_is_listed():
    source = make_source("ckan", "https://remote.ca/", 2020)
    assert shared_records.is_origin(
        make_object(source, ckan_content("http://remote.ca"))
    )
    assert shared_records.is_origin(make_object(source, ckan_content()))


def test_a_ckan_copy_relayed_from_elsewhere_is_not_the_origin():
    source = make_source("ckan", "https://remote.ca", 2020)
    content = ckan_content("https://remote.ca", "https://origin.ca")
    assert not shared_records.is_origin(make_object(source, content))


def test_priority_beats_origin_and_origin_beats_relay():
    relay = make_object(
        make_source("relay", "https://relay", 2010), ckan_content("https://elsewhere")
    )
    origin = make_object(make_source("origin", "https://origin", 2024))
    preferred = make_object(
        make_source("pref", "https://pref", 2024, priority=5),
        ckan_content("https://elsewhere"),
    )
    assert max([relay, origin], key=shared_records.rank) is origin
    assert max([relay, origin, preferred], key=shared_records.rank) is preferred


def test_a_tie_goes_to_the_older_source():
    old = make_object(make_source("old", "https://a", 2015))
    new = make_object(make_source("new", "https://b", 2023))
    assert max([new, old], key=shared_records.rank) is old


def test_a_priority_that_is_not_an_integer_counts_as_zero():
    assert (
        shared_records.source_priority(make_source("s", "u", 2020, priority="x")) == 0
    )


# --- catalogue list --------------------------------------------------------


def test_deduplicate_keeps_first_seen_order_and_latest_values():
    entries = [{"url": "a", "name": "1"}, {"url": "b"}, {"url": "a", "name": "2"}]
    assert deduplicate_catalogue_entries(entries) == [
        {"url": "a", "name": "2"},
        {"url": "b"},
    ]


def test_merge_lists_other_sources_and_ends_with_this_site(stub):
    other = make_source("other", "https://other.ca/", 2020, title="Other")
    merged = shared_records.merge_catalogues(
        [{"url": "https://origin.ca"}, dict(SITE)], [other]
    )
    assert [c["url"] for c in merged] == [
        "https://origin.ca",
        "https://other.ca",
        SITE["url"],
    ]
    assert merged[1]["name"] == "Other"


# --- resolve ----------------------------------------------------------------


def test_a_record_no_other_source_supplies_is_unchanged(stub):
    ho = make_object(make_source("waf", "https://waf", 2020))
    package_dict = {"name": "rec"}
    assert shared_records.resolve(package_dict, ho) == (package_dict, True)

    stub.package = SimpleNamespace(id="pkg", name="rec")
    stub.contributors = [ho]
    assert shared_records.resolve(package_dict, ho) == (package_dict, True)
    assert ho.package_id is None


def test_the_primary_writes_its_metadata_onto_the_shared_dataset(stub):
    relay = make_object(
        make_source("relay", "https://relay.ca", 2010, title="Relay"),
        ckan_content("https://relay.ca", "https://origin.ca"),
        package_id="pkg",
    )
    origin = make_object(make_source("waf", "https://origin.ca/waf", 2024))
    stub.package = SimpleNamespace(id="pkg", name="existing-name")
    stub.contributors = [relay]

    result, write = shared_records.resolve(
        {
            "id": "own-id",
            "name": "own-name",
            "title": "Origin title",
            "included_in_data_catalogue": [dict(SITE)],
        },
        origin,
    )

    assert write
    assert origin.package_id == "pkg"
    assert (result["id"], result["name"], result["title"]) == (
        "pkg",
        "existing-name",
        "Origin title",
    )
    assert [c["url"] for c in result["included_in_data_catalogue"]] == [
        "https://relay.ca",
        SITE["url"],
    ]


def test_a_secondary_source_only_adds_its_catalogue(stub):
    origin = make_object(
        make_source("waf", "https://origin.ca/waf", 2024), package_id="pkg"
    )
    relay = make_object(
        make_source("relay", "https://relay.ca", 2010, title="Relay"),
        ckan_content("https://relay.ca", "https://origin.ca"),
    )
    stub.package = SimpleNamespace(id="pkg", name="existing-name")
    stub.contributors = [origin]
    stub.shown = {
        "id": "pkg",
        "title": "Origin title",
        "metadata_modified": "2026-01-01T00:00:00",
        "included_in_data_catalogue": [dict(SITE)],
    }

    result, write = shared_records.resolve({"id": "pkg", "title": "Relay title"}, relay)

    assert write
    assert relay.package_id == "pkg"
    assert result["title"] == "Origin title"
    assert "metadata_modified" not in result
    assert [c["url"] for c in result["included_in_data_catalogue"]] == [
        "https://relay.ca",
        SITE["url"],
    ]


def test_a_secondary_source_already_listed_writes_nothing(stub):
    origin = make_object(
        make_source("waf", "https://origin.ca/waf", 2024), package_id="pkg"
    )
    relay = make_object(
        make_source("relay", "https://relay.ca", 2010, title="Relay"),
        ckan_content("https://relay.ca", "https://origin.ca"),
    )
    stub.package = SimpleNamespace(id="pkg", name="existing-name")
    stub.contributors = [origin, relay]
    stub.shown = {
        "id": "pkg",
        "included_in_data_catalogue": [
            {
                "name": "Relay",
                "url": "https://relay.ca",
            },  # scheming drops a None description
            dict(SITE),
        ],
    }

    _, write = shared_records.resolve({"id": "pkg"}, relay)

    assert not write


# --- release ---------------------------------------------------------------


def test_release_leaves_the_last_contributor_to_the_normal_delete(stub):
    ho = make_object(make_source("relay", "https://relay.ca", 2010), package_id="pkg")
    stub.contributors = [ho]
    assert shared_records.release(ho, "pkg", {}) is False
    assert stub.calls == []


def test_release_drops_only_the_leaving_sources_catalogue(stub, monkeypatch):
    origin = make_object(
        make_source("waf", "https://origin.ca/waf", 2024), package_id="pkg"
    )
    relay = make_object(
        make_source("relay", "https://relay.ca", 2010), package_id="pkg"
    )
    stub.contributors = [origin, relay]
    stub.shown = {
        "id": "pkg",
        "included_in_data_catalogue": [{"url": "https://relay.ca"}, dict(SITE)],
    }
    query = SimpleNamespace(filter=lambda *a: query, update=lambda *a, **k: 1)
    monkeypatch.setattr(
        shared_records.model, "Session", SimpleNamespace(query=lambda *a: query)
    )

    assert shared_records.release(relay, "pkg", {}) is True
    assert relay.current is False
    assert stub.calls[-1] == (
        "package_patch",
        {"id": "pkg", "included_in_data_catalogue": [dict(SITE)]},
    )
