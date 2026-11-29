"""The ids are computed by aggregation stages mongomock does not run ($setWindowFields, $regexFind, $out), so these
tests need a real MongoDB: KAHI_TEST_MONGO_URL=mongodb://localhost:27017 pytest tests/test_sources_persistent_id.py
Each test uses its own database and drops it, so they never write to kahi; without the variable they are skipped."""

import os
import uuid

import pytest
from bson import ObjectId

from kahi_impactu_postcalculations.sources_persistent_id import (
    CHANGED_IDS,
    count_source_persistent_ids,
    set_source_persistent_ids,
)

MONGODB_URL = os.environ.get("KAHI_TEST_MONGO_URL")
pytestmark = pytest.mark.skipif(not MONGODB_URL, reason="needs KAHI_TEST_MONGO_URL")


@pytest.fixture
def db():
    from pymongo import MongoClient

    client = MongoClient(MONGODB_URL)
    name = f"test_sources_persistent_id_{uuid.uuid4().hex[:8]}"
    yield client[name]
    client.drop_database(name)
    client.close()


def source(*ids, _id=None, **fields):
    """A source with (source, id) pairs as external_ids; an ObjectId, as kahi inserts it, unless _id is given."""
    return {"_id": _id or ObjectId(), "external_ids": [{"source": s, "id": i} for s, i in ids], **fields}


def ids_by_name(db):
    return {doc["names"]: doc["_id"] for doc in db.sources.find()}


def source_ids_of_works(db):
    return {work["_id"]: work["source"]["id"] for work in db.works.find()}


def test_each_source_gets_the_first_id_of_the_priority(db):
    nothing = source(names="nothing")
    db.sources.insert_many([
        source(("openalex", "https://openalex.org/S1"), ("issn", "2222-2222"), ("issn_l", "1234-5678"), names="issn_l"),
        source(("pissn", "2027-1182"), ("eissn", "2027-1174"), ("openalex", "https://openalex.org/S2"), names="issn"),
        source(("issn_l", "2698675x"), names="issn_l without hyphen"),
        source(("issn", "ISSN-L: 2992-7862"), names="issn with label"),
        source(("issn", "0000-0000"), ("openalex", "https://openalex.org/S9"), ("openalex", "https://openalex.org/S10"),
               names="placeholder issn"),
        source(("scienti", "139355"), ("scimago", "21100948932"), names="scimago"),
        source(("publindex", "64"), ("scienti", "139"), names="scienti"),
        source(("dspace", "dspace_agrosavia"), ("ror", "https://ror.org/03d0jkp23"), names="dspace"),
        nothing,
    ])

    set_source_persistent_ids(db)

    assert ids_by_name(db) == {
        "issn_l": "1234-5678",
        "issn": "2027-1174",
        "issn_l without hyphen": "2698-675X",
        "issn with label": "2992-7862",
        "placeholder issn": "S10",
        "scimago": "21100948932",
        "scienti": "139",
        "dspace": "dspace_agrosavia",
        "nothing": str(nothing["_id"]),
    }


def test_a_shared_id_gets_a_suffix_also_between_types(db):
    db.sources.insert_many([
        source(("issn_l", "1111-1111"), names="its issn_l"),
        source(("issn", "1111-1111"), names="its issn"),
        source(("scienti", "148"), names="scienti 148"),
        source(("publindex", "148"), names="publindex 148"),
    ])

    counts = set_source_persistent_ids(db)

    # A source missing an id of the priority sorts first.
    assert ids_by_name(db) == {
        "its issn": "1111-1111-000",
        "its issn_l": "1111-1111-001",
        "publindex 148": "148-000",
        "scienti 148": "148-001",
    }
    assert counts == {
        "issn_l": {"sources": 1, "with_suffix": 1},
        "issn": {"sources": 1, "with_suffix": 1},
        "scienti": {"sources": 1, "with_suffix": 1},
        "publindex": {"sources": 1, "with_suffix": 1},
    }


def test_works_point_to_the_new_id_and_keep_the_copy_of_the_source(db):
    journal = source(("issn_l", "1234-5678"), names="journal", publisher={"name": "P"})
    db.sources.insert_one(journal)
    db.works.insert_many([
        {"_id": "w1", "source": {"id": journal["_id"], "name": "Journal", "apc": {"charges": 10}}},
        {"_id": "w2", "source": {"id": ""}},
        {"_id": "w3", "titles": []},
        {"_id": "w4", "source": {"id": ObjectId(), "name": "missing source"}},
    ])

    set_source_persistent_ids(db)

    works = {work["_id"]: work for work in db.works.find()}
    assert works["w1"]["source"] == {"id": "1234-5678", "name": "Journal", "apc": {"charges": 10}}
    assert works["w2"]["source"] == {"id": ""}
    assert "source" not in works["w3"]
    assert isinstance(works["w4"]["source"]["id"], ObjectId)
    assert db.sources.find_one() == {**journal, "_id": "1234-5678"}
    assert CHANGED_IDS not in db.list_collection_names()


def test_a_release_from_the_backup_remaps_the_ids_that_changed(db):
    joined = source(("issn", "1111-1111"), names="new, shares the issn_l of an old one")
    db.sources.insert_many([
        source(("issn_l", "1111-1111"), _id="1111-1111", names="old, now shared"),
        source(("openalex", "https://openalex.org/S5"), _id="S5", names="old, unchanged"),
        source(("openalex", "https://openalex.org/S7"), ("issn_l", "2222-2222"), _id="S7",
               names="old, gained an issn_l"),
        joined,
    ])
    db.works.insert_many([
        {"_id": "w_shared", "source": {"id": "1111-1111"}},
        {"_id": "w_unchanged", "source": {"id": "S5"}},
        {"_id": "w_gained", "source": {"id": "S7"}},
        {"_id": "w_new", "source": {"id": joined["_id"]}},
    ])

    set_source_persistent_ids(db)

    assert ids_by_name(db) == {
        "old, now shared": "1111-1111-001",
        "old, unchanged": "S5",
        "old, gained an issn_l": "2222-2222",
        "new, shares the issn_l of an old one": "1111-1111-000",
    }
    assert source_ids_of_works(db) == {
        "w_shared": "1111-1111-001",
        "w_unchanged": "S5",
        "w_gained": "2222-2222",
        "w_new": "1111-1111-000",
    }


def test_works_follow_two_sources_that_swap_ids(db):
    # The previous release ordered them the other way round; now the one without issn_l sorts first.
    db.sources.insert_many([
        source(("issn_l", "3333-3333"), _id="3333-3333-000", names="its issn_l"),
        source(("issn", "3333-3333"), _id="3333-3333-001", names="its issn"),
    ])
    # $merge writes in batches of up to 16 MB. Over 16 MB of works per source (long _ids), the remap of one source runs
    # after works moved by the other were written; below it every write lands at the end and the swap passes by chance.
    works, padding = 20000, "x" * 1000
    db.works.insert_many(
        [{"_id": f"issn_l{i}{padding}", "source": {"id": "3333-3333-000"}} for i in range(works)]
        + [{"_id": f"issn{i}{padding}", "source": {"id": "3333-3333-001"}} for i in range(works)]
    )

    set_source_persistent_ids(db)

    assert ids_by_name(db) == {"its issn_l": "3333-3333-001", "its issn": "3333-3333-000"}
    moved = {work["_id"].split("x")[0]: work["source"]["id"] for work in db.works.find()}
    assert {moved[f"issn_l{i}"] for i in range(works)} == {"3333-3333-001"}
    assert {moved[f"issn{i}"] for i in range(works)} == {"3333-3333-000"}


@pytest.mark.parametrize("sources_replaced", [False, True], ids=["while-marking-works", "after-replacing-sources"])
def test_a_rerun_finishes_an_interrupted_run(db, sources_replaced):
    journal = source(("openalex", "https://openalex.org/S4210177160"), names="journal")
    if sources_replaced:
        journal["_id"] = "S4210177160"
    db.sources.insert_one(journal)
    db.works.insert_many([
        {"_id": "w_marked", "source": {"id": {"pending": "S4210177160"}, "name": "Journal"}},
        {"_id": "w_left", "source": {"id": journal["_id"], "name": "Journal"}},
    ])

    counts = set_source_persistent_ids(db)

    assert [work["source"] for work in db.works.find()] == [{"id": "S4210177160", "name": "Journal"}] * 2
    assert ids_by_name(db) == {"journal": "S4210177160"}
    assert counts == count_source_persistent_ids(db) == {"openalex": {"sources": 1, "with_suffix": 0}}
    assert CHANGED_IDS not in db.list_collection_names()
