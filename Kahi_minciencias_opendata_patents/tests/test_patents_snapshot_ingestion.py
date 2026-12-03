import copy
import importlib

import mongomock
import pytest


plugin_module = importlib.import_module(
    "kahi_minciencias_opendata_patents.Kahi_minciencias_opendata_patents"
)
Plugin = plugin_module.Kahi_minciencias_opendata_patents
legacy_module = importlib.import_module("kahi_minciencias_opendata_patents.legacy")
ENTITIES = ("works", "projects", "patents", "events", "persons", "affiliations")


def patent_snapshot(identifier="patent-1", group_code="COL0000001"):
    return {
        "_id": identifier,
        "titles": [{"title": "Patente fuente", "lang": "es", "source": "scienti"}],
        "updated": [{"source": "scienti", "time": 1}],
        "types": [{"provenance": "scienti", "source": "impactu", "type": "Patente"}],
        "external_ids": [{
            "provenance": "scienti", "source": "scienti",
            "id": {"source_kind": "cvlac", "source_id": "0000000001"},
        }],
        "external_urls": [], "author_count": 2,
        "authors": [{
            "id": "0000000001", "full_name": "Nombre fuente",
            "affiliations": [{"group_code": group_code}],
        }, {"id": "", "full_name": "Autor sin ID", "affiliations": []}],
        "ranking": [],
        "groups": [{"id": group_code, "name": "Grupo fuente"}],
        "source_metadata": {"large": "evidence"},
    }


def config(**changes):
    source = {
        "database_url": "mongodb://source", "database_name": "dam",
        "release_name": "release_six", "batch_size": 10, "verbose": 0,
    }
    source.update(changes)
    return {
        "database_url": "mongodb://target", "database_name": "kahi",
        "minciencias_opendata_patents": source,
    }


def prepare(monkeypatch, patents=None, entity_count=6):
    patents = patents or [patent_snapshot()]
    clients = {
        "mongodb://target": mongomock.MongoClient(),
        "mongodb://source": mongomock.MongoClient(),
    }
    monkeypatch.setattr(plugin_module, "MongoClient", lambda uri: clients[uri])
    target = clients["mongodb://target"].kahi
    source = clients["mongodb://source"].dam
    target.person.insert_one({
        "_id": "person-canonical", "full_name": "Nombre canónico",
        "external_ids": [{
            "provenance": "minciencias", "source": "scienti",
            "id": {"COD_RH": "0000000001"},
        }],
        "affiliations": [{
            "id": "group-canonical", "name": "Grupo canónico",
            "types": [{"source": "minciencias", "type": "group"}],
            "start_date": 1, "end_date": -1, "position": "Investigador",
        }],
    })
    target.affiliations.insert_one({
        "_id": "group-canonical",
        "names": [{"lang": "es", "name": "Grupo canónico"}],
        "types": [{"source": "minciencias", "type": "group"}],
        "external_ids": [{"source": "minciencias", "id": "COL0000001"}],
    })
    source.patents_final.insert_many(copy.deepcopy(patents))
    collections = {entity: "final_{}".format(entity) for entity in ENTITIES}
    collections["patents"] = "patents_final"
    runs = {entity: "run_{}".format(entity) for entity in ENTITIES}
    source.scienti_final_release_publications.insert_one({
        "_id": "release_six", "status": "published", "entity_count": entity_count,
        "audit": "release_six_audit", "collections": collections,
        "materialization_runs": runs,
    })
    source.scienti_final_release_audits.insert_one({
        "_id": "release_six_audit", "release_name": "release_six",
        "status": "passed", "critical_anomalies": 0,
        "collections": collections, "materialization_runs": runs,
        "evidence": {"patents": {
            "collection": "patents_final", "documents": len(patents),
            "materialization_run": "run_patents",
        }},
    })
    return target, source


def test_imports_snapshot_resolves_references_and_is_idempotent(monkeypatch):
    target, source = prepare(monkeypatch)
    indexes = source.patents_final.index_information()
    people_before = list(target.person.find())

    summary = Plugin(config()).run()
    repeated = Plugin(config()).run()

    patent = target.patents.find_one({"_id": "patent-1"})
    assert summary["inserted"] == 1
    assert repeated == summary
    assert patent["authors"][0]["id"] == "person-canonical"
    assert patent["authors"][1]["id"] == ""
    assert patent["authors"][0]["affiliations"][0]["id"] == "group-canonical"
    assert patent["groups"] == [{"id": "group-canonical", "name": "Grupo canónico"}]
    assert "source_metadata" not in patent
    assert set(patent) == {"_id"} | set(Plugin.empty_patent(None))
    assert patent["abstracts"] == [] and patent["topics"] == []
    assert patent["primary_topic"] == {}
    assert list(target.person.find()) == people_before
    assert source.patents_final.index_information() == indexes


def test_merge_preserves_existing_values_and_adds_scienti_metadata(monkeypatch):
    target, _ = prepare(monkeypatch)
    existing = patent_snapshot()
    existing.pop("source_metadata")
    existing["titles"] = [{"title": "Patente previa", "lang": "es", "source": "otro"}]
    existing["authors"] = []
    existing["groups"] = []
    existing["author_count"] = 0
    target.patents.insert_one(existing)

    Plugin(config()).run()
    patent = target.patents.find_one({"_id": "patent-1"})

    assert {item["source"] for item in patent["titles"]} == {"otro", "scienti"}
    assert patent["authors"][0]["id"] == "person-canonical"


def test_reimport_keeps_lens_abstracts_and_topics(monkeypatch):
    target, _ = prepare(monkeypatch)
    Plugin(config()).run()
    abstract = {"abstract": {"a": [0]}, "lang": "es", "source": "lens",
                "provenance": "lens"}
    topic = {"id": "T1", "display_name": "Topic"}
    target.patents.update_one({"_id": "patent-1"}, {"$set": {
        "abstracts": [abstract], "primary_topic": topic, "topics": [topic]}})
    target.minciencias_opendata_patents_runs.delete_many({})

    Plugin(config()).run()
    patent = target.patents.find_one({"_id": "patent-1"})

    assert patent["abstracts"] == [abstract]
    assert patent["primary_topic"] == topic and patent["topics"] == [topic]


def test_checkpoint_resumes_after_missing_group_is_added(monkeypatch):
    patents = [
        patent_snapshot("patent-1"),
        patent_snapshot("patent-2", "COL0000002"),
    ]
    target, _ = prepare(monkeypatch, patents=patents)

    with pytest.raises(RuntimeError, match="unresolved patent groups"):
        Plugin(config(batch_size=1)).run()
    assert target.minciencias_opendata_patents_runs.find_one()["last_id"] == "patent-1"
    assert target.patents.count_documents({}) == 1

    target.affiliations.insert_one({
        "_id": "group-2", "names": [{"lang": "es", "name": "Grupo dos"}],
        "types": [{"source": "minciencias", "type": "group"}],
        "external_ids": [{"source": "minciencias", "id": "COL0000002"}],
    })
    summary = Plugin(config(batch_size=1)).run()
    assert summary["processed"] == 2
    assert target.patents.count_documents({}) == 2


def test_rejects_legacy_options_current_and_four_entity_release(monkeypatch):
    prepare(monkeypatch)
    with pytest.raises(ValueError, match="legacy patent options"):
        Plugin(config(num_jobs=4))
    with pytest.raises(ValueError, match="explicit immutable release_name"):
        Plugin(config(release_name="current"))

    prepare(monkeypatch, entity_count=4)
    with pytest.raises(RuntimeError, match="six-entity patent snapshot"):
        Plugin(config())


def test_explicit_legacy_mode_uses_gruplac_production(monkeypatch):
    captured = {}

    class DummyLegacy:
        def __init__(self, value):
            captured.update(value["minciencias_opendata_patents"])

        def run(self):
            return "legacy"

    monkeypatch.setattr(legacy_module, "Kahi_minciencias_opendata_patents", DummyLegacy)
    assert Plugin(config(source_mode="legacy")).run() == "legacy"
    assert captured["collection_name"] == "gruplac_production_data"


def v2_patent_snapshot():
    patent = patent_snapshot()
    patent["authors"][0]["affiliations"].append({"name": "UNIVERSIDAD INDUSTRIAL DE SANTANDER"})
    patent["applicants"] = [
        {"name": "Universidad Industrial de Santander - Ecopetrol S.A",
         "source": "minciencias", "provenance": "cvlac"},
        {"name": "Bouygues Telecom", "source": "minciencias", "provenance": "cvlac"},
        {"name": "Nombre fuente", "source": "minciencias", "provenance": "cvlac",
         "type": "person"},
    ]
    patent["date_filed"], patent["year_filed"] = 1413867600, 2014
    patent["jurisdiction"] = "CO"
    patent["external_ids"].append({
        "provenance": "minciencias", "source": "registration_number",
        "id": "13-095397-00000-0000",
    })
    return patent


def add_institutions(target):
    target.affiliations.insert_many([{
        "_id": "00xc1d948",
        "names": [{"lang": "es", "name": "Universidad Industrial de Santander"}],
        "types": [{"source": "ror", "type": "education"}],
        "addresses": [{"country_code": "CO", "city": "Bucaramanga"}],
    }, {
        "_id": "05gsrh908", "names": [{"lang": "en", "name": "Ecopetrol (Colombia)"}],
        "types": [{"source": "ror", "type": "company"}],
        "addresses": [{"country_code": "CO", "city": "Bogotá"}],
    }])


def test_v2_snapshot_resolves_applicants_and_declared_institution(monkeypatch):
    target, _ = prepare(monkeypatch, patents=[v2_patent_snapshot()])
    add_institutions(target)

    Plugin(config()).run()
    patent = target.patents.find_one({"_id": "patent-1"})

    assert [(item["id"], item["name"], item["provenance"]) for item in patent["applicants"]] == [
        ("00xc1d948", "Universidad Industrial de Santander", "cvlac"),
        ("05gsrh908", "Ecopetrol (Colombia)", "cvlac"),
        (None, "Bouygues Telecom", "cvlac"),
        (None, "Nombre fuente", "cvlac"),
    ]
    assert patent["applicants"][0]["types"] == [{"source": "ror", "type": "education"}]
    assert patent["applicants"][3]["types"] == [{"source": "minciencias", "type": "person"}]
    assert (patent["date_filed"], patent["year_filed"], patent["jurisdiction"]) == (
        1413867600, 2014, "CO"
    )
    assert {"provenance": "minciencias", "source": "registration_number",
            "id": "13-095397-00000-0000"} in patent["external_ids"]
    assert [item["id"] for item in patent["authors"][0]["affiliations"]] == [
        "group-canonical", "00xc1d948"
    ]
    assert set(patent) == {"_id"} | set(Plugin.empty_patent(None))


def test_v1_snapshot_gets_empty_contract_fields(monkeypatch):
    target, _ = prepare(monkeypatch)
    Plugin(config()).run()
    patent = target.patents.find_one({"_id": "patent-1"})
    assert patent["applicants"] == []
    assert patent["date_filed"] is None and patent["jurisdiction"] is None


def test_reimport_keeps_existing_dates_and_adds_applicants(monkeypatch):
    target, _ = prepare(monkeypatch, patents=[v2_patent_snapshot()])
    add_institutions(target)
    Plugin(config()).run()
    lens_applicant = {"id": "lens-only", "name": "Otra", "types": [], "source": "lens",
                      "provenance": "lens"}
    target.patents.update_one({"_id": "patent-1"}, {
        "$set": {"date_filed": 1365742800, "year_filed": 2013},
        "$push": {"applicants": lens_applicant},
    })
    target.minciencias_opendata_patents_runs.delete_many({})

    Plugin(config()).run()
    patent = target.patents.find_one({"_id": "patent-1"})

    assert (patent["date_filed"], patent["year_filed"]) == (1365742800, 2013)
    assert lens_applicant in patent["applicants"]
    assert len(patent["applicants"]) == 5
