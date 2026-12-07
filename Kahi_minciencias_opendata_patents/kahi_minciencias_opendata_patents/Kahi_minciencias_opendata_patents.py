"""Import the audited ScienTI patents snapshot into Kahi."""

from copy import deepcopy
from difflib import SequenceMatcher
import re
from time import time
from unicodedata import normalize as unicode_normalize

from kahi.KahiBase import KahiBase
from kahi_impactu_utils.AffiliationNames import (
    AffiliationNameResolver, applicant_entries, merge_applicants,
)
from kahi_impactu_utils.Mongo import order_document
from pymongo import MongoClient, ReplaceOne, TEXT


CONTRACT_VERSION = "scienti-kahi-ingestion-v1"
SNAPSHOT_ENTITIES = {
    "works", "projects", "patents", "events", "persons", "affiliations",
}
PATENT_FIELDS = {
    "titles", "updated", "types", "external_ids", "external_urls",
    "author_count", "authors", "ranking", "groups",
}
# Published by Yuku since scienti-entity-normalizer-v7; optional so that older
# snapshots keep importing (their patents get the empty template values).
PATENT_CONTRACT_FIELDS = {"applicants", "date_filed", "year_filed", "jurisdiction"}
PATENT_SCALAR_FIELDS = ("date_filed", "year_filed", "jurisdiction")
SOURCE_ONLY_FIELDS = {"source_metadata"}
LIST_FIELDS = {
    "titles", "updated", "types", "external_ids", "external_urls", "ranking",
}
COD_RH_RE = re.compile(r"\d{10}")
GROUP_RE = re.compile(r"COL\d{7}")


def append_unique(values, item):
    if item not in values:
        values.append(deepcopy(item))


def normalized_name(value):
    value = unicode_normalize("NFKD", str(value or ""))
    value = "".join(char for char in value if not 0x300 <= ord(char) <= 0x36F)
    return " ".join(re.sub(r"[^a-z0-9]+", " ", value.lower()).split())


def strict_name_match(left, right):
    left = normalized_name(left)
    right = normalized_name(right)
    if not left or not right:
        return False, 0.0
    ratio = SequenceMatcher(None, left, right).ratio()
    sorted_ratio = SequenceMatcher(
        None, " ".join(sorted(left.split())), " ".join(sorted(right.split()))
    ).ratio()
    return left == right or ratio >= 0.94 or sorted_ratio >= 0.96, max(
        ratio, sorted_ratio
    )


class Kahi_minciencias_opendata_patents(KahiBase):
    """Consume only the patents member of an audited six-entity release."""

    def __init__(self, config):
        source_config = config["minciencias_opendata_patents"]
        self.source_mode = str(source_config.get("source_mode", "snapshot"))
        if self.source_mode == "legacy":
            from kahi_minciencias_opendata_patents.legacy import (
                Kahi_minciencias_opendata_patents as LegacyReader,
            )
            legacy_config = deepcopy(config)
            legacy_config["minciencias_opendata_patents"].setdefault(
                "collection_name", "gruplac_production_data"
            )
            self._legacy = LegacyReader(legacy_config)
            return
        if self.source_mode != "snapshot":
            raise ValueError("source_mode must be 'snapshot' or 'legacy'")
        self.config = config
        self.client = MongoClient(config["database_url"])
        self.db = self.client[config["database_name"]]
        self.collection = self.db["patents"]
        self.collection.create_index("authors.affiliations.id")
        self.collection.create_index("authors.id")
        self.collection.create_index([("titles.title", TEXT)])
        self.collection.create_index("external_ids.id")

        forbidden = {
            "task", "insert_all", "thresholds", "num_jobs",
            "es_index", "es_url", "es_user", "es_password",
        }
        legacy = sorted(
            key for key in forbidden
            if key in source_config and source_config[key] is not None
        )
        if legacy:
            raise ValueError(
                "legacy patent options are no longer supported: {}".format(
                    ", ".join(legacy)
                )
            )
        self.source_client = MongoClient(source_config["database_url"])
        database_name = source_config["database_name"]
        if database_name not in self.source_client.list_database_names():
            raise RuntimeError("source database {} was not found".format(database_name))
        self.source_db = self.source_client[database_name]
        self.batch_size = max(1, int(source_config.get("batch_size", 500)))
        self.verbose = int(source_config.get("verbose", 0))
        self.runs = self.db[source_config.get(
            "runs_collection", "minciencias_opendata_patents_runs"
        )]
        self._configure_snapshot(source_config)
        self.run_id = "patents:{}".format(self.release_name)
        self.names = None

    def _configure_snapshot(self, source_config):
        release_name = str(source_config.get("release_name") or "")
        if not release_name or release_name == "current":
            raise ValueError("an explicit immutable release_name is required")
        release = self.source_db["scienti_final_release_publications"].find_one(
            {"_id": release_name}
        ) or {}
        audit = self.source_db["scienti_final_release_audits"].find_one(
            {"_id": release.get("audit")}
        ) or {}
        collections = release.get("collections") or {}
        runs = release.get("materialization_runs") or {}
        collection_name = str(collections.get("patents") or "")
        evidence = (audit.get("evidence") or {}).get("patents") or {}
        configured_collection = str(source_config.get("collection_name") or "")
        valid = (
            release.get("status") == "published"
            and release.get("entity_count") == 6
            and set(collections) == SNAPSHOT_ENTITIES
            and set(runs) == SNAPSHOT_ENTITIES
            and audit.get("status") == "passed"
            and audit.get("release_name") == release_name
            and audit.get("collections") == collections
            and audit.get("materialization_runs") == runs
            and int(audit.get("critical_anomalies") or 0) == 0
            and evidence.get("collection") == collection_name
            and evidence.get("materialization_run") == runs.get("patents")
            and (not configured_collection or configured_collection == collection_name)
            and collection_name in self.source_db.list_collection_names()
        )
        if not valid:
            raise RuntimeError("six-entity patent snapshot is not proven and published")
        documents = self.source_db[collection_name].count_documents({})
        if documents != int(evidence.get("documents") or -1):
            raise RuntimeError("patent snapshot count changed after release audit")
        self.release_name = release_name
        self.audit_name = audit["_id"]
        self.materialization_run = runs["patents"]
        self.source_documents = documents
        self.source_collection_name = collection_name
        self.source_collection = self.source_db[collection_name]

    @staticmethod
    def _validate_document(document):
        fields = set(document)
        if (
            PATENT_FIELDS - fields
            or fields - (
                {"_id"} | PATENT_FIELDS | PATENT_CONTRACT_FIELDS | SOURCE_ONLY_FIELDS
            )
        ):
            raise RuntimeError("patent snapshot does not follow the Kahi schema")

    @staticmethod
    def _source_codes(document):
        author_codes = {
            str(author.get("id") or "")
            for author in document.get("authors", [])
            if str(author.get("id") or "")
        }
        group_codes = {
            str(group.get("id") or "")
            for group in document.get("groups", [])
            if str(group.get("id") or "")
        }
        group_codes.update(
            str(affiliation.get("group_code") or "")
            for author in document.get("authors", [])
            for affiliation in author.get("affiliations", [])
            if str(affiliation.get("group_code") or "")
        )
        if any(not COD_RH_RE.fullmatch(code) for code in author_codes):
            raise RuntimeError("patent snapshot contains an invalid COD_RH")
        if any(not GROUP_RE.fullmatch(code) for code in group_codes):
            raise RuntimeError("patent snapshot contains an invalid group code")
        return author_codes, group_codes

    @staticmethod
    def _person_codes(person):
        return {
            str(item.get("id", {}).get("COD_RH") or "")
            for item in person.get("external_ids", [])
            if isinstance(item.get("id"), dict)
            and COD_RH_RE.fullmatch(str(item.get("id", {}).get("COD_RH") or ""))
        }

    @staticmethod
    def _resolve_duplicate_person(code, candidates, source_names):
        matches = []
        for person in candidates:
            variants = [person.get("full_name", ""), *person.get("aliases", [])]
            scores = [
                score
                for source_name in source_names
                for variant in variants
                for accepted, score in [strict_name_match(source_name, variant)]
                if accepted
            ]
            if scores:
                matches.append((max(scores), str(person["_id"]), person))
        matches.sort(key=lambda item: (-item[0], item[1]))
        if not matches or (len(matches) > 1 and matches[0][0] == matches[1][0]):
            raise RuntimeError(
                "COD_RH {} does not resolve to one name-compatible Kahi person".format(
                    code
                )
            )
        return matches[0][2]

    def _reference_maps(self, batch):
        author_codes = set()
        author_names = {}
        group_codes = set()
        for document in batch:
            self._validate_document(document)
            authors, groups = self._source_codes(document)
            author_codes.update(authors)
            for author in document.get("authors", []):
                code = str(author.get("id") or "")
                name = str(author.get("full_name") or "").strip()
                if code and name:
                    author_names.setdefault(code, set()).add(name)
            group_codes.update(groups)

        candidates = {}
        for person in self.db["person"].find(
            {"external_ids.id.COD_RH": {"$in": list(author_codes)}},
            {"full_name": 1, "aliases": 1, "affiliations": 1, "external_ids": 1},
        ):
            for code in self._person_codes(person).intersection(author_codes):
                candidates.setdefault(code, {})[person["_id"]] = person
        people = {}
        for code, documents in candidates.items():
            options = list(documents.values())
            people[code] = options[0] if len(options) == 1 else (
                self._resolve_duplicate_person(
                    code, options, author_names.get(code, set())
                )
            )
        missing_people = sorted(author_codes - set(people))
        if missing_people:
            raise RuntimeError(
                "unresolved patent authors: {}".format(", ".join(missing_people[:10]))
            )

        groups = {}
        query = {
            "$or": [
                {"external_ids.id": {"$in": list(group_codes)}},
                {"_id": {"$in": list(group_codes)}},
            ]
        }
        for group in self.db["affiliations"].find(
            query, {"names": 1, "types": 1, "external_ids": 1}
        ):
            codes = {
                str(item.get("id") or "")
                for item in group.get("external_ids", [])
                if GROUP_RE.fullmatch(str(item.get("id") or ""))
            }
            if GROUP_RE.fullmatch(str(group["_id"])):
                codes.add(str(group["_id"]))
            for code in codes.intersection(group_codes):
                if code in groups and groups[code]["_id"] != group["_id"]:
                    raise RuntimeError("a group code resolves to multiple affiliations")
                groups[code] = group
        missing_groups = sorted(group_codes - set(groups))
        if missing_groups:
            raise RuntimeError(
                "unresolved patent groups: {}".format(", ".join(missing_groups[:10]))
            )
        return people, groups

    @staticmethod
    def _preferred_name(document, fallback=""):
        names = document.get("names", [])
        for language in ("es", "en"):
            for item in names:
                if item.get("lang") == language and item.get("name"):
                    return item["name"]
        return names[0].get("name", fallback) if names else fallback

    def _group_affiliation(self, group, person=None):
        if person:
            for affiliation in person.get("affiliations", []):
                if affiliation.get("id") == group["_id"]:
                    return deepcopy(affiliation)
        return {
            "id": group["_id"], "name": self._preferred_name(group),
            "types": deepcopy(group.get("types", [])),
        }

    @staticmethod
    def _named_affiliation(affiliation, person=None):
        if person:
            for item in person.get("affiliations", []):
                if item.get("id") == affiliation["id"]:
                    return deepcopy(item)
        return deepcopy(affiliation)

    def _resolve_author(self, source, people, groups):
        code = str(source.get("id") or "")
        person = people.get(code) if code else None
        output = {
            "id": person["_id"] if person else "",
            "full_name": person.get("full_name") if person else source.get("full_name", ""),
            "affiliations": [],
        }
        if source.get("type"):
            output["type"] = source["type"]
        for evidence in source.get("affiliations", []):
            group = groups.get(str(evidence.get("group_code") or ""))
            if group:
                append_unique(
                    output["affiliations"], self._group_affiliation(group, person)
                )
            elif evidence.get("name") and self.names is not None:
                # Declared institution (CvLAC "Institución"): kept only when it
                # resolves to one affiliation, never created from the name.
                for affiliation in self.names.resolve(evidence["name"]).affiliations:
                    append_unique(
                        output["affiliations"],
                        self._named_affiliation(affiliation, person),
                    )
        return output

    def _patent(self, source, people, groups):
        # Fields the snapshot does not carry (abstracts and topics, filled
        # later by Lens and postcalculations) start from the empty template.
        output = {
            field: deepcopy(source[field]) if field in source else empty
            for field, empty in self.empty_patent().items()
        }
        output["_id"] = source["_id"]
        output["authors"] = [
            self._resolve_author(author, people, groups)
            for author in source.get("authors", [])
        ]
        output["author_count"] = len(output["authors"])
        output["groups"] = [
            {
                "id": groups[str(group["id"])]["_id"],
                "name": self._preferred_name(
                    groups[str(group["id"])], group.get("name", "")
                ),
            }
            for group in source.get("groups", [])
        ]
        output["applicants"] = (
            applicant_entries(source.get("applicants"), self.names)
            if self.names is not None else []
        )
        return output

    @staticmethod
    def _author_key(author):
        if author.get("id") not in (None, ""):
            return "id", str(author["id"])
        return "name", " ".join(str(author.get("full_name") or "").lower().split())

    def _merge(self, existing, incoming):
        if not existing:
            return incoming
        output = deepcopy(existing)
        for field in LIST_FIELDS:
            output.setdefault(field, [])
            for item in incoming.get(field, []):
                append_unique(output[field], item)
        authors = output.setdefault("authors", [])
        author_keys = {self._author_key(author): author for author in authors}
        for author in incoming.get("authors", []):
            key = self._author_key(author)
            if key not in author_keys:
                authors.append(deepcopy(author))
                author_keys[key] = authors[-1]
                continue
            target = author_keys[key]
            target.setdefault("affiliations", [])
            for affiliation in author.get("affiliations", []):
                append_unique(target["affiliations"], affiliation)
            if author.get("type") and not target.get("type"):
                target["type"] = author["type"]
        groups_output = output.setdefault("groups", [])
        group_ids = {group.get("id") for group in groups_output}
        for group in incoming.get("groups", []):
            if group.get("id") not in group_ids:
                groups_output.append(deepcopy(group))
                group_ids.add(group.get("id"))
        output["author_count"] = len(authors)
        output["applicants"] = merge_applicants(
            output.get("applicants"), incoming.get("applicants")
        )
        for field in PATENT_SCALAR_FIELDS:
            if output.get(field) is None:
                output[field] = incoming.get(field)
        return order_document(output, self.empty_patent())

    @staticmethod
    def _bulk_replace(collection, documents):
        operations = [
            ReplaceOne({"_id": document["_id"]}, document, upsert=True)
            for document in documents
        ]
        try:
            collection.bulk_write(operations, ordered=False)
        except TypeError:
            for document in documents:
                collection.replace_one({"_id": document["_id"]}, document, upsert=True)

    def _process_batch(self, batch, counters):
        people, groups = self._reference_maps(batch)
        identifiers = [document["_id"] for document in batch]
        existing = {
            document["_id"]: document
            for document in self.collection.find({"_id": {"$in": identifiers}})
        }
        output = []
        for source in batch:
            current = existing.get(source["_id"])
            output.append(self._merge(current, self._patent(source, people, groups)))
            counters["updated" if current else "inserted"] += 1
        self._bulk_replace(self.collection, output)

    def process_snapshot(self, previous):
        if self.names is None:
            self.names = AffiliationNameResolver.from_collection(self.db["affiliations"])
        counters = deepcopy(previous.get("counters") or {
            "processed": 0, "inserted": 0, "updated": 0,
        })
        last_id = previous.get("last_id")
        query = {"_id": {"$gt": last_id}} if last_id is not None else {}
        cursor = self.source_collection.find(
            query, {field: 0 for field in SOURCE_ONLY_FIELDS}
        ).sort("_id", 1).batch_size(self.batch_size)
        batch = []
        for document in cursor:
            batch.append(document)
            if len(batch) < self.batch_size:
                continue
            self._process_batch(batch, counters)
            counters["processed"] += len(batch)
            last_id = batch[-1]["_id"]
            self.runs.update_one(
                {"_id": self.run_id},
                {"$set": {"last_id": last_id, "counters": deepcopy(counters)}},
            )
            if self.verbose > 0:
                print("INFO: imported {} audited patents".format(counters["processed"]))
            batch.clear()
        if batch:
            self._process_batch(batch, counters)
            counters["processed"] += len(batch)
            last_id = batch[-1]["_id"]
            self.runs.update_one(
                {"_id": self.run_id},
                {"$set": {"last_id": last_id, "counters": deepcopy(counters)}},
            )
        if counters["processed"] != self.source_documents:
            raise RuntimeError("patent snapshot changed while it was being imported")
        return counters

    def run(self):
        if self.source_mode == "legacy":
            return self._legacy.run()
        previous = self.runs.find_one({"_id": self.run_id}) or {}
        identity = {
            "contract_version": CONTRACT_VERSION,
            "release": self.release_name,
            "audit": self.audit_name,
            "materialization_run": self.materialization_run,
            "source_collection": self.source_collection_name,
            "source_documents": self.source_documents,
        }
        if previous and any(
            previous.get(key) != value for key, value in identity.items()
        ):
            raise RuntimeError("patent import run exists with different source evidence")
        if previous.get("status") == "complete":
            return deepcopy(previous["summary"])
        now = int(time())
        if not previous:
            previous = {
                "_id": self.run_id, "status": "pending",
                "created_at": now, **identity,
            }
            self.runs.insert_one(previous)
        self.runs.update_one(
            {"_id": self.run_id},
            {"$set": {"status": "running", "started_at": now}, "$inc": {"attempts": 1},
             "$unset": {"error": ""}},
        )
        try:
            counters = self.process_snapshot(previous)
            summary = {**identity, **counters}
            self.runs.update_one(
                {"_id": self.run_id},
                {"$set": {
                    "status": "complete", "finished_at": int(time()),
                    "summary": deepcopy(summary),
                }},
            )
            return summary
        except Exception as error:
            self.runs.update_one(
                {"_id": self.run_id},
                {"$set": {
                    "status": "failed", "finished_at": int(time()),
                    "error": str(error),
                }},
            )
            raise
