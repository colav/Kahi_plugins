"""Persistent ids for sources: the first available id in SOURCE_ID_PRIORITY (colav/impactu#732).

Same rules as the persistent ids of works (#723): every source keeps its lowest id of each type, so the choice never
depends on the order of ``external_ids``, and the id depends only on ``external_ids``.

Each release starts from a backup of the previous one, so sources arrive with their persistent id, new ones with an
ObjectId, and an id can also change (a source gains a higher priority id, or starts or stops sharing its id).
``works.source.id`` points to ``sources._id`` (the only reference in kahi), so every changed id is remapped there.
"""

from kahi_impactu_postcalculations.work_persistent_ids import _capture, _lowest, _strings, _three_digits

SOURCE_ID_PRIORITY = [
    "issn_l",
    "issn",  # with eissn and pissn
    "openalex",
    "scimago",
    "scienti",
    "publindex",
    # Last resort: the 53 DSpace repositories have no other id than the name kahi gives them ("dspace_agrosavia").
    "dspace",
    # The ObjectId changes in every release: only for a source with none of the above (none in nov-2026).
    "mongodb_id",
]

# kahi also stores "26986752" and "ISSN-L: 2992-7862" (nov-2026).
ISSN_REGEX = r"^(?:issn(?:-l)?:?\s*)?(\d{4})-?(\d{3}[\dx])$"
OPENALEX_REGEX = r"(?:^|/)(S\d+)$"

# {_id: current id, new_id} of the sources whose id changes; only exists while set_source_persistent_ids runs.
CHANGED_IDS = "sources_persistent_id_changes"


def _issn(*sources):
    """The lowest ISSN of ``sources`` as NNNN-NNNN with a capital X."""
    match = {"$regexFind": {"input": "$$item", "regex": ISSN_REGEX, "options": "i"}}
    # $concat is null without a match, and $toUpper turns it into "", which _lowest drops.
    parts = [{"$arrayElemAt": ["$$m.captures", 0]}, "-", {"$arrayElemAt": ["$$m.captures", 1]}]
    issn = {"$toUpper": {"$concat": parts}}
    values = {"$concatArrays": [_strings(source) for source in sources]}
    issns = {"$map": {"input": values, "as": "item", "in": {"$let": {"vars": {"m": match}, "in": issn}}}}
    # 0000-0000 is a placeholder, not a journal.
    return _lowest({"$filter": {"input": issns, "cond": {"$ne": ["$$this", "0000-0000"]}}})


def persistent_id_candidates():
    """One {source, id} per SOURCE_ID_PRIORITY entry, id null when the source has none of that type."""
    ids = {
        "issn_l": _issn("issn_l"),
        "issn": _issn("issn", "eissn", "pissn"),
        "openalex": _lowest(_capture(_strings("openalex"), OPENALEX_REGEX, "i")),
        "scimago": _lowest(_strings("scimago")),
        "scienti": _lowest(_strings("scienti")),
        "publindex": _lowest(_strings("publindex")),
        "dspace": _lowest(_strings("dspace")),
        "mongodb_id": {"$toString": "$_id"},
    }
    return [{"source": source, "id": ids[source]} for source in SOURCE_ID_PRIORITY]


def persistent_id_assignment():
    """Each source as {_id, persistent_id: {source, id}, shared_by}, shared_by being how many sources share the id.

    Sources that share the id (journals the ETL did not join) get "-000", "-001"... ordered by their other ids in
    SOURCE_ID_PRIORITY, and when every other id is equal, by their current _id, so they keep their order.
    """
    return [
        {"$project": {"_id": 1, "candidates": persistent_id_candidates()}},
        {"$set": {
            "persistent_id": {"$first": {"$filter": {"input": "$candidates", "cond": {"$gt": ["$$this.id", ""]}}}},
            # \u0001 sorts below any character of an id, so a source missing an id comes first.
            "order": {"$reduce": {
                "input": "$candidates",
                "initialValue": "",
                "in": {"$concat": ["$$value", "\u0001", {"$ifNull": ["$$this.id", ""]}]},
            }},
        }},
        # By the id alone: the issn_l of a source can be the issn of another (12 ids in nov-2026), and the scimago,
        # scienti and publindex ids are all numbers. Partitioning by {source, id} would leave both with the same _id.
        {"$setWindowFields": {
            "partitionBy": "$persistent_id.id",
            "sortBy": {"order": 1},
            "output": {
                "position": {"$documentNumber": {}},
                "shared_by": {"$count": {}, "window": {"documents": ["unbounded", "unbounded"]}},
            },
        }},
        {"$set": {"persistent_id.id": {"$cond": [
            {"$gt": ["$shared_by", 1]},
            {"$concat": ["$persistent_id.id", "-", _three_digits({"$subtract": ["$position", 1]})]},
            "$persistent_id.id",
        ]}}},
        {"$project": {"_id": 1, "persistent_id": 1, "shared_by": 1}},
    ]


def changed_ids_pipeline():
    """Writes CHANGED_IDS: the sources whose _id is not their persistent id."""
    return persistent_id_assignment() + [
        {"$match": {"$expr": {"$ne": ["$_id", "$persistent_id.id"]}}},
        {"$project": {"_id": 1, "new_id": "$persistent_id.id"}},
        {"$out": CHANGED_IDS},
    ]


def mark_works_pipeline():
    """Run on CHANGED_IDS: every work pointing to a changed id gets ``source.id`` = {"pending": new id}.

    Not the new id itself: ids can chain or swap between releases (A "X-000" -> "X-001" while B "X-001" -> "X-000"),
    and a work already moved must not match the old id of another source. An object never equals an id. Only
    ``source.id`` is set: the rest of ``works.source`` is a copy of the source that stays as it is.
    """
    return [
        {"$lookup": {
            "from": "works",
            "localField": "_id",
            "foreignField": "source.id",
            "as": "work",
            "pipeline": [{"$project": {"_id": 1}}],
        }},
        {"$unwind": "$work"},
        {"$project": {"_id": "$work._id", "new_id": 1}},
        {"$merge": {
            "into": "works",
            "on": "_id",
            "whenMatched": [{"$set": {"source.id": {"pending": "$$new.new_id"}}}],
            "whenNotMatched": "discard",
        }},
    ]


def sources_pipeline():
    """Every source complete and unchanged except for ``_id``, now its persistent id."""
    return [
        {"$lookup": {"from": CHANGED_IDS, "localField": "_id", "foreignField": "_id", "as": "changed"}},
        {"$set": {"_id": {"$ifNull": [{"$first": "$changed.new_id"}, "$_id"]}}},
        {"$unset": "changed"},
    ]


def count_source_persistent_ids(db):
    """Sources per type of id and how many of them got a suffix, in SOURCE_ID_PRIORITY order. Only reads."""
    rows = db["sources"].aggregate(
        persistent_id_assignment() + [{"$group": {
            "_id": "$persistent_id.source",
            "sources": {"$sum": 1},
            "with_suffix": {"$sum": {"$cond": [{"$gt": ["$shared_by", 1]}, 1, 0]}},
        }}],
        allowDiskUse=True,
    )
    counts = {row["_id"]: {"sources": row["sources"], "with_suffix": row["with_suffix"]} for row in rows}
    return {source: counts[source] for source in SOURCE_ID_PRIORITY if source in counts}


def set_source_persistent_ids(db):
    """Give every source its persistent id as ``_id`` and remap ``works.source.id`` to it.

    Run it after the plugins that load works, which copy ``sources._id`` into ``source.id``, and before denormalize,
    which joins works and sources on it.

    The steps are ordered so that a rerun finishes an interrupted run: the works are marked while sources still has
    the ids they point to; ``$out`` replaces sources at once or leaves it as it was; and the marked works get their
    new id last, whatever run marked them.

    Returns count_source_persistent_ids.
    """
    # Without it, the remap scans every work for each changed id.
    db["works"].create_index("source.id")
    db["sources"].aggregate(changed_ids_pipeline(), allowDiskUse=True)
    if db[CHANGED_IDS].find_one({}, {"_id": 1}):
        db[CHANGED_IDS].aggregate(mark_works_pipeline(), allowDiskUse=True)
        db["sources"].aggregate(sources_pipeline() + [{"$out": "sources"}], allowDiskUse=True)
    db["works"].update_many({"source.id": {"$type": "object"}}, [{"$set": {"source.id": "$source.id.pending"}}])
    db.drop_collection(CHANGED_IDS)
    return count_source_persistent_ids(db)
