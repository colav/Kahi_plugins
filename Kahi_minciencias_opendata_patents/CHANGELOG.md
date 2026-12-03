# Changelog

## 0.1.4-beta - 2026-12-03

- Import the patent fields Yuku publishes since `scienti-entity-normalizer-v7`
  (optional, older snapshots still import with empty values): `applicants`
  resolved against `affiliations` with `kahi_impactu_utils.AffiliationNames`
  (`{id, name, types, source, provenance}`; `id: null` for people and names
  without one matching affiliation), `date_filed`, `year_filed`,
  `jurisdiction` and the registration number in `external_ids`.
- Resolve the declared CvLAC institution of an author (`{"name": ...}` evidence)
  to one affiliation; unresolved names are dropped, never created.
- Re-imports keep existing dates and jurisdiction (Lens may have set them) and
  add applicants without duplicating a resolved institution.
- Requires `kahi>=0.1.8` and `kahi_impactu_utils>=0.1.12`.

## 0.1.3-beta - 2026-11-14

- Build snapshot documents from the full Kahi 0.1.5 patent template: fields
  the snapshot does not carry (`abstracts`, `primary_topic`, `topics`) start
  empty instead of raising `KeyError`; re-imports keep the values written by
  Lens and postcalculations.

## 0.1.2-beta - 2026-11-06

- Restore an explicit isolated `legacy` reader for `gruplac_production_data`.
- Resolve a COD_RH shared by several people through strict name
  compatibility; fail only when the match is ambiguous.
- Build snapshot documents in KahiBase template field order.
- Declare runtime dependencies.

## 0.1.1-beta - 2026-09-09

- Consume only the audited six-entity ScienTI patents snapshot.
- Resolve patent authors and research groups to canonical Kahi identifiers.
- Add deterministic, checkpointed imports with immutable release evidence.
- Remove the legacy `gruplac_production_data` and Elasticsearch ingestion path.
