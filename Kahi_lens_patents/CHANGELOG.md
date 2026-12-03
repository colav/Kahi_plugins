# Changelog

## 0.0.3-alpha - 2026-12-03

- Enrich the new Kahi 0.1.8 patent fields: `date_published`/`year_published`
  from Lens; the Lens filing date (`application_reference.date`) replaces
  `date_filed`/`year_filed` when the match is by number or family, otherwise
  the snapshot value stays; a missing `jurisdiction` is taken from Lens.
- Add Lens applicants (`provenance: lens`) resolved against `affiliations`;
  one already declared by MinCiencias is not repeated, and an unresolved Lens
  name is added only when the patent has no declared applicant. A patent that
  no longer matches loses them and its publication date.
- Merging duplicates also unions `applicants` and keeps the survivor's dates
  and jurisdiction (missing ones from the others).
- Requires `kahi>=0.1.8` and `kahi_impactu_utils>=0.1.12`.

## 0.0.2-alpha - 2026-11-14

- `merge_duplicates`: patents matched to the same Lens record become one when
  they are proven to be the same patent (number or family match, author among
  the Lens inventors, shared inventor or shared owner). Deleted patents are
  kept whole in `lens_patents_merges`; `merge_dry_run` only reports.
- Number keys: Colombian file numbers padded with empty groups
  (`13-192338-00000-0000` -> `CO13192338`), short years (`9-108636` ->
  `CO09108636`) and leading zeros (`US008303926B1` -> `US8303926`).

## 0.0.1-alpha - 2026-11-14

- New plugin: match Kahi patents with Lens records (number, family, exact
  title, fuzzy title, inventor + title) and add the Lens ID, URL and
  abstracts (one per language, inverted index). Never inserts Lens-only
  patents; audit in `lens_patents_matches`.
