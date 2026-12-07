# Changelog

## 0.0.3-alpha - 2026-12-03

- An affiliation referenced only as a patent applicant (`patents.applicants.id`,
  Kahi 0.1.8) is kept; the branch and its index exist only on `patents`.

## 0.0.2-alpha - 2026-11-06

- Remove orphan affiliations in rounds until no deletion exposes a new
  orphan; a dry run stops after one round
- Report per-round and total removals; update tests
