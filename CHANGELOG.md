# Changelog

All notable changes to this project are documented in this file.

## [0.6.4] - 2026-11-27

### Fixed
- `ai-dev-governance` collection scan no longer aborts on a binary or
  non-UTF-8 file under a scanned path (for example a photo committed as
  planning evidence). Such files hold a NUL byte or fail to decode as UTF-8;
  they are skipped and logged at INFO. Previously the first one raised
  `UnicodeDecodeError` and the whole collection failed to scan.
- The same filter now also covers the governance-board scan path
  (`docs/governance/board/`).
- The per-scan test-card frontmatter refresh tolerates a registered card that
  later turns non-UTF-8.
- `sync` and context assembly decode registered files lossily, so a file
  that later turns binary is re-hashed instead of crashing them.
  `register_document` stays strict: registering a binary file explicitly is a
  caller error.

## [0.6.3] - 2026-10-07

### Added
- `ai-dev-governance` collection: `test-card` doc type for `tests/cards/`.
  YAML frontmatter `id` and `paradigm` are promoted to tags, and `id`
  becomes the document's `external_id`. Already-registered cards are
  backfilled on the next scan. Generated `_golden/` snapshots are skipped.
  Forward-ported from work written for an unreleased `0.4.3`; originals are
  preserved on the `archive/test-card-2026-05` branch.

## [0.6.2] - 2026-07-26

Note: `0.6.1` was written to `CHANGELOG.md` and `pyproject.toml` but never
tagged. `v0.6.2` is therefore the first tag since `v0.6.0` and carries the
`0.6.1` lint fix below in addition to the changes in this entry.

### Added
- Hexagonal pilot for the claims/projection slice (SCN-9.4): `src/domain/claims/`
  holds framework-free `models.py` and `ports.py`; `src/adapters/sqlite/`
  implements those ports as `claim_repo.py`, `fts_index.py`, and
  `projection_cache.py`. This is a pilot only — no existing call site is
  rewired to the new layer, so runtime behaviour is unchanged.
  `tests/test_characterisation_phase9.py` pins current behaviour ahead of the
  Phase 10 refactors.
- Mutation baseline harness (SCN-9.5): `mutmut.ini`, `cosmic-ray.toml`, and the
  `[tool.mutmut]` block in `pyproject.toml`, scoped to
  `src/domain/claims/models.py`, establishing a mutation-score baseline for the
  new domain layer before it takes production traffic.
- Collection path-to-type entries for Phase 9 evidence artifacts and the
  provider-skill path (SCN-9.2, SCN-9.3), plus fractional `phase` tag support
  (`9.2`, `9.4`) and `evaluations/` + `profiles/` mappings, so Phase 9
  artifacts register with the correct doc-type instead of falling through to
  the default.

### Changed
- README and guide updates covering the optional claims module and the current
  CLI surface.

### Fixed
- `astaire doctor` characterisation expectations reconciled with the optional
  claims module, which inserts an `[INFO] Claims module: ...` line into that
  command's output.
- `uv.lock` version synced to `pyproject.toml`; the lock had been left behind
  at `0.6.0`.

## [0.6.1] - 2026-07-26

### Fixed
- `lint` no longer reports a false `l0_staleness` error on every run after
  the first. `run_all_checks()` writes its own `ingest_log(operation='lint')`
  row after the L0 cache is generated, so that entry's timestamp and its
  appearance in the L0 "Recent activity" feed made the cache the tool had
  just written look stale on the very next invocation, regardless of
  `--fix`. `check_l0_staleness()`'s hash comparison now excludes the
  `Last lint` field, and `build_l0_content()`'s Recent Activity query now
  excludes `operation='lint'` rows, matching the existing exclusion for
  `recompile`/`query`.
