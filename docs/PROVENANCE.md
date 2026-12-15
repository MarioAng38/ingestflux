# Provenance

## How this code was produced

- **Author of the code and docs:** an AI coding agent (Anthropic Claude, running in Claude Code)
  in one session on 2026-12-04, working from a written functional specification supplied by the
  repository owner. No human hand-wrote the Phase 1 source. The owner directed scope and will
  review it. This file must not be edited to suggest otherwise.
- **Workspace:** a new, empty directory under the owner's personal projects folder, outside any
  employer-related location.
  Before any file was created, the agent checked that no ancestor directory contains a `.git`
  directory and that the parent (`PersonalProjects`) contained only this folder. No other
  directories were listed or read.
- **Inputs used:** the functional specification, public documentation (SOURCES.md), the
  standard-library and dependency documentation that a model knows from general training, and
  general computer-science knowledge.
- **Inputs not used:** no employer repositories, connector code, sanitized copies, internal
  documentation, configuration, logs, fixtures, credentials or private API responses were opened,
  searched or referenced. The agent's context in this session contained none of that material.
- **Git:** during development no repository existed. The only Git invocation was one stray
  `git --version`, which printed the version and touched no repository. On 2026-12-08 the owner
  asked for publication; the repository was then initialised, committed and pushed to GitHub as
  a single initial commit. That commit does not reflect the development history.
- **Name:** developed under the working name *Hyperfetch*, then renamed to *IngestFlux* before
  publishing because `hyperfetch` is taken on PyPI. Raw benchmark files keep the old name as
  recorded. Research notes that quoted third-party documentation verbatim were removed from the
  repository; the sources stay listed by URL in SOURCES.md.

## Test fixtures and data

All data is synthetic and created in this repository:
- `ingestflux_sim/dataset.py` generates records deterministically from `(seed, id, revision)`.
  The word lists and hostile strings were written for this project.
- The expected outputs come from `ingestflux_sim/reference.py`, a separate implementation of the
  mapping contract.
- There are no recorded API responses from any real system.

## Known limitations of this provenance record

- This is the agent's own account of what it accessed. It is not an independent audit. Tool logs
  for the session are held by the person who ran it.
- A language model's general training may include public code that uses similar, common patterns
  (for example generation directories or AIMD). Nothing was copied from a specific identified
  source, but this cannot be *proven* to the standard of a formal clean-room process. Under the
  specification's own terms, this should be called an **independent implementation**, not a
  certified clean-room implementation.
- Technical independence does not establish legal ownership. Employment and contractor IP
  clauses, confidentiality duties and applicable law need a separate review before publication
  (RELEASE_CHECKLIST.md, gate G35).
