# Release checklist

Publication, licensing and pushing are **separate steps that the owner authorizes**. On 2026-12-08
the owner asked for the project to be published to a public GitHub repository. Licensing has not
been requested, so the repository is public **without a license**: all rights reserved by
default.

## Legal and provenance (blocking)
- [ ] Review employment and contractor agreements (IP assignment, moonlighting, confidentiality clauses) for
      applicability to this project; obtain written clearance if required.
- [ ] Confirm that PROVENANCE.md is accurate and complete.
- [ ] Choose and add a license (MIT or Apache-2.0; see ROADMAP.md) and add license metadata to `pyproject.toml`.
- [x] Rename the distribution: `hyperfetch` was taken on PyPI, so the project is now IngestFlux / `ingestflux`. PyPI, npm and GitHub were checked on 2026-12-08; no trademark search was done.
- [ ] Remove the `Private :: Do Not Upload` classifier only when a release is intended.

## Hygiene
- [ ] Secret scan of the full tree (for example gitleaks or trufflehog) before the first commit.
- [ ] `pip-audit` clean on the locked dependency set.
- [x] No absolute personal paths in docs. The PROVENANCE.md workspace path was generalised before publishing.
- [ ] `benchmarks/results/` contains only results produced by this code.

## Quality gates
- [ ] Hosted CI green on Linux and Windows for 3.11–3.15. (The workflow is written but **has never
      run**; local results do not count as CI results.)
- [ ] README numbers match `benchmarks/results/*.json`.
- [ ] Acceptance-gate table re-evaluated with behavioural evidence.

## Repository setup (after authorization)
- [x] `git init`, first commit, public GitHub repository (owner request 2026-12-08). The private review step was skipped at the owner's request.
- [ ] Branch protection; CI with minimal permissions; secrets are never exposed to fork PRs.
