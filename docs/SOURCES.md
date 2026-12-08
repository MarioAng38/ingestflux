# Sources and dependencies

## Public documentation consulted (2026-12-04)

Full notes, with a URL for every claim: [research/2026-12-04-public-docs.md](research/2026-12-04-public-docs.md).

| Topic | Source | Used for |
|---|---|---|
| Python support status | https://devguide.python.org/versions/ | ADR 0003 version range |
| GitHub pagination | https://docs.github.com/en/rest/using-the-rest-api/using-pagination-in-the-rest-api | GitHub adapter plan |
| GitHub rate limits | https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api | budget and serial-request policy |
| GitHub best practices | https://docs.github.com/en/rest/using-the-rest-api/best-practices-for-using-the-rest-api | conditional requests, serial requests |
| GitHub API versions | https://docs.github.com/en/rest/about-the-rest-api/api-versions | version header |
| ELM API landing page | https://jazz.net/wiki/bin/view/Deployment/ELMProductAPILanding | RQM API inventory |
| ETM reporting REST API (IBM Docs 7.1) | https://www.ibm.com/docs/en/engineering-lifecycle-management-suite/test-management/7.1.0?topic=reporting-engineering-test-management-rest-api | RQM URL forms |
| ETM 7.0.2 encoding change | https://www.ibm.com/support/pages/filtered-rest-api-calls-etm-return-all-artifacts | RQM adapter pitfalls |
| OSLC QM 2.1 | https://docs.oasis-open-projects.org/oslc-op/qm/v2.1/os/quality-management-spec.html | keeping the OSLC and Reportable APIs separate |
| OSLC Core 2.0 paging | https://archive.open-services.net/bin/view/Main/OslcCoreSpecification | paging semantics |
| Atom | https://www.rfc-editor.org/rfc/rfc4287 | feed and entry model |
| Atom paging | https://www.rfc-editor.org/rfc/rfc5005 | `rel="next"`, "lossy" paged feeds |
| OWASP CSV injection | https://owasp.org/www-community/attacks/CSV_Injection | formula-prefix list (from general knowledge, not re-fetched this session) |

## Dependencies (read from installed package metadata, 2026-12-04)

| Scope | Package | Version | License |
|---|---|---|---|
| runtime | aiohttp | 3.14.5 | Apache-2.0 AND MIT |
| runtime (transitive) | aiohappyeyeballs | 2.7.1 | PSF-2.0 |
| runtime (transitive) | aiosignal | 1.4.0 | Apache-2.0 |
| runtime (transitive) | attrs | 26.1.0 | MIT |
| runtime (transitive) | frozenlist | 1.8.0 | Apache-2.0 |
| runtime (transitive) | idna | 3.21 | BSD-3-Clause |
| runtime (transitive) | multidict | 7.2.1 | Apache-2.0 |
| runtime (transitive) | propcache | 0.5.4 | Apache-2.0 |
| runtime (transitive) | typing_extensions | 4.16.0 | PSF-2.0 |
| runtime (transitive) | yarl | 1.25.1 | Apache-2.0 |
| dev | pytest | 9.2.0 | MIT (deps: iniconfig MIT, pluggy MIT, packaging Apache-2.0 OR BSD-2-Clause, Pygments BSD-2-Clause, colorama BSD) |
| optional (`grpc` extra) | grpcio | 1.86.0 | Apache-2.0 |
| optional (`grpc` extra) | protobuf | 7.36.2 | BSD-3-Clause |
| dev | grpcio-tools | 1.86.0 | Apache-2.0 (code generation only; the generated `synthetic_wire_pb2.py` is kept in the source tree) |
| dev | ruff | 0.17.6 | MIT |
| dev | mypy | 2.4.1 | MIT (deps: mypy_extensions MIT, pathspec MPL-2.0, librt MIT, ast_serialize MIT) |

All runtime licenses are permissive and compatible with either MIT or Apache-2.0 for this
project. No copyleft code ships in the runtime closure. pathspec (MPL-2.0) is a dev-tool
dependency only.
