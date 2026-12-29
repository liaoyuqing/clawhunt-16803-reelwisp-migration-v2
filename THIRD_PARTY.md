# Third-party components and licenses (ReelWisp 16803)

All first-party content (task statement, synthetic data generator and seed, legacy
Node application, clipd/threadd/feedd reference implementation, migration logic,
tests, mutations, gates, audit scripts, documentation) is original work for this
delivery and is licensed Apache-2.0 (see LICENSE / NOTICE). It may be used for AI
model training, evaluation, modification and redistribution. Third-party packages
and container images are **not** relicensed; they remain under their own licenses
and are used as unmodified dependencies.

## Container images (pinned tags)

| Image | Role | Upstream | License |
|---|---|---|---|
| python:3.11-slim | app, dbinit, grader base | https://hub.docker.com/_/python | PSF-2.0 |
| node:18-bookworm-slim | legacy Node/Express base | https://hub.docker.com/_/node | MIT (+ Debian components) |
| mysql:8.0 | legacy relational database (separate container) | https://hub.docker.com/_/mysql | GPL-2.0 (server) |
| postgres:18-alpine | new relational database (separate container) | https://hub.docker.com/_/postgres | PostgreSQL License |
| kithbloom/kafka39:1.0.0 | Kafka 3.9 KRaft broker (separate container) | local image derived from Apache Kafka 3.9 | Apache-2.0 |

MySQL 8.0 is run as an unmodified, separate container process (GPL-2.0); our code
does not link against MySQL server code. The Node/Python clients are separate
packages under their own permissive licenses.

## Python packages

| Package | Version | License | Source |
|---|---|---|---|
| fastapi | 0.115.6 | MIT | https://pypi.org/project/fastapi/ |
| uvicorn | 0.34.0 | BSD-3-Clause | https://pypi.org/project/uvicorn/ |
| psycopg (binary) | 3.2.3 | LGPL-3.0-only | https://pypi.org/project/psycopg/ |
| PyMySQL | 1.1.1 | MIT | https://pypi.org/project/PyMySQL/ |
| confluent-kafka | 2.6.1 | Apache-2.0 (bundles librdkafka, BSD-2-Clause) | https://pypi.org/project/confluent-kafka/ |
| pytest | 8.3.4 | MIT | https://pypi.org/project/pytest/ |
| requests | 2.32.3 | Apache-2.0 | https://pypi.org/project/requests/ |

## Node packages

| Package | Version | License | Source |
|---|---|---|---|
| express | 4.21.2 | MIT | https://www.npmjs.com/package/express |
| mysql2 | 3.11.5 | MIT | https://www.npmjs.com/package/mysql2 |

## Runtime

| Component | Version | License | Source |
|---|---|---|---|
| Python | 3.11 | PSF-2.0 | https://www.python.org/ |
| Node.js | 18 | MIT | https://nodejs.org/ |
| PostgreSQL | 18 | PostgreSQL License | https://www.postgresql.org/about/licence/ |
| Apache Kafka | 3.9 | Apache-2.0 | https://kafka.apache.org/ |
| MySQL | 8.0 | GPL-2.0 | https://www.mysql.com/ |

No GPL/AGPL code from third parties was copied into, linked with, or mixed into the
first-party source. License texts are available from each upstream project; the
repository does not redistribute the packages themselves (images/packages are
fetched at build time from their official registries).
