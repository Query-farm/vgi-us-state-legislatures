<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query US State Legislators, Elections, Bills and Votes in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-us-state-legislatures/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-us-state-legislatures/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-us-state-legislatures/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-us-state-legislatures?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/us-state-legislatures/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-us-state-legislatures</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

The legislatures of the 50 states, the District of Columbia and Puerto Rico as SQL: every current
and former state legislator Open States tracks, their terms and committee assignments, candidate-level
state legislative election returns since 1967, Shor-McCarty ideology scores, and (with a free Open
States API key) live bills, roll-call votes, sessions and hearings. Most of the catalog needs no
account: open datasets are downloaded on first use and cached.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/us-state-legislatures/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'us_statelegs' AS us_statelegs (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-us-state-legislatures@v0.2.0 vgi-us-statelegs-worker'
);

-- Identifiers for Nebraska and North Carolina
SELECT state, state_fips, jurisdiction_id
FROM us_statelegs.main.states
WHERE state IN ('NE', 'NC')
ORDER BY state;

-- Party balance of the sitting North Carolina General Assembly by chamber
SELECT chamber, party, count(*) AS members
FROM us_statelegs.main.legislators(state := 'NC', current := true)
GROUP BY ALL
ORDER BY chamber, members DESC;

-- Ohio legislators who served in both chambers
SELECT person_id, name, count(DISTINCT chamber) AS chambers
FROM us_statelegs.main.legislator_roles(state := 'OH')
GROUP BY ALL
HAVING count(DISTINCT chamber) > 1
ORDER BY name
LIMIT 20;
```

## Documentation

- **[Orchard: Query US State Legislators, Elections, Bills and Votes](https://query.farm/products/orchard/connectors/us-state-legislatures/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/us-state-legislatures/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check        # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
make test-unit    # pytest only
make test-sql     # SQL tests through DuckDB (Haybarn's sqllogictest runner)
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
