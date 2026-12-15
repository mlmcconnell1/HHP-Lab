# HHP-Lab codebase structure

Reviewed on 2026-10-20 against source revision `900a29f` (`Added agentenv support`).

This document describes the implementation present in the repository, using
Elements structural inspection, the tracked file inventory, architecture policy,
and direct source review. It is a navigation and architecture reference, not a
proposal for a future layout or a certification of all data pipelines.

## 1. Purpose and execution model

HHP-Lab is a Python library and command-line application for constructing and
analyzing homelessness and housing-precarity datasets. It combines HUD
homelessness counts and housing inventories with Census demographic estimates,
geographic boundaries, population denominators, rent series, and external
covariates. Its central products are geographically and temporally aligned
panels, together with metadata explaining how those panels were produced.

The implementation is a single installable Python package, `hhplab`, organized
into domain packages and orchestration layers. There is no declared web-server
entry point in the packaging configuration. Interactive maps are generated using
Folium; statistical and report workflows produce files rather than serving an
application.

[pyproject.toml](../pyproject.toml) declares Python 3.12+, Hatchling packaging,
project version `0.1`, and one console script:

```text
hhplab → hhplab.cli.main:app
```

The main runtime dependencies are pandas, NumPy, PyArrow, GeoPandas, Shapely,
pyproj, rasterio, HTTPX, Typer, Pydantic, PyYAML, Folium, spreadsheet readers, and
ipumspy. Optional `analysis` dependencies add matplotlib, SciPy, and statsmodels;
the `dev` extra includes pytest, pytest-httpx, Ruff, SciPy, and statsmodels.
`uv.lock` records the dependency resolution.

## 2. Repository map

| Location | Current responsibility |
| --- | --- |
| [`hhplab/`](../hhplab) | Installable implementation: CLI, domain logic, orchestration, storage, and analysis. |
| [`tests/`](../tests) | Centralized unit, integration, CLI, contract, and architecture tests. |
| [`recipes/`](../recipes) | YAML build specifications, including worked examples and named research cohorts. |
| [`scripts/`](../scripts) | Command-line wrappers for result workflows implemented inside the package. |
| [`report_src/`](../report_src) | Tracked report HTML and Python sources for statistics, maps, and figures. |
| [`HHP-Lab-manual/`](../HHP-Lab-manual) | Operational manual, CLI/API references, methodology, and workflow documentation. |
| [`devdocs/`](../devdocs) | Design notes, source contracts, migration notes, and research findings. These include historical plans, so source code takes precedence for current ownership. |
| `devdocs-old/`, `background/` | Historical development and background material. |
| `docs/` | This current-state structural review. |
| `data` | A tracked symbolic link in this checkout, rather than a regular repository data directory. Runtime asset location is configurable. |
| `outputs/` | Default generated-output location; its existence and contents depend on local configuration and executed workflows. |
| [`architecture_layers.toml`](../architecture_layers.toml) | Executable dependency-direction and module-ownership policy. |
| `.elements/` | Generated structural observations, persistent identities, and architecture governance records. |
| `.beads/` | Work tracking and dependency metadata. |
| `.agents/`, `.agentenv/`, `agentenv/`, `agentenv.toml`, `AGENTS.md` | Agent tooling and repository work instructions. |

The tracked inventory at review time contains 360 Python files under `hhplab`,
152 `tests/test_*.py` files, and 54 YAML recipes under `recipes`. These are file
counts, not counts of executable features or individual test cases.

## 3. Architectural layers and dependency direction

The repository explicitly defines five layers, from lowest to highest:

```text
interface       CLI registration, options, presentation
    ↓
application     recipes, panels, analysis, results, visualization, diagnostics
    ↓
domain          sources, geographies, crosswalks, covariate operations
    ↓
infrastructure  registries and persistence
    ↓
contracts       schemas, naming rules, configuration and path contracts
```

Higher layers may import lower layers; this is an allowed dependency direction,
not a requirement to call through each intermediate layer. The policy assigns
layers to packages and then refines individual modules where necessary. For
example, `storage.config` and `storage.paths` belong to contracts, whereas
`storage.provenance` and `storage.raw_snapshot` belong to infrastructure.
Similarly, curated naming policy is a contract, while migration and curated
schema inspection are application operations.

[tests/test_architecture_layers.py](../tests/test_architecture_layers.py)
parses imports and checks that every production module has an assigned layer,
that upward dependencies match the exact exception list, that selected widely
used contract modules retain narrow dependencies, and that designated package
facades do not own implementation classes or functions.

There are two explicitly retained upward edges:

- `sources.census.pep.pep_diagnostics → diagnostics.coverage`
- `sources.zori.zori_diagnostics → diagnostics.coverage`

These are existing policy exceptions, not newly discovered violations. The
policy also permits same-layer dependencies; it does not claim complete
independence between domain packages.

## 4. Main package responsibilities

### 4.1 CLI: `hhplab/cli`

[main.py](../hhplab/cli/main.py) constructs the Typer application, handles the
version and non-interactive options, checks the working-directory context, and
delegates command registration to
[commands.py](../hhplab/cli/commands.py).

The command implementation is divided by operation:

- `ingest/`: provider and product ingestion, including Census, HUD, rent,
  demographic, climate, election, and incarceration inputs.
- `generate/`: crosswalks, metro/MSA definitions and boundaries, and sanctuary
  geography products.
- `build_cmds/`: recipe execution/export, registered result workflows, and
  specialized materializations such as MEDSL, PRISM, and urban fraction.
- `list/` and `show/`: discovery, source/measure metadata, and findings.
- `validate/`, `diagnostics/`, and `status.py`: schema/layout checks, coverage
  diagnostics, and local readiness reports.
- `migrate/` and `registry/`: curated-layout migration and registry rebuilding.
- `aggregate_cli.py`, `analyze.py`, and `panel.py`: aggregation, statistical
  analysis, and panel inspection surfaces.
- `shared/`: output and boundary helpers reused by command implementations.

Machine-readable output and non-interactive execution are important interfaces
for automation. JSON behavior has dedicated tests, but this review does not
assert that every individual command exposes identical output options.

### 4.2 Provider-owned sources: `hhplab/sources`

Source-specific acquisition, parsing, normalization, and aggregation generally
live with the provider that owns the data. Geometry acquisition is the notable
separate concern: canonical boundary implementations live under
`geographies/boundaries`.

| Package | Main implementation responsibilities |
| --- | --- |
| `sources/census/acs` | ACS5 and ACS1 variable registries, county/metro ACS1 ingestion, tract population, ACS aggregation, translation, and small-area estimation. |
| `sources/census/pep` | County population ingestion, target-geography aggregation, metro operations, and population diagnostics. |
| `sources/census/ingest` | Decennial tract population and PL 94-171 block population products. |
| `sources/census/api.py` | Shared Census API support. |
| `sources/hud/pit` | HUD PIT acquisition/parsing, vintage registry, vintage comparisons, QA, and metro/MSA rollups. |
| `sources/hud/hic` | Housing Inventory Count acquisition, parsing, and coverage handling. |
| `sources/zori` | Zillow rent ingestion, weighting, aggregation, diagnostics, and metro support. |
| `sources/bls` | CPI and LAUS acquisition/series support, plus the QCEW source contract. |
| `sources/cdc` | Overdose data operations and source contract. |
| `sources/doj` | Sanctuary designation acquisition, contracts, geographic matching, and materialization. `sanctuary.py` exposes the established API. |
| `sources/medsl` | County election-return ingestion and political-leaning materialization. |
| `sources/prism` | Climate ingestion, temperature handling, and materialization. |
| `sources/vera` | Incarceration ingestion and canonical source contract. |
| `sources/irs`, `sources/mpi`, `sources/saiz`, `sources/census/bps` | Provider-specific contracts consumed by the covariate and result-workflow layers. |

Not every provider directory is a complete independent downloader. Some define
contracts for data handled through shared covariate machinery. Source URL and
coverage modules centralize acquisition metadata and availability rules.

### 4.3 Covariates: `hhplab/covariates`

[catalog.py](../hhplab/covariates/catalog.py) defines `CovariateSourceSpec` and
the source catalog. Each specification carries provider/product identifiers,
native geography, year coverage, required columns, measure columns,
aggregation semantics, alignment guidance, and source references.

The catalog includes housing, eviction, labor-market, migration, health,
incarceration, policy, climate, and other explanatory variables. It is broader
than the headline PIT/ACS/PEP/ZORI panel inputs.

`ingest.py`, `aggregate.py`, and `frame_adapters.py` provide shared operations
around those contracts. The catalog distinguishes extensive sums,
population-weighted intensive measures, and rates. Consequently, adding a
measure is more than adding a column: its geography, temporal meaning, and
aggregation rule must also be defined.

### 4.4 Geography and crosswalks: `hhplab/geographies`

This package owns the interpretation and transformation of spatial units:

- `boundaries/census/`: TIGER blocks/counties/tracts, urban areas, tract
  relationships, and NHGIS boundary ingestion.
- `boundaries/hud/`: HUD Exchange and Open Data boundary acquisition.
- `coc/`: CoC I/O, normalization, validation, and Connecticut planning-region
  handling.
- `gf_metro/`: metro definitions, I/O, boundaries, validation, and source-specific
  metro operations. The directory retains its historical name even though the
  canonical metro universe is now based on Census delineations and Glynn/Fox is
  a subset profile.
- `msa/`: official MSA definitions, boundaries, selection, coverage, crosswalks,
  validation, I/O, and unemployment support.
- `xwalks/`: tract and county crosswalk construction, tract-mediated allocation,
  crosswalk application, diagnostics, and urban-fraction calculations.
- `analysis.py` and `census/regions.py`: shared geographic identifiers and
  Census-region contracts.

`coc`, `metro`, and `msa` remain distinct analysis-geography surfaces. CoCs use
explicit boundary vintages; metro and MSA products use definition versions.
County, tract, and block units also appear as native inputs and intermediate
geographies. A common spatial label does not make vintages interchangeable.

Cross-era tract analysis requires explicit handling of decennial geography.
The recipe file-set and transform-set models encode year segments rather than
assuming one crosswalk applies to every year. Connecticut county/planning-region
alignment is also handled explicitly in geographic and recipe operations.

### 4.5 Recipe orchestration: `hhplab/recipe`

Recipes are the supported general end-to-end build surface. Their implementation
separates declarative validation, planning, readiness inspection, execution, and
artifact recording:

1. `loader.py` reads a recipe into the Pydantic models in `recipe_schema.py`.
   `schema_common.py` and `year_spec.py` define shared geometry and year syntax.
2. `adapters.py` defines dataset and geometry adapter registries. Default
   adapters connect recipe declarations to the package's supported products.
3. `planner.py` resolves dataset years, segmented file sets, transforms, and
   ordered tasks into an `ExecutionPlan`.
4. `preflight/` checks adapter support, paths, schemas, provenance, temporal
   alignment, transforms, selectors, and specialized output prerequisites
   without executing the build.
5. `executor/` runs the resolved operations and assembles/persists outputs.
6. `cache.py`, `manifest.py`, and executor manifest/persistence modules support
   reuse and reproducibility records.

The schema supports materialize, resample, small-area-estimate, and join steps.
It also includes policies and output specifications for panels, maps,
containment, MSA/CoC panels, coverage, fractional rollups, and cohort selection.

The executor is split into focused modules for inputs, transforms, resampling,
population, panel assembly, panel policies, containment, MSA/CoC panels,
manifests, and persistence. `executor/core.py` owns shared execution types such
as `ExecutionContext`, `PipelineResult`, `StepResult`, and `ExecutorError`.
Unlike many passive package initializers, `executor/__init__.py` still contains
the orchestration implementation as well as re-exports. It should not be read
as merely an import facade.

### 4.6 Panels: `hhplab/panel`

The panel package assembles and validates analysis tables:

- `assemble.py` contains the retained `build_panel`/`save_panel` path and loaders
  for PIT, HIC, ACS, ACS1, LAUS, rent, boundaries, and derived fields.
- `finalize.py` handles canonical ordering/types and alignment/boundary fields.
- `policies.py` defines alignment policy.
- `zori_eligibility.py` makes rent coverage/eligibility decisions explicit.
- `enrich.py`, `inspect.py`, and `panel_diagnostics.py` support enrichment and
  inspection.
- `conformance.py` defines `PanelRequest`, structured findings/reports, and a
  registry of conformance checks.

Conformance checks cover requested years, measure/schema contracts, rent
columns, temporal variation, missingness, per-year completeness, eligibility,
PIT/population plausibility, geography counts, balance, and year gaps.
`PanelRequest` carries the requested measure columns so non-ACS panels need not
be judged against the default ACS schema.

The retained direct assembly path and recipe executor's panel assembly are
both present. Tests mark some cases as `legacy_build_path`; their existence
does not make the legacy path the preferred general orchestration API.

### 4.7 Analysis and reproducible results

`hhplab/analysis` implements general panel analysis. Responsibilities are split
across inspection, correlation, model/design construction, estimation,
regression, lagged associations, inference statistics, resampling,
instrumental-variable procedures, contracts, and persistence.

The public operations include descriptive summaries, correlations, regression,
and lagged associations. Supporting implementations include OLS, 2SLS,
clustered inference, permutation procedures, wild cluster bootstrap, and
Anderson–Rubin confidence sets. `analysis/analyze.py` retains the historical
import surface while implementations reside in the focused modules.

`analysis/persistence.py` records analysis artifacts and manifest information.
The CLI includes a ledger surface for discovering recorded analyses.

`hhplab/results` is a separate application-level concern: named research
workflows and findings. `results/workflows/` contains panel builders and
robustness analyses for such topics as rent/population composition, eviction,
housing supply, migration, labor markets, subsidized housing, overdose,
sanctuary policy, and incarceration. `results/findings.py` manages finding
sidecars. The `RESULT_WORKFLOWS` registry in
`cli/build_cmds/results.py` exposes named reproductions through the CLI.

The corresponding files in `scripts/` are wrappers around these package-owned
implementations. `report_src/` then provides presentation-specific report code;
its generated figures go under `outputs/report_src/figs/` according to its
README.

### 4.8 Contracts, storage, registries, and diagnostics

| Package | Responsibility |
| --- | --- |
| `schema/` | Canonical column lists, artifact contracts, measure definitions, population lineage, and structured contract findings. |
| `artifacts/naming/` | Deterministic names for geography, sources, crosswalks, panels, rents, covariates, definitions, and analysis artifacts. `naming.py` assembles the established public surface. |
| `artifacts/curated/` | Curated-layout policy, schema inspection, and migration tooling. |
| `storage/` | Root configuration, path construction, Parquet provenance, and raw-source snapshots. |
| `registry/` | Boundary/source registries, registry schema, and boundary differences. |
| `diagnostics/` | Coverage analysis and status scans separated into geography, homelessness, sources, prerequisites, recipes, and reporting. |
| `measures/` | Transitional ACS compatibility exports and reusable measure/crosswalk attribution diagnostics. |
| `viz/` | Folium map generation. |

Canonical schemas are code-level contracts, not just documentation tables.
`ArtifactContract` specifies required columns, canonical measures, lineage
measures, and drift-prone columns. Validation produces structured findings.

Storage roots are resolved from CLI overrides, environment, repository
configuration, user configuration, and defaults, in that order. Defaults are
`<project_root>/data` for the asset store and `<project_root>/outputs` for build
outputs. Relative paths are interpreted in the context of their configuration
source. The local `data` symlink and configuration must therefore be considered
when diagnosing actual file locations.

`storage/provenance.py` defines `ProvenanceBlock`,
`write_parquet_with_provenance`, and provenance reading. Embedded Parquet
metadata uses the `hhplab_provenance` key and can describe geographic vintages,
source vintages, weighting, definition versions, creation time, package version,
and additional fields. Recipe and analysis manifests complement this embedded
metadata with workflow-level records.

`storage/raw_snapshot.py` preserves downloaded files and API snapshots. Its
API snapshot convention includes response NDJSON, request JSON, and manifest
JSON; file snapshots include hashes and sizes. This is distinct from curated
data and derived outputs.

## 5. End-to-end data flow

```mermaid
flowchart TD
    A[Provider files and APIs] --> B[Source and boundary ingestion]
    B --> C[Raw snapshots and curated artifacts]
    D[YAML recipe] --> E[Schema validation and adapter resolution]
    E --> F[Execution plan and preflight]
    C --> F
    F --> G[Materialize, resample, estimate, and join]
    H[Geography definitions and crosswalks] --> G
    G --> I[Panel policies, finalization, and conformance]
    I --> J[Outputs with provenance and manifests]
    J --> K[Analysis and named result workflows]
    K --> L[Tables, findings, figures, and reports]
```

This is the principal workflow, not a requirement that every command traverses
every box. Standalone aggregation, map generation, inspection, and specialized
result workflows have their own entry points.

Several distinctions are central to correctness:

- Source reference year, release/vintage, boundary vintage, and geography
  definition version are separate concepts.
- ACS5 tract-derived and ACS1 county/metro-native products have different
  registries and measure contracts.
- Counts, weighted means, rates, and medians require different treatment.
- A missing local artifact is different from a year outside upstream coverage.
- Static input broadcasting and temporal alignment are subject to explicit
  recipe checks and policies.
- Spatial coverage and crosswalk weight diagnostics are part of the output's
  interpretation, not merely implementation details.

## 6. Compatibility surfaces still present

The package has undergone ownership changes without removing all historical
imports. A directory listing alone can therefore overstate duplication:

| Historical surface | Current implementation owner |
| --- | --- |
| Root attributes such as `hhplab.paths`, `hhplab.naming`, `hhplab.metro` | Lazy mappings in `hhplab/__init__.py` to storage, artifacts, and geography modules. |
| `hhplab.analysis_geo` | `hhplab.geographies.analysis`. |
| `sources/census/census/api.py` | `sources/census/api.py`. |
| `sources/census/census/ingest/` | Canonical Census data ingestion or `geographies/boundaries/census/ingest`, depending on the product. |
| `sources/hud/hud/` | `geographies/boundaries/hud/`. |
| `sources/medsl/medsl/` | `sources/medsl/`. |
| `analysis/analyze.py` | Focused analysis implementation modules. |
| `measures/` ACS exports | Census ACS provider implementation. |
| `scripts/` result entry points | `results/workflows/`. |

Tests explicitly check canonical ownership and continued callable imports for
several of these paths. New implementation work should identify the canonical
owner rather than infer ownership from a legacy import name.

## 7. Tests and development controls

Tests are concentrated under `tests/`, rather than colocated with each package.
The suite covers provider parsing/ingestion, geography operations, crosswalks,
measure calculation, panel assembly/conformance, recipes and adapters, storage,
naming, provenance, retention, CLI output, analysis, and named result workflows.

Structural tests additionally check package surfaces, provider nesting,
source entry points, naming/analysis module boundaries, and executor submodule
imports. Fixture directories include small recipe examples and offline CSV
inputs. The pytest configuration declares `slow` and `legacy_build_path`
markers. Ruff targets Python 3.12 with a 100-character line limit and the
configured error, import, upgrade, and bugbear rule families.

Useful existing commands include:

```bash
uv run pytest tests/test_architecture_layers.py
uv run pytest tests/test_provider_nesting_boundaries.py tests/test_package_surfaces.py
uv run hhplab --non-interactive status --json
uv run hhplab validate curated-layout
uv run hhplab build recipe-preflight --recipe recipes/examples/coc-pit-hic-2010-2024.yaml --json
elr scaffold --repo . --check
elr summary --repo . --scope production
elr cycles --repo . --scope production
```

These commands serve different purposes: static architecture checks do not
validate downloaded data, and recipe preflight does not execute a build.

## 8. Structural observations and review limits

Elements' production summary identifies the principal code roots as `hhplab`,
`scripts`, and `report_src`. Its effective-architecture projection reports
378 production files, 4,921 nodes, and 5,350 edges, with zero detected cycles.
These are extractor/projection metrics, not a raw filesystem inventory; they
must not be equated with the 360 tracked Python paths under `hhplab` alone.

The summary highlights naming, schema columns, and storage paths as broadly
depended-on modules. That concentration is consistent with their role as
shared contracts and with the explicit dependency restrictions in
`architecture_layers.toml`. Changes there can affect ingestion, recipes,
panels, and the CLI simultaneously.

The primary organizational features are clear provider ownership, explicit
geographic identity, declarative recipe orchestration, reusable artifact
contracts, and recorded lineage. The main navigation complications are the
retained compatibility surfaces, separate legacy and recipe panel paths, and
the substantial orchestration still housed in the executor initializer.
These are descriptions of the present structure, not findings that those
features are defective.

Validation performed for this review:

- Inspected the Elements scaffold and refreshed generated structural artifacts.
- Inspected the production summary and cycle report; both reported current
  source snapshots, and the cycle report contained no cycles.
- Ran the architecture-policy suite: **394 tests passed**.
- Reviewed source entry points, package ownership, recipe and panel contracts,
  storage/provenance, analysis surfaces, and tracked repository layout.

The existing `.venv` did not have pytest installed. The architecture suite was
therefore run with `uv run --no-project --with pytest python -m pytest -q
tests/test_architecture_layers.py`, using an isolated pytest environment. The
broader import/runtime suites and data builds were not run. No claim is made
about current external API availability, local dataset completeness, full-suite
success, or statistical validity of individual research findings. Elements'
cycle result is evidence about its static graph, not proof that every possible
dynamic import path is acyclic.

## 9. Suggested reading paths

For a build issue, begin with `cli/build_cmds/recipe.py`, then follow
`recipe/loader.py`, `recipe/planner.py`, `recipe/preflight/`, and the relevant
executor module. For a new source or measure, begin with its provider contract
and registry, then inspect its adapter and schema requirements. For a geographic
allocation question, begin with the relevant geography definition and
`geographies/xwalks/`, then inspect recipe transform/resampling logic.

For a panel correctness question, read `schema/columns.py`, `panel/policies.py`,
`panel/finalize.py`, and `panel/conformance.py` alongside the producing recipe.
For an analysis question, start with the public functions exported from
`analysis/analyze.py` and follow their focused implementation modules. For a
specific published result, start with the CLI result-workflow registry,
`results/workflows/`, and its associated `devdocs` findings.

The [manual](../HHP-Lab-manual/HHP-Lab-Manual.md) supplies operational detail;
the [README](../README.md) supplies the broad product orientation;
the [architecture policy](../architecture_layers.toml) supplies enforceable
ownership constraints.
