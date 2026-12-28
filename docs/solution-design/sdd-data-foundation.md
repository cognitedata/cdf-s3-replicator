# SOLUTION DELIVERY DOC / Moderna - ❌ Needs PM Input (data foundation)

> **NOT SUPPORT-READY** — missing: production config and admin persona group. Do not treat
> this document as a complete handover until those gaps are closed.

> **Scope note.** This repository is an **application** (a Python service that replicates CDF Data Modeling instances to Amazon S3), not a Cognite Toolkit project: it has no `cdf.toml`, no `config.<env>.yaml` and no Toolkit modules. Sections that depend on Toolkit resources are marked `Not applicable` or left as gap lines. The gate was overridden by the user on 2026-12-28.

## Document metadata

| Field | Value |
|---|---|
| Generated | 2026-12-28 by cdf-handover. Edits to this file are overwritten: fill gaps in the README or `.support/handover-inputs.yaml` and re-run |
| Document | `docs/solution-design/sdd-data-foundation.md` (git root) |
| Source commit | `c0db39eb233f9a9d28118051adf69f889e07961c` (`support-handover`) |
| Toolkit version | Not applicable — no `cdf.toml` (application repository) |
| Production CDF project | ❌ Needs SA Input |
| Resource inventory | No Toolkit modules or `environment.selected` in this repo. Components of the application itself are listed in [2.3 Component Overview](#23-component-overview) |
| Audit / exceptions | none in repo |
| Contributors | DE: Vignesh M B <!-- source: .support/handover-inputs.yaml:7 --> |

### Who to page now

| When | Page | Source |
|---|---|---|
| During hypercare (❌ Needs PM Input–❌ Needs PM Input) | ❌ Needs PM Input | handover-inputs |
| After ❌ Needs PM Input | ❌ Needs PM Input + [admin groups](#210-support-access-and-permissions) | handover-inputs + YAML |
| Customer | ❌ Needs PM Input | handover-inputs |

### Triage

| Symptom | Look first | Then |
|---|---|---|
| Missing / stale / wrong data | [Operations documents](#operations-documents), [Rerun / retrigger](#rerun--retrigger), [Backfill](#backfill) | Workflow executions, transformation jobs |
| Pipeline / extractor down | [Operations documents](#operations-documents) | Customer IT if on-prem |
| Cannot access CDF / groups | [Support access](#210-support-access-and-permissions) | ❌ Needs PM Input |
| Toolkit deploy / rollback failed | [Redeploy prod](#redeploy-prod), [Rollback](#rollback) | Git host / environment protection |

## Solution Details

| Field | Value |
|---|---|
| Customer | Moderna <!-- source: .support/handover-inputs.yaml:14 --> |
| Solution type | CDF <-> S3 Data Replicator <!-- source: .support/handover-inputs.yaml:18 --> |
| Location | ❌ Needs PM Input |
| Product owner | ❌ Needs PM Input |
| Industry vertical | ❌ Needs PM Input |

## 1. Solution Definition

### 1.1 Description

#### Vision

The CDF S3 Data Modeling Replicator uses the Cognite Data Fusion APIs to stream Data Modeling instances to Amazon S3 in Delta Lake format, optimized for Tableau and BI tools. <!-- source: README.md:3 -->

It provides incremental, cursor-based sync with automatic recovery; explicit data model versions in S3 paths; a Tableau-optimized publish layer of stable Parquet files; automatic schema evolution handling; remote configuration via CDF extraction pipelines; and sync state kept in CDF RAW so the service can be stopped and restarted without data loss. <!-- source: README.md:46-56 -->

#### User Stories

❌ Needs PM Input

### 1.2 Acceptance Criteria

#### Functional Criteria

❌ Needs PM Input

#### Non Functional Criteria

| # | Requirement | Acceptance criterion | How to verify | Status |
|---|---|---|---|---|
| NF1 | Resumable sync | The service can be stopped and restarted and resumes from the checkpoint kept in CDF RAW <!-- source: README.md:56 --> | Inspect the state table in [State Management](../../README.md) (README "State Management" section) <!-- source: README.md:866-884 --> | Defined |
| NF2 | Minimum unit-test coverage | Unit-test coverage is at least 60% <!-- source: README.md:398-399 --> | CI step `coverage report --fail-under=60` <!-- source: .github/workflows/test.yaml:38 --> | Defined |

## 2. Technical Details

### 2.1 Review Summary

| Check (Support SDD template) | Section | Assessment |
|---|---|---|
| Architectural diagram of the use case components and the data flows between them | [Architecture diagram](#architecture-diagram) | Defined |
| Code is source controlled | [Source control](#source-control) | Defined |
| Development and Production environments exist and are used correctly | [Development and production environments](#development-and-production-environments) | Needs SA Input |
| CI/CD setup | [CI/CD setup](#cicd-setup) | Defined |
| Data Quality Monitoring | [Data Quality Monitoring](#data-quality-monitoring) | Needs DE Input |
| Logging | [Logging](#logging) | Needs SA Input |
| Monitoring | [Monitoring](#monitoring) | Needs SA Input |
| User/Service Monitoring | [User/Service Monitoring](#userservice-monitoring) | Needs SA Input |
| Metrics | [Metrics](#metrics) | Needs SA Input |
| Open ID Connect is used | [OpenID Connect](#openid-connect) | Defined |

| Audit report | Go-live status | Summary |
|---|---|---|
| None in repo (`docs/production-readiness/audit.md` does not exist) | ❌ Needs SA Input | ❌ Needs SA Input |

#### Architecture diagram

**Assessment:** Defined

The README holds a system diagram ([assets/architecture.jpg](../../assets/architecture.jpg)) <!-- source: README.md:61 --> and an ASCII version: CDF Data Modeling API → (Sync API) → CDF S3 Replicator service (`DataModelingReplicator`: cursor management, schema evolution, Delta Lake writer) → Amazon S3 (raw Delta layer and publish Parquet layer) → BI tools. <!-- source: README.md:62-97 --> The S3 folder layout is in README "S3 Data Structure". <!-- source: README.md:99-124 --> The README's AWS infrastructure sketch is ECS Fargate + ECR + Secrets Manager + CloudWatch + S3. <!-- source: README.md:126-145 -->

#### Source control

**Assessment:** Defined

Hosted on GitHub, repository `cognitedata/cdf-s3-replicator` (remote `origin`); default branch `main`. <!-- source: .git/config:9 --> Code owners are declared in [CODEOWNERS](../../CODEOWNERS) (three individual GitHub handles; confirm they are still current). <!-- source: CODEOWNERS:8-10 -->

#### Development and production environments

❌ Needs SA Input

Repo evidence (not enough to confirm a production project):

- The application has a `dev` and a `prod` mode selected by `APP_ENV`. <!-- source: README.md:214 --> <!-- source: cdf_s3_replicator/data_modeling.py:105-116 -->
- CI uses GitHub environments `CI` (tests) and `CD` (publishing). <!-- source: .github/workflows/test.yaml:14 --> <!-- source: .github/workflows/release.yml:26 -->
- Only `dev` Pulumi stack files are tracked: `infra/platform/secrets/Pulumi.dev.yaml`, `infra/platform/application-assets/Pulumi.dev.yaml`, `infra/application/Plumi.dev.yaml`. The README refers to `Pulumi.prod.yaml` files that are not in the repo. <!-- source: README.md:416 --> (The Pulumi stack files under `infra/platform/` were not read by cdf-handover.)
- No CDF project names (dev or prod) are recorded anywhere in the repo.

#### CI/CD setup

**Assessment:** Defined

GitHub Actions in `.github/workflows/`:

| Workflow | Trigger | What it does |
|---|---|---|
| [test.yaml](../../.github/workflows/test.yaml) | PR to `main`, manual | Unit tests with coverage on Python 3.12, fails under 60% <!-- source: .github/workflows/test.yaml:3-38 --> |
| [codestyle.yml](../../.github/workflows/codestyle.yml) | PR to `main` | `pre-commit run --all-files` <!-- source: .github/workflows/codestyle.yml:30-31 --> |
| [integration_tests.yml](../../.github/workflows/integration_tests.yml) | PR to `main`, manual, called by release | Integration tests against a real CDF project and S3 bucket, using `CI` environment variables and secrets <!-- source: .github/workflows/integration_tests.yml:3-51 --> |
| [build.yml](../../.github/workflows/build.yml) | PR to `main`, called by release | Reads the version from `pyproject.toml`, builds Linux binary and Docker image, checks whether tag `v<version>` already exists <!-- source: .github/workflows/build.yml:3-31 --> |
| [release.yml](../../.github/workflows/release.yml) | Push to `main` | Build + integration tests, then (environment `CD`, only if the version tag does not exist) pushes the Docker image to Docker Hub and creates the GitHub release with the Linux binary <!-- source: .github/workflows/release.yml:3-72 --> |
| [security.yaml](../../.github/workflows/security.yaml) | Push / PR to `main`, weekly (Sunday 01:30) | CodeQL for Python, `pip-audit`, `safety`, `bandit` <!-- source: .github/workflows/security.yaml:3-66 --> |
| [pr.yaml](../../.github/workflows/pr.yaml) | PR | Sets status `continuous-integration/pr-head` to success unconditionally; it does not depend on the other checks <!-- source: .github/workflows/pr.yaml:14-22 --> |

**No workflow in this repo deploys to AWS.** The README says to build your own deployment workflow around the Pulumi code in `infra/`. <!-- source: README.md:574 --> Each Pulumi project has a `deploy.sh` that runs `pulumi $PULUMI_ACTION` against stack `cognite/$INT_DATA_HUB_ENVIRONMENT`; the pipeline that sets those variables is not in this repo. <!-- source: infra/application/deploy.sh:6-11 -->

Naming convention: no `naming-convention-check.yml` or `check_naming.py` in the repo (not a Toolkit project).

#### Data Quality Monitoring

❌ Needs DE Input

#### Logging

❌ Needs SA Input

Repo evidence:

- The service logs to the console (root level DEBUG; `botocore` and `urllib3` set to WARNING). <!-- source: cdf_s3_replicator/log_config.py:3-19 --> <!-- source: cdf_s3_replicator/data_modeling.py:98-99 -->
- The ECS task ships container logs to CloudWatch log group `/cognite/cdf-s3-replicator` (retention 30 days), stream prefix `cdf`. <!-- source: infra/platform/application-assets/index.ts:127-130 --> <!-- source: infra/application/index.ts:121-128 -->
- README log queries for "Cycle finished", "ERROR" and "cursor expired". <!-- source: README.md:808-826 -->

#### Monitoring

❌ Needs SA Input

Repo evidence: the README shows example CloudWatch dashboard and alarm commands (CPU, failed task count). <!-- source: README.md:742-806 --> No alarm or dashboard resources are defined in `infra/`. The EC2 start-up script configures a Dynatrace OneAgent (host group `CDF-S3-Replicator`), but the active ECS Fargate stack does not. <!-- source: infra/application/app-startup-script.sh:27-36 -->

#### User/Service Monitoring

❌ Needs SA Input

#### Metrics

❌ Needs SA Input

Repo evidence: a Prometheus `Metrics` class defines counters `upserts_processed`, `datapoints_written` and `eventhub_messages_submitted`; the last two come from the earlier Fabric/Event Hub version and are not data-modeling metrics. <!-- source: cdf_s3_replicator/metrics.py:7-24 --> Where the metrics are exposed or scraped is not documented in the repo.

#### OpenID Connect

**Assessment:** Defined

The service authenticates to CDF with OAuth2 client credentials (`idp-authentication`): `COGNITE_TOKEN_URL`, `COGNITE_CLIENT_ID`, `COGNITE_CLIENT_SECRET`, `COGNITE_TOKEN_SCOPES` (variable names only). <!-- source: README.md:216-222 --> <!-- source: build/config_remote.yaml:8-14 --> The identity provider is not named in the README, so it is not named here.

### 2.2 Design Summary

#### Visualization

None in this repo. BI tools (Tableau, Power BI, Databricks, Athena, Spark, Snowflake, Statistica) read the publish layer in S3; they are outside this repo. <!-- source: README.md:664-736 -->

#### Data Model (Architecture)

Not applicable — this repo defines no CDF data model. The replicator copies whichever spaces, models, versions and views are listed under `data_modeling:` in its configuration. <!-- source: remote_config_example.yaml:15-26 --> <!-- source: cdf_s3_replicator/config.py:25-36 -->

#### Data Sources & Quality

The only data source is the CDF Data Modeling API (spaces, models, views, instances), read through the Sync API. <!-- source: README.md:62-70 --> No data quality checks are defined in the repo. Known weakness handled by the code: expired Sync cursors are detected ("cursor has expired") and the view is restarted from scratch on the next cycle. <!-- source: cdf_s3_replicator/data_modeling.py:490-548 --> <!-- source: README.md:834 -->

#### External Interfaces

| System | Direction | What crosses the boundary |
|---|---|---|
| CDF Data Modeling API | CDF → service | Model/view definitions and instances (nodes, edges) via Sync API with stored cursors <!-- source: README.md:62-70 --> |
| CDF RAW | service ↔ CDF | Sync state (cursors) in a database/table named by `COGNITE_STATE_DB` / `COGNITE_STATE_TABLE` <!-- source: README.md:224-226 --> |
| CDF extraction pipeline | CDF → service | Remote configuration, reloaded at runtime <!-- source: README.md:624-646 --> <!-- source: cdf_s3_replicator/data_modeling.py:1756-1790 --> |
| Amazon S3 | service → S3 | Raw Delta tables and publish Parquet snapshots <!-- source: README.md:99-124 --> |
| AWS Secrets Manager / SSM | AWS → service | Runtime secret (CDF credentials, S3 keys) and bucket-name parameters <!-- source: infra/application/index.ts:129-141 --> |
| Docker Hub | CI → registry | Released image `cognite/cdf-s3-replicator` <!-- source: .github/workflows/release.yml:41-45 --> |
| BI tools | S3 → BI | Read-only consumption of `publish/` Parquet files <!-- source: README.md:664-736 --> |

#### Data Processing & Transformations

Each cycle (`run()`): for every configured space/model/view the service queries CDF with the stored cursors, appends changed nodes and edges to Delta tables under `raw/`, and saves the new cursors to the RAW state store. <!-- source: cdf_s3_replicator/data_modeling.py:287-383 --> <!-- source: cdf_s3_replicator/data_modeling.py:493-625 --> Every `snapshot_interval` seconds it also rebuilds the deduplicated Parquet snapshots under `publish/` (atomic file replacement). <!-- source: cdf_s3_replicator/data_modeling.py:202-246 --> <!-- source: cdf_s3_replicator/data_modeling.py:964-1250 --> It then sleeps for the remainder of `poll_time`. <!-- source: cdf_s3_replicator/data_modeling.py:278 --> Code defaults: `poll_time` 3600 s, `snapshot_interval` 900 s, batch sizes 10 000 / 100 000 / 1 000. <!-- source: cdf_s3_replicator/config.py:9-15 --> There are no CDF transformations or workflows.

### 2.3 Component Overview

#### Generic Component(s)

| Component | Purpose | Location |
|---|---|---|
| `DataModelingReplicator` | Main loop: sync, Delta writes, publish snapshots, remote config reload | [data_modeling.py](../../cdf_s3_replicator/data_modeling.py) <!-- source: cdf_s3_replicator/data_modeling.py:63 --> |
| Config dataclasses | `extractor`, `data_modeling`, `destination.s3` settings | [config.py](../../cdf_s3_replicator/config.py) <!-- source: cdf_s3_replicator/config.py:54-59 --> |
| Entry point | `python -m cdf_s3_replicator <config>` / script `cdf-s3-replicator` | [__main__.py](../../cdf_s3_replicator/__main__.py) <!-- source: cdf_s3_replicator/__main__.py:14-33 --> <!-- source: pyproject.toml:25-26 --> |
| Metrics, logging | Prometheus counters, console logging | [metrics.py](../../cdf_s3_replicator/metrics.py), [log_config.py](../../cdf_s3_replicator/log_config.py) <!-- source: cdf_s3_replicator/metrics.py:7 --> |
| Container image | Python 3.12-slim, `uv sync`, runs with `/config/config_remote.yaml` | [build/Dockerfile](../../build/Dockerfile) <!-- source: build/Dockerfile:1-23 --> |
| Pulumi infrastructure | Secrets, ECR/S3/CloudWatch assets, ECS Fargate service | [infra/](../../infra/package.json) <!-- source: infra/application/index.ts:104-175 --> |
| Windows installer / PyInstaller spec | Legacy packaging from the earlier connector | [installer/Product.wxs](../../installer/Product.wxs), [s3_connector.spec](../../s3_connector.spec) <!-- source: s3_connector.spec:1 --> |

Other CDF applications (Flows apps, Infield / Search, Atlas agents): None in this repo (no `app.json`, `cdf_applications/` or `agents/`).

#### Data Model & Ingestion

Not applicable — no CDF spaces, containers, views, records or streams are defined here. Ingestion cadence is described under [Data Processing & Transformations](#data-processing--transformations).

#### CDF Setup

No `cdf.toml`, environment configs, access groups, security categories or location filters are managed in this repo. What the replicator needs in CDF (from the README):

- A CDF project with Data Modeling enabled. <!-- source: README.md:150 -->
- A service principal with `dataModels:read`, `dataModelInstances:read`, `raw:read`, `raw:write`, and optionally `extractionPipelines:read`. <!-- source: README.md:152-156 -->
- A RAW database and table for state (README example `s3_replicator_state` / `data_modeling_state`). <!-- source: README.md:225-226 -->
- An extraction pipeline holding the remote config (README example `s3-data-modeling-replicator`). <!-- source: README.md:151 --> <!-- source: README.md:227 -->

Client secrets: see [2.10 Support access and permissions](#210-support-access-and-permissions). Pack table: not applicable (no Toolkit modules).

#### Connectors

The replicator is registered as extractor `cdf-s3-data-modeling-replicator` ("CDF S3 Data Modeling Replicator", version 1.0.0). <!-- source: manifest.yml:36-39 --> <!-- source: manifest.yml:15-16 --> Its runtime configuration is a *remote* config: the container starts with `build/config_remote.yaml` and loads the real config from the extraction pipeline named by `COGNITE_EXTRACTION_PIPELINE`. <!-- source: build/config_remote.yaml:2-17 --> <!-- source: build/Dockerfile:23 --> The actual RAW database, table, extraction pipeline, space and model names for production are held in the runtime secret and the pipeline config, not in this repo, and no source lists them (DE to supply).

#### List of Components not managed by Cognite

❌ Needs PM Input

Repo evidence (ownership unknown): AWS account, VPC and private subnets, ECS cluster/service, ECR repository, S3 buckets, Secrets Manager secrets, CloudWatch log group, IAM user `cdf-storage-access-user`. <!-- source: infra/application/index.ts:7-9 --> <!-- source: infra/platform/application-assets/index.ts:4-130 -->

### 2.4 POC for Support - On & Offboarding

❌ Needs PM Input

### 2.5 Docs link if any

| Document | Used for |
|---|---|
| [README.md](../../README.md) | Overview, architecture, deployment, configuration, operations, troubleshooting |
| [CONTRIBUTING.md](../../CONTRIBUTING.md) | Contribution process |
| [docs_preamble.md](../../docs_preamble.md) | Extractor documentation preamble (see `manifest.yml`) <!-- source: manifest.yml:88-89 --> |
| [manifest.yml](../../manifest.yml) | Release artifacts, extractor definition and changelog |
| [config_examples/example_config.yaml](../../config_examples/example_config.yaml), [remote_config_example.yaml](../../remote_config_example.yaml) | Configuration examples |
| [infra/application/deploy.sh](../../infra/application/deploy.sh) | Pulumi deployment script |

No `operations.md`, audit report or exceptions register exists in this repo.

### 2.6 Test Plan & Results

No acceptance criterion ids are defined (see [1.2](#12-acceptance-criteria)), so checks are listed by suite. Support can re-run:

- Unit tests: `pytest tests/unit/` (CI runs `coverage run --source cdf_s3_replicator -m pytest -v tests/unit` and `coverage report --fail-under=60`). <!-- source: README.md:369-373 --> <!-- source: .github/workflows/test.yaml:34-38 -->
- Integration tests: `uv run pytest tests/integration/` with `TEST_CONFIG_PATH=tests/integration/test_config.yaml` and a real CDF project and S3 bucket (variables listed in [integration_tests.yml](../../.github/workflows/integration_tests.yml)). <!-- source: .github/workflows/integration_tests.yml:32-51 -->

No test results or sign-offs are recorded here.

### 2.7 Known issues

❌ Needs PM Input

No exceptions register or audit exists. Drift observed by cdf-handover in the repo (not approved exceptions):

- README says the deployed service uses an IAM task role and no credentials, but the ECS task definition defines only an execution role and injects `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` from the runtime secret. <!-- source: README.md:943-945 --> <!-- source: infra/application/index.ts:115 --> <!-- source: infra/application/index.ts:139-140 -->
- The application stack requires `observabilitySecretArn` from the secrets stack, but the secrets stack exports only `runtimeSecretName` and `runtimeSecretArn`. <!-- source: infra/application/index.ts:15 --> <!-- source: infra/platform/secrets/index.ts:7-8 -->
- The README's Pulumi config keys and secret/log-group names differ from the code (`privateSubnetIds` vs `privateRoutableSubnetIds`; `secrets-stack` vs `secrets-stack-name`; `assets-stack` vs `app-assets-stack-name`; `/org/…` vs `/cognite/…`). <!-- source: README.md:534-538 --> <!-- source: infra/application/index.ts:9-12 --> <!-- source: infra/platform/secrets/index.ts:4 -->
- Both Pulumi project files in `infra/application/` are named `Plumi.yaml` / `Plumi.dev.yaml` (not `Pulumi.*`).
- Two deployment paths exist in `infra/application/`: ECS Fargate (`index.ts`) and an EC2 + systemd path (`app-startup-script.sh`, `run-app-container.sh`, `cdf-s3-replicator.service`). The EC2 script exports `COGNITE_HOST` and `CDF_STORAGE_BUCKET_NAME`, which the application does not read. Which path is live is unknown. <!-- source: infra/application/run-app-container.sh:17-30 -->
- `poll_time` defaults to 3600 s in code but the README states 900 s. <!-- source: cdf_s3_replicator/config.py:14 --> <!-- source: README.md:274 -->
- `__version__` is `0.3.0` while `pyproject.toml` and the manifest say `1.0.0`. <!-- source: cdf_s3_replicator/__init__.py:1 --> <!-- source: pyproject.toml:3 -->
- The release notes link to `CHANGELOG.md`, which does not exist. <!-- source: .github/workflows/release.yml:78 -->
- Leftovers of the earlier Fabric/Event Hub connector: `config-petro-tech.yaml` (ABFSS paths, `subscriptions:`), `azure-*` dependencies, Event Hub metric. <!-- source: config-petro-tech.yaml:31-36 --> <!-- source: pyproject.toml:14-15 -->
- README says `test_data_modeling_integration.py` and `docker build -f Dockerfile`; the repo has `tests/integration/test_data_model_replicator.py` and `build/Dockerfile`. <!-- source: README.md:395 --> <!-- source: README.md:356 -->
- `cdfStorageBucket` and the startup bucket have `forceDestroy: true`, so destroying the Pulumi stack deletes the S3 data. <!-- source: infra/platform/application-assets/index.ts:56-61 -->

### 2.8 Change Request - Escalation Path

#### Whom to contact for FR/CR

❌ Needs PM Input

## Support operations

> Added by Cognite to the SDD template: solution-level support operations. Module runbooks live in
> each module's `operations.md` and are indexed under 2.12.

### 2.9 Ownership, hypercare, and support transition

❌ Needs PM Input

Repo evidence: code owners are listed in [CODEOWNERS](../../CODEOWNERS). <!-- source: CODEOWNERS:8-10 --> The README names GitHub Issues on the repository as the support channel (plain text, not a link). <!-- source: README.md:1303 --> Whether this is the issue tracker for after hypercare is not confirmed.

### 2.10 Support access and permissions

❌ Needs SA Input

No `*.Group.yaml` exists in this repo, so there are no Toolkit-managed `admin_*` persona groups to document, and `oidc-admin-group` is not described anywhere (❌ Needs SA Input).

**CDF**: the service principal needs the capabilities listed under [CDF Setup](#cdf-setup). <!-- source: README.md:152-156 -->

**AWS** (from `infra/`): the ECS task execution role can read ECR, the runtime and observability secrets, two SSM parameters, the two S3 buckets, and write CloudWatch logs. <!-- source: infra/application/index.ts:35-99 --> IAM user `cdf-storage-access-user` has object and list rights on the data bucket; its access key is created manually in the AWS console. <!-- source: infra/platform/application-assets/index.ts:96-122 -->

**Credential register** (names and locations only; no values):

| Name | Location | Owner | Expires |
|---|---|---|---|
| `COGNITE_CLIENT_ID`, `COGNITE_CLIENT_SECRET` (CDF service principal) | AWS Secrets Manager `/cognite/cdf-s3-replicator/runtime`, injected into the ECS task <!-- source: infra/application/index.ts:133-134 --> | ❌ Needs SA Input | ❌ Needs SA Input |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (for `cdf-storage-access-user`) | Same runtime secret <!-- source: infra/application/index.ts:139-140 --> | ❌ Needs SA Input | ❌ Needs SA Input |
| `DYNATRACE_CORE_TENANT_TOKEN` | Secrets Manager `/cognite/cdf-s3-replicator/observability` (EC2 path only) <!-- source: infra/application/app-startup-script.sh:27-31 --> | ❌ Needs SA Input | ❌ Needs SA Input |
| `COGNITE_CLIENT_SECRET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (CI) | GitHub `CI` environment secrets <!-- source: .github/workflows/integration_tests.yml:39 --> <!-- source: .github/workflows/integration_tests.yml:47-48 --> | ❌ Needs SA Input | ❌ Needs SA Input |
| `DOCKERHUB_USER`, `DOCKERHUB_ACCESS_TOKEN` | GitHub `CD` environment secrets <!-- source: .github/workflows/release.yml:38-39 --> | ❌ Needs SA Input | ❌ Needs SA Input |

ECS injects secret values when a task starts, so a rotated value needs a new task (service redeployment) to take effect. <!-- source: infra/application/index.ts:129-141 -->

### 2.11 Version compatibility

| Item | Value |
|---|---|
| Application version | 1.0.0 <!-- source: pyproject.toml:3 --> |
| Toolkit version | Not applicable — no `cdf.toml` |
| Python | `>=3.10,<3.13` <!-- source: pyproject.toml:10 -->; image `python:3.12-slim` <!-- source: build/Dockerfile:1 -->; unit tests on 3.12, integration tests and code style on 3.11 <!-- source: .github/workflows/test.yaml:13 --> <!-- source: .github/workflows/integration_tests.yml:21 --> |
| Key libraries | `cognite-sdk>=7.26,<8`, `cognite-extractor-utils>=7,<8`, `deltalake>=0.16,<1`, `boto3>=1.38.28`, `pyarrow>=20` <!-- source: pyproject.toml:12-20 --> |
| Infrastructure code | Pulumi with TypeScript; Node.js 18+ <!-- source: README.md:171-174 --> |

Packs: see [CDF Setup](#cdf-setup) (none; not a Toolkit project).

### 2.12 Runbook

#### Operations documents

| Path | What it runs | Runbook |
|---|---|---|
| `.` (repo root) | The replicator service (ECS Fargate task, desired count 1; 1 vCPU, 2 GB) <!-- source: infra/application/index.ts:109-113 --> <!-- source: infra/application/index.ts:168 --> | No `operations.md`. Operational steps are in the README "Operations and Maintenance" section ([README.md](../../README.md)); it uses placeholder names (`your-org`, `your-bucket`) <!-- source: README.md:738-937 --> |

#### Redeploy prod

Per the README, the order is: secrets stack → application-assets stack (ECR, buckets, log group) → build and push the image → application stack (`pulumi up`). <!-- source: README.md:485-546 --> The application stack needs `CDF_S3_REPLICATOR_IMAGE` set to the image to deploy. <!-- source: infra/application/index.ts:25-28 --> Released images are on Docker Hub as `cognite/cdf-s3-replicator:<version>`. <!-- source: .github/workflows/release.yml:41-45 --> No workflow in this repo runs a production deployment; who runs `deploy.sh` and from which pipeline (the `INT_DATA_HUB_ENVIRONMENT` / `PULUMI_ACTION` variables) is not documented: ❌ Needs SA Input

#### Rollback

❌ Needs SA Input

Repo evidence: images are published per version, so the application stack can be pointed at an earlier `CDF_S3_REPLICATOR_IMAGE` tag and re-applied. <!-- source: .github/workflows/release.yml:43-45 --> <!-- source: infra/application/index.ts:25-28 --> Rolling back the image does not by itself undo what was already written to S3 or the cursors in the RAW state table. Module rollback: see each module's `operations.md` (Module rollback) — none exist in this repo.

#### Extractor restart

❌ Needs DE Input

Repo evidence: the README states the replicator can be stopped and restarted without data loss because checkpoints live in CDF RAW. <!-- source: README.md:56 --> The ECS service is `cdfS3ReplicatorService` in cluster `cdfS3ReplicatorCluster` (Pulumi resource names). <!-- source: infra/application/index.ts:104 --> <!-- source: infra/application/index.ts:165 --> A restart command or procedure is not documented in the repo.

#### Rerun / retrigger

❌ Needs DE Input

Repo evidence: there are no workflows or transformations; the service re-polls on its own schedule. <!-- source: cdf_s3_replicator/data_modeling.py:278 --> To resync one view, delete its row in the RAW state table; to resync everything, delete the state table (README warns this causes a full resync). <!-- source: README.md:886-905 --> Last successful cycle: look for the "Cycle finished" log line. <!-- source: README.md:813-816 --> How a resync affects the raw Delta tables (appended history versus rewritten) is not documented.

#### Backfill

❌ Needs DE Input

Repo evidence: there is no backfill order. The initial load is the first sync with an empty state table; the full state reset in the README triggers it again. <!-- source: README.md:897-905 -->

### 2.13 Decommissioning

❌ Needs PM Input

Repo evidence for a teardown plan: the S3 data bucket and the application-startup bucket are created with `forceDestroy: true`, the ECR repository, secrets and log group are Pulumi-managed, and the CDF-side state (RAW table, extraction pipeline) is outside Pulumi. <!-- source: infra/platform/application-assets/index.ts:16-21 --> <!-- source: infra/platform/application-assets/index.ts:56-61 --> Data retention for the S3 data is not stated.

## 3. Internal References

### 3.1 Release notes

Initial version (generated 2026-12-28 by cdf-handover). Re-run the same day: customer (Moderna) and solution type added from handover-inputs; title and Solution Details updated. Application changelog for 1.0.0 ("Major release - AWS S3 Data Modeling Replicator"): [manifest.yml](../../manifest.yml). <!-- source: manifest.yml:15-33 -->
