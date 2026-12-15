# FakeCloud

Local AWS cloud emulator. Part of the faisca project family.

## Product Context

- FakeCloud is a local AWS emulator focused on high-fidelity behavior and AWS-compatible responses.
- Current project state: 107 AWS services, 7,732 operations, 260,242/260,242 Smithy conformance variants pass — true 100% across every implemented service, no flake margin. See [the parity matrix](website/content/docs/parity.md) for the full service-by-service breakdown of control-plane vs data-plane coverage and known limitations.
- The broader roadmap prioritizes services that LocalStack keeps behind paid tiers, especially ECS, ELB/ALB, CloudFront, CloudWatch Metrics, and EC2.
- Introspection SDKs (Rust, Python, TypeScript, Go, PHP, Java, .NET) are already built and maintained for the `/_fakecloud/*` endpoints.

## Build And Run

```sh
cargo build                              # build all crates
cargo run --bin fakecloud                # run the server (port 4566)
cargo test --workspace                   # run unit tests
cargo test -p fakecloud-e2e             # run E2E tests (build first)
cargo clippy --workspace -- -D warnings  # lint
cargo fmt --check                        # format check
```

## Architecture

- `fakecloud` - binary entry point (clap CLI, Axum server)
- `fakecloud-core` - `AwsService` trait, `ServiceRegistry`, request dispatch, protocol parsing
- `fakecloud-aws` - shared AWS types (ARNs, error builders, SigV4 parser)
- `fakecloud-<service>` crates - individual service implementations (one crate per AWS service; see the parity matrix and `crates/` directory for the full list)
- `fakecloud-sdk` - Rust SDK for `/_fakecloud/*` introspection endpoints
- `fakecloud-e2e` - E2E tests using `aws-sdk-rust` and AWS CLI

## Conventions

### Error Handling

- Prefer per-action error enums with `thiserror`; do not introduce broad god enums.
- Each error variant should map to an AWS error code and HTTP status.
- Use `AwsServiceError::aws_error()` for AWS-compatible errors.

### Testing

- Always add tests for changes. Prefer the smallest mix of unit and E2E coverage that proves behavior.
- Unit tests live inline in `#[cfg(test)]` modules.
- E2E tests live in `fakecloud-e2e` and require `cargo build` first.
- SDK tests should use official `aws-sdk-rust` crates.
- CLI tests should use `TestServer::aws_cli()`.
- Conformance coverage and E2E coverage serve different purposes; do not mix them.
- DynamoDB behavior is also gated by the independent paritysuite suite (expectations recorded against live DynamoDB): `scripts/dynamodb-conformance.sh [path/to/fakecloud]` (needs node 24, npm, jq), run in CI by `dynamodb-conformance.yml`. Any failing test outside `scripts/dynamodb-conformance-known-failures.txt` fails CI; fix the behavior, never add a line to hide a regression.

### Behavior And Fidelity

- Match AWS output and behavior as closely as possible, including payload shape and error format.
- Do not game conformance by adding validation without implementing the underlying behavior.
- Do not ship stub responses; implement the behavior or return an appropriate error.
- Do not leave small follow-up correctness issues unresolved when they are part of the task at hand.

### Releasing

- A new publishable crate must be added to the `CRATES` list in `scripts/publish-crates.sh`, positioned after every workspace crate it depends on. CI (`release-tooling`) fails otherwise.
- That script owns the crates.io publish: it backs off on rate-limit 429s and skips versions already in the index, so a failed release is resumed by re-running it, never by publishing the tail by hand.

### Source And Naming

- Avoid referencing Moto in Rust source or user-facing implementation details. Existing protocol paths like `/moto-api/reset` are fine where already established.
- Keep implementation details generic unless there is a concrete compatibility reason not to.

### Git

- Use conventional commits: `feat:`, `fix:`, `chore:`, `test:`, `docs:`, `refactor:`.
- Do not add attribution trailers such as `Co-Authored-By` or generated-by messages.
- Prefer worktrees for parallel work to avoid conflicts.
- Do not merge with red CI.
- Wait for required CI and Cubic checks before merging.
- When merging PRs, prefer a normal merge commit via `gh pr merge` with no special flags.

## Website And Docs Conventions

The fakecloud website lives in `website/` (Zola static site). Evergreen claims, URLs, and code samples ship to the public site, so they need to match the real implementation. The `doc-counts` CI job (`scripts/check-doc-counts.sh`) validates service/operation/variant counts and performance metrics; it does not validate URL conventions, package names, or CLI surface, so the rules below catch what the script can't.

### URL Structure

- Comparison pages live at `/vs/<competitor>/` (`website/content/vs/<competitor>.md`). Do not introduce `/compare/`, `/comparison/`, `/alternatives/`, or other parallel prefixes.
- Service emulator and "local service" landing pages live at the root (`/<service>-emulator/`, `/local-<service>/`, `/test-<service>-locally/`, `/fake-<service>/`). Do not introduce `/features/` or similar nested prefixes for the same content.
- Documentation pages live under `/docs/` and follow the existing section layout (`about/`, `getting-started/`, `guides/`, `reference/`, `services/`, `sdks/`).
- Blog posts live under `/blog/` and are point-in-time — do not retroactively update them. Use new posts to reflect new state instead of editing old ones.
- Before adding a new landing page, search `website/content/` for an existing canonical page on the same topic and extend it rather than adding a parallel page. SEO works against fragmented pages on the same intent.

### Real SDK Package Names

Match what's published. Do not invent scoped names or alternative spellings.

- TypeScript: `fakecloud` (npm) — see `sdks/typescript/package.json`
- Python: `fakecloud` (PyPI) — see `sdks/python/pyproject.toml`
- Go: `github.com/faiscadev/fakecloud/sdks/go` (Go module path) — see `sdks/go/go.mod`
- PHP: `fakecloud/fakecloud` (Composer) — see `sdks/php/composer.json`
- Java: group `dev.fakecloud` — see `sdks/java/build.gradle.kts`
- Rust: crate `fakecloud-sdk` — see `crates/fakecloud-sdk/Cargo.toml`

### Real CLI Surface

The `fakecloud` binary has no subcommands. It accepts only flags. Do not document `fakecloud start`, `fakecloud stop`, `fakecloud reset`, or any other invented subcommand.

Real flags (source of truth: `crates/fakecloud-server/src/cli.rs`): `--addr`, `--region`, `--account-id`, `--log-level`, `--storage-mode`, `--data-path`, `--s3-cache-size`, `--verify-sigv4`, `--iam`, `--enforce-quotas`, `--enforce-quota`, `--ignore-quota`, `--quota-requests`. Each has a matching `FAKECLOUD_*` env var.

### Content Completeness

Do not merge website pages that contain `[Full list of X...]`, `[...continuing for all N services...]`, `TODO`, or any other placeholder marker. Either ship complete content or keep the PR in draft. Per-service operation lists should be machine-generated from `website/aws-models/*.json` rather than hand-rolled.

### Performance Claims

Startup time, idle memory, and binary size are tracked as constants in `scripts/check-doc-counts.sh` (no in-repo source of truth). When re-measurement establishes a new number, update the constants and audit every page in the script's `FILES` array in the same PR. Do not introduce new performance claims unless they've been measured.

## AWS Protocol Notes

- Query protocol (SQS, SNS, IAM, STS, CloudFormation, SES v1): form-encoded body, `Action` param, XML responses
- JSON protocol (SSM, EventBridge, DynamoDB, Secrets Manager, CloudWatch Logs, KMS, Cognito User Pools): JSON body, `X-Amz-Target` header, JSON responses
- REST protocol (S3, Lambda, SES v2): HTTP method plus path-based routing, XML or JSON responses
- SigV4 signatures are parsed for routing but never validated

## Service Notes

- SES is fully shipped, including v2 operations, v1 inbound operations, cross-service event fanout, mailbox simulator, and inbound email pipeline.
- Cognito User Pools is fully shipped, including auth flows, JWT token issuance, and introspection endpoints.
- Lambda execution runs real code in Docker containers, supports multiple runtimes, and reuses warm containers. fakecloud serves the Lambda Runtime API (`2018-06-01`) itself (`fakecloud_lambda::runtime::api`), never the base images' Runtime Interface Emulator: each instance gets `AWS_LAMBDA_RUNTIME_API=fakecloud-runtime-<token>:<port>`, its own host name mapped to the fakecloud listener (`--add-host` to where the host alias points on Docker/Podman, podman's native alias probed once in an alpine container; a containerized fakecloud attaches Lambda containers to its own network and maps the host to its own container IP; `hostAliases` to the resolved `FAKECLOUD_K8S_SELF_URL` host on k8s), and the server's `lambda_runtime_api` middleware routes requests by that `Host` before SigV4/IAM, so instances never see each other's events. Outcomes are exactly what the runtime reports (`/response` success whatever its shape, `/error` `Unhandled`, `/init/error`), runtime exits come from a per-backend exit watch (one `<cli> events` stream, k8s Pod polling) as `Runtime.ExitError`, timeouts are `Sandbox.Timedout`; exits/timeouts/init errors reset the instance. Each invocation runs in a detached task (`facade::follow_invocation`) holding the instance through Lambda's whole invoke phase (until the runtime and every extension are back in their next call, `Sandbox::wait_idle`) or until the timeout resets it, so a dropped caller never frees a busy instance and post-response work never gets an instance evicted; idle instances whose runtime exits are retired by `retire_on_exit`. `LogType=Tail` reads the backend's timestamped logs after a per-invocation cursor. Every path that runs functions (Invoke, streaming, async + destinations, ESMs, integrations, durable, managed instances) goes through `LambdaRuntime::run`. Every container runs `runtime::extensions::LAUNCHER_SCRIPT` (`/var/fakecloud/launch`, `/bin/sh`) as its entrypoint on every backend: it starts `/opt/extensions/*` before the runtime with shared stdio, writes the launched count and extension exits to files `facade::monitor_launcher` reads (`read_instance_file`; docker cp / k8s exec), and waits for a go file written once all registered; Docker/Podman images without `/bin/sh` run unwrapped; k8s images get their entrypoint/cmd from the registry (`k8s::oci`). Extensions and use the Extensions API on the same sandbox (events gate on their init / previous event; `SHUTDOWN` on retire). Test doubles run an in-process runtime with `runtime::api::spawn_in_process_runtime`.
- Step Functions is fully shipped with complete ASL interpreter (all state types), error handling (Retry/Catch), and cross-service task integrations (Lambda, SQS, SNS, EventBridge, DynamoDB).
- API Gateway v2 (HTTP APIs) is fully shipped with Lambda proxy integration v2.0, HTTP proxy, Mock integrations, route matching with path parameters and wildcards, CORS, and JWT/Lambda authorizers.
- `GET /_fakecloud/credentials` vends AWS container-credentials-format JSON (minted + registered like AssumeRole, so it verifies under `--verify-sigv4`); point an app's `AWS_CONTAINER_CREDENTIALS_FULL_URI` at it to resolve the SDK default credential chain locally with no code change. Role ARN configurable via `--credentials-role-arn`.
- EC2 IMDS is served on `/latest/*` (IMDSv1 + IMDSv2 token, `meta-data/iam/security-credentials/*`, `iam/info`, `instance-id`, `placement/*`, `dynamic/instance-identity/document`); consumed via `AWS_EC2_METADATA_SERVICE_ENDPOINT`. Credentials share the same registered cache as `/_fakecloud/credentials`. Instance ID via `--imds-instance-id`. `--imds-link-local` additionally binds `169.254.169.254:80` (IMDS) + `169.254.170.2:80/creds` (ECS creds; `/v2/credentials/<task-id>` there serves an ECS task's role creds) for apps that hardcode those IPs; needs root plus the addresses pre-aliased on loopback (fakecloud binds them but never creates/deletes the alias), with graceful fallback if the bind fails.
- ECS task-role credentials: task-role containers get `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI=/v2/credentials/<task-id>` and reach the agent's `169.254.170.2:80` in-network, as on ECS: an nftables/iptables DNAT in the task's netns sends it to fakecloud's main listener, where `ecs_creds::link_local_host_middleware` answers `Host: 169.254.170.2` requests with the agent surface (nothing listens on :80 in the task, so app ports stay free). Docker/Podman: a per-container NET_ADMIN holder (`fakecloud-ecs-netns-<task>-<container>`, locally built `fakecloud-ecs-creds-helper:<hash>` Alpine+nftables image) owns the netns + network flags and the app joins it with `--network container:<holder>`; k8s: a first `fakecloud-ecs-creds` NET_ADMIN initContainer (default `alpine:3.20` + runtime `apk add nftables`). `none` network mode gets the relative URI with no holder/route (no network, as on ECS); `host` is emulated on a bridge so it gets a holder too. `FAKECLOUD_ECS_CREDS_HELPER_IMAGE` overrides the image on both (`fakecloud_ecs` `runtime::task_creds`). Fail-safe: holder/initContainer failure or Pod refusal -> warning + `AWS_CONTAINER_CREDENTIALS_FULL_URI` at `GET /_fakecloud/ecs/creds/{task_id}`. The endpoint vends a session for the task role named after the task ID (`assumed-role/<role>/<task-id>`), minted + registered like AssumeRole and cached per task until near expiry (`fakecloud-server` `ecs_creds`, `WorkloadCredentialCache`); revoked when the task stops (1s sweep). Full-URI task containers also get `AWS_CONTAINER_AUTHORIZATION_TOKEN` (`fakecloud_ecs::runtime::task_credentials_token`, HMAC of the task ID under a per-process key); under `--iam strict` the full-URI endpoint requires it as the `Authorization` header (else HTTP 401 `AccessDenied`). The relative-URI `169.254.170.2/v2/credentials/<id>` surface never requires it, as on ECS; under strict the main port serves that surface only to container-network peers (`ecs_creds::relative_uri_source_allowed`: private v4 / CGNAT / ULA / link-local, not loopback). Stopped/unknown/role-less tasks get the ECS agent's HTTP 400 `{"code":"InvalidIdInRequest","message":"CredentialsV2Request: Credentials not found","HTTPErrorCode":400}`. RegisterTaskDefinition/RunTask overrides/CFN apply `fakecloud_ecs::validate_task_role` (trust policy must name `ecs-tasks.amazonaws.com`; cross-account refused under `--iam strict`) with ECS's `ClientException` "ECS was unable to assume the role ...".
- Container data-plane reachability (`fakecloud_core::dataplane`): AWS-visible target addresses (an `awsvpc` task's ENI, a real requester-managed EC2 ENI created via the delivery bus's `Ec2NetworkLookup` -> `vpc_lookup::create_service_eni` and deleted when the task stops; an `i-*` instance) are kept in every response, and the ELBv2 data plane / prober resolve them to a reachable socket -- ECS publishes `awsvpc` container ports ephemerally and registers `<ENI IP>:<port>`; the EC2 runtime installs an instance resolver that starts a socat forwarder per instance port on demand (serialized per instance+port, refused for stopped instances, its subnet IP counted as a member of the LB's security groups in the nft firewall model). EC2 instance containers get IMDS at `169.254.169.254` through a sidecar in their netns (nft redirect -> loopback nginx -> `/_fakecloud/ec2/imds/<instance-id>/latest/*`, served by the server `ec2_imds` module with the instance's identity + instance-profile role); user-data waits on `/run/fakecloud/imds-ready`. Container env rewriting is `container_net::rewrite_loopback_value` (URLs, bare host / host:port, DSNs; MSK's container listener port swapped in via `dataplane::register_container_port`). ECR pulls by ECS and Lambda use `container_net::ecr_registry_host` (loopback, podman-machine alias, `FAKECLOUD_ECR_REGISTRY_HOST`), never the sibling host.
- `--dns` runs a real DNS resolver (UDP+TCP, `--dns-addr` default `0.0.0.0:53`, port 53 needs root) answering the wire-encodable types (A/AAAA/CNAME/MX/TXT/NS/PTR/SPF/CAA/SRV/SOA) from the Route 53 records created in fakecloud. Longest-suffix zone match across all accounts; CNAME chase into local zones with the requested type appended, and an external CNAME target forward-resolved upstream so a stub client still gets an address. Names in no local zone forward to `--dns-upstream` (default first non-loopback `/etc/resolv.conf` nameserver, else `8.8.8.8:53`); forward socket is connect()ed + txid-checked. UDP honors EDNS0 size and sets TC to force TCP fallback past it. Pure resolution logic in `fakecloud_route53::resolver`, hand-rolled wire codec in the server `dns` module reusing `dnssec::encode_rdata`/`type_code`. Best-effort detached listener; a bind failure is logged and the main server is unaffected. The same resolution is exposed for tests at `GET /_fakecloud/dns/resolve?name=<n>&type=<A|...|SOA>` (defaults `A`, unsupported type -> 400) returning `{name,type,status(ANSWERED|NODATA|NXDOMAIN|NOT_AUTHORITATIVE),authoritative,records:[{name,type,ttl,value}],external_cname}` (`external_cname` names the target when an A/AAAA CNAME chain exits all local zones, since this path does no upstream I/O), wrapped as `dns_resolve`/`dnsResolve` in all seven SDKs -- no socket needed.
- CloudFormation stack updates (`UpdateStack`, `ExecuteChangeSet`) run through `fakecloud_cloudformation::stack_update`, whose order, statuses and event reasons mirror recordings from a real account: validate, create/update/replace in dependency order with an undo log, then cleanup deletes on success or a real rollback on failure. It runs without the CFN state lock, and the stack's `*_IN_PROGRESS` status is what keeps other operations off it. `replacement` classifies from the registry schema facts vendored by `scripts/gen-cfn-resource-schemas.py`: create-only changes replace, conditional create-only ones update in place unless on the `CONDITIONAL_REPLACEMENTS` allowlist (add only with a recording or a documented condition), and a replacement keeping the same physical identity fails, by the custom-name rule or by `HANDLER_REFUSES_SAME_IDENTITY`. `reprovision_resource` is the stand-in for types with no in-place arm, not a replacement.
- Firehose search destinations (`fakecloud_firehose::search`) follow recordings against real OpenSearch 2.11: failure folder/key/line shapes, `OS.`/`ES.` codes, no sanitising of records (an embedded newline fails the whole bulk), with document IDs enabled (not `NO_DOCUMENT_ID`) `_id` `<kinesis seq>.0` or `<56-digit put prefix>.<n>`, per-record index rotation. Tested against real clusters in `firehose_search_containers.rs`; the fake listener in `firehose_elasticsearch.rs` only covers what a real cluster cannot be made to do (429/5xx/hang). `FirehoseTopology` (`fakecloud-server` `firehose_topology`) answers existence and `DomainARN` resolution; `Domain::reachable_url` is the domain's backing cluster (`http://<host>:<port>`) once it answers health, `None` while it boots or for a control-plane-only domain, where DomainARN delivery retries then fails into S3. `kinesis_lambda_firehose_poller` sweeps checkpoints whose delivery stream or mapping is gone every second.
- Service Quotas enforcement is opt-in: nothing is enforced unless `--enforce-quotas` (global), `--enforce-quota SVC/CODE` / `--ignore-quota SVC/CODE`, or `/_fakecloud/service-quotas/*` (server-wide or per-account overrides; precedence account > server > global) switch it on. Enforcing services call `QuotaProvider::enforced_limit` (`None` = not enforced); use `enforced_limits` when checking several quotas together so Service Quotas resolves them from one settings/state snapshot. Only catalog quotas marked `enforceable` can be switched on. The catalog is AWS's published defaults for every service AWS lists (us-east-1 dump vendored as `crates/fakecloud-servicequotas/data/quotas.json.gz`, regenerated by `scripts/gen-service-quotas-catalog.py`); maintain the overlays in `catalog.rs`: `ENFORCEABLE` (checked quotas), `MAX_VALUES` (documented maximums), `AUTO_SCALING` (requires an explicit account/region applied value as well as an enabled switch), and `REGIONAL_DEFAULTS` (region-dependent defaults). Never enforce an `AUTO_SCALING` quota's reported AWS default merely because global enforcement is on. Firehose's three throughput quotas use both new overlays and meter each delivery-stream instance independently; internal Logs/SES handoffs are unmetered. The introspection API also sets applied values below the AWS default and approves/denies requests held `PENDING` under `--quota-requests manual`. Server-wide settings come from the flags at every start (not persisted; reset restores them); applied values and per-account overrides are persisted account data.
- OpenSearch/Elasticsearch domains (`fakecloud_opensearch` `runtime` + `backing`) run a real single-node cluster per domain (Docker/Podman; `opensearchproject/opensearch:<X.Y.z>` from ECR Public, `elasticsearch-oss:<X.Y.z>` for ES 6.x/7.x, none for ES < 6 -> control plane only; security plugin disabled, 512 MiB heap, data dir on a scoped named volume). `backing::converge_domain` is the one bring-up path (create, `UpdateDomainConfig` node-setting `AdvancedOptions`, `UpgradeDomain`, CFN, restart recovery): `Domain.processing` holds `DomainProcessingStatus` (`Creating`/`Modifying`/`UpgradingEngineVersion`) and drives `Processing` until health, then `Domain.data_plane` is set. A spec change replaces the container on the same volume (stopped before the new one is healthy: 503, no blue/green overlap). No re-adoption: restart recovery always respawns on the persisted volume, and every bring-up first removes all containers mounting that volume (`ps --filter label=fakecloud-opensearch=<arn> --filter volume=<vol>`, any owner): the startup reaper skips a previous pid-1 process's node (same pid), which would hold the data's node lock. Readiness accepts red health on an existing volume. No liveness watch: a crashed cluster is only brought back by `UpdateDomainConfig` when the daemon definitively reports it gone/exited (`backing::recover_if_gone`; CLI failures are not proof) or by a restart. `Domain.change_pending` marks a bring-up started by a config change (only then is change progress `PROCESSING`). Containers carry `fakecloud-instance=fakecloud-<pid>` for the reaper plus a random `fakecloud-opensearch-owner` id used by shutdown's reap. The AWS-format `Endpoint` stays; `fakecloud_opensearch::dataplane` proxies main-listener requests whose `Host` is a domain endpoint (503 while not up). `FAKECLOUD_OPENSEARCH_DISABLE_BACKEND=1` (set by tfacc) keeps domains control-plane only; data-plane E2E is `opensearch_domains.rs`.
- SageMaker endpoints (`fakecloud_sagemaker` `runtime`) run real inference containers (Docker/Podman) and serve SageMaker Runtime (`InvokeEndpoint`, `InvokeEndpointWithResponseStream`, `InvokeEndpointAsync`). The runtime SDK signs as `sagemaker`, so one service answers both planes: `X-Amz-Target` present = awsJson1.1 control plane, absent (`req.action` empty) = restJson1 runtime routed by `POST /endpoints/{name}/{invocations|async-invocations|invocations-response-stream}` (`runtime::handle_runtime`). `lifecycle::Lifecycle` runs one background convergence task per endpoint (`Creating`/`Updating` -> `InService`, or `Failed`; a failed update rolls back to the previous config with a `FailureReason`) over `containers::EndpointRuntime::converge`, which reuses unchanged variants, builds new ones beside the old, swaps only when every container answers `GET /ping`, and then removes the retired ones. Lock order is the convergence lock, then the state lock; never call `Lifecycle::request` holding the state lock. Spec comes from the stored Endpoint/EndpointConfig/Model records (`spec::endpoint_spec`, pure). `invoke::select` picks variant (weight / `TargetVariant`), instance (session-sticky or round-robin) and container(s); async work (`async_invoke`) runs in a detached task, reads/writes fakecloud S3 and notifies SNS through the `DeliveryBus` built in `main.rs`. No container runtime is a hard failure: `CreateEndpoint` -> `Failed` with a `FailureReason` (an update keeps the old config, `FailureReason` set). Only `FAKECLOUD_SAGEMAKER_DISABLE_BACKEND=1` (set by tfacc) keeps endpoints control-plane only (`SageMakerService::control_plane_only`: `InService` at once, invoking = `ServiceUnavailable`). E2E (`sagemaker_containers.rs`) runs real containers from a locally built image and must fail, not skip, without a runtime; `runtime::testing`'s scripted fake CLI is for engine unit tests only.
- When adding new service behavior, prefer complete, realistic implementations over placeholder API coverage.
