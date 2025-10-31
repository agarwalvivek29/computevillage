# Distributed Volunteer Compute Network — Technical Design

## 0) TL;DR

* **Goal:** Run community-contributed compute on volunteer machines, safely and reproducibly, using containerized tasks.
* **Approach:** A **Controller** schedules **Jobs** to **Workers**. Workers run a **systemd agent** that pulls tasks, executes Docker containers with strict limits, streams logs, and reports results.
* **Security:** mTLS everywhere, signed container images, no host socket exposure, no privileged containers, resource and capability isolation, audit trails.
* **Observability:** Push-based model; workers behind NAT push metrics (node + task-level) and logs to central Prometheus/Loki via mTLS; no inbound access required.

---

## 1) Goals & Non-Goals

**Goals**

* Safe execution of **untrusted tasks** on **untrusted/heterogeneous nodes**.
* Cross-OS: Linux & Windows (via Docker Desktop).
* Internet access **from** task containers (egress) by default; no ingress unless explicitly allowed.
* Simple operator UX: submit jobs, observe status, retrieve outputs/logs, set quotas.
* Scalable to 10^3 nodes, 10^4 concurrent tasks (baseline target).

**Non-Goals (for v1)**

* No GPU scheduling (optional extension).
* No multi-container DAGs per job (v1 runs one container per task; add workflow engine later).
* No DinD. No mounting host Docker socket.

---

## 2) High-Level Architecture

```
+----------------+        +------------------+          +--------------------+
|  Submitter UI  | <----> | Controller API   |  <-----> |  Control Database  |
+----------------+        |  (FastAPI/Go)    |          |  (PostgreSQL)      |
                          +---------+--------+          +--------------------+
                                    |
                              Schedules Jobs
                                    |
                          +---------v---------+          +--------------------+
                          | Scheduler / Queue | <------> |  Object Storage    |
                          | (RQ/Celery/NATS)  |          |  (S3/MinIO)        |
                          +---------+---------+          +--------------------+
                                    |
                         Pulls Tasks |   mTLS
                                    |
                       +------------v------------+
                       |   Worker Agent (systemd)|  ->  Docker Engine (host)
Volunteer Node(s) ---> |   (Go/Python binary)    |  ->  `docker run` with limits
  (Behind NAT)         |   + Observability       |
                       +------------+------------+
                                    |
                           Streams logs / results
                                    |
                                    | Push Metrics & Logs (mTLS)
                                    v
                       +-------------------------+
                       | Observability Stack     |
                       | - Prometheus/VictoriaM  |
                       | - Loki                  |
                       | - Grafana               |
                       +-------------------------+
```

---

## 3) Core Concepts & Data Model

**Job**
A user-submitted request describing **what** to run.

* `job_id (uuid)`, `owner_id (uuid)`, `priority (int)`, `max_cost`, `created_at`

**Task** (atomic execution unit; 1 Job → N Tasks)

* `task_id (uuid)`, `job_id`, `task_type (job_single|job_indefinite)`, `image_ref (string)`, `command ([]string)`, `env (map)`,
  `cpu (float)`, `memory (string)`, `timeout_sec (int|null)`, `network (bridge/none/custom)`,
  `status (queued|assigned|running|succeeded|failed|healthy|unhealthy|stopped|preempted|dead)`, `assigned_worker_id`, `retries (int)`
  
**Task Types:**

* **`job_single`**: One-time execution. Runs until completion (with or without timeout). When container exits → report `succeeded` (exit code 0) or `failed` (non-zero). No health checks. Worker doesn't restart on exit.
* **`job_indefinite`**: Long-running task that should never exit. If container stops → report `unhealthy`. Supports health checks (`healthy`/`unhealthy`). Can be explicitly `stopped` via API. Worker may restart based on restart policy.

**Worker**

* `worker_id (uuid)`, `labels (map)`, `capabilities (cpu_cores, mem_bytes, os, arch)`,
  `state (online/offline/draining)`, `last_seen_at`, `version`, `public_key_fingerprint`

**Artifact**

* `artifact_id`, `task_id`, `type (stdout|stderr|file)`, `uri (s3://...)`, `size_bytes`, `sha256`

*Schema sketch (PostgreSQL)*

```sql
CREATE TABLE workers (
  worker_id UUID PRIMARY KEY,
  labels JSONB NOT NULL,
  capabilities JSONB NOT NULL,
  state TEXT NOT NULL,
  last_seen_at TIMESTAMPTZ NOT NULL,
  version TEXT NOT NULL,
  pubkey_fpr TEXT NOT NULL
);
CREATE INDEX workers_last_seen_idx ON workers(last_seen_at);

CREATE TABLE jobs (...);
CREATE TABLE tasks (
  task_id UUID PRIMARY KEY,
  job_id UUID NOT NULL REFERENCES jobs(job_id),
  task_type TEXT NOT NULL,  -- 'job_single' or 'job_indefinite'
  image_ref TEXT NOT NULL,
  command JSONB NOT NULL,
  env JSONB NOT NULL,
  cpu NUMERIC NOT NULL,
  memory TEXT NOT NULL,
  timeout_sec INT,  -- nullable; null means no timeout
  network TEXT NOT NULL,
  status TEXT NOT NULL,  -- queued|assigned|running|succeeded|failed|healthy|unhealthy|stopped|preempted|dead
  assigned_worker_id UUID,
  retries INT NOT NULL DEFAULT 0,
  
  -- For job_indefinite only
  health_check JSONB,  -- null for job_single
  restart_policy TEXT DEFAULT 'never',  -- never|on-failure|always (for job_indefinite)
  last_health_check_at TIMESTAMPTZ,
  consecutive_health_failures INT DEFAULT 0,
  uptime_sec BIGINT DEFAULT 0,  -- cumulative uptime for job_indefinite
  restart_count INT DEFAULT 0,
  
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX tasks_status_idx ON tasks(status);
CREATE INDEX tasks_type_idx ON tasks(task_type);

CREATE TABLE artifacts (...);
```

---

## 4) Task Specification (JobSpec)

### 4.1 Single-Run Job (job_single)

**Example: One-time model inference with timeout**

```json
{
  "task_type": "job_single",
  "image": "registry.example.com/yourorg/model-runner:1.2.3",
  "cmd": ["python", "infer.py", "--prompt", "Hello"],
  "env": {
    "HF_HOME": "/data/hf",
    "LOG_LEVEL": "info"
  },
  "resources": { "cpu": 2.0, "memory": "4g" },
  "network": "bridge",
  "timeout_sec": 1800,
  "artifacts": {
    "upload_stdout": true,
    "upload_stderr": true,
    "output_paths": ["/outputs/*"]
  },
  "constraints": {
    "arch": ["amd64", "arm64"],
    "os": ["linux", "windows"],
    "labels": { "region": ["IN", "EU"] }
  },
  "retries": 1,
  "priority": 5
}
```

**Example: One-time job without timeout**

```json
{
  "task_type": "job_single",
  "image": "registry.example.com/yourorg/batch-processor:2.1",
  "cmd": ["./process", "--input", "dataset.csv"],
  "resources": { "cpu": 4.0, "memory": "8g" },
  "network": "bridge",
  "timeout_sec": null,
  "retries": 2,
  "priority": 3
}
```

**Behavior:**
- Container runs until exit or timeout
- Exit code 0 → status: `succeeded`
- Exit code non-zero → status: `failed`
- Timeout reached → container killed → status: `failed`
- No health checks
- Worker doesn't restart container on exit

### 4.2 Long-Running Job (job_indefinite)

**Example: Web service that should never exit**

```json
{
  "task_type": "job_indefinite",
  "image": "registry.example.com/yourorg/web-server:1.0",
  "cmd": ["nginx", "-g", "daemon off;"],
  "env": {
    "PORT": "8080"
  },
  "resources": { "cpu": 2.0, "memory": "4g" },
  "network": "bridge",
  "timeout_sec": null,
  "health_check": {
    "type": "http",
    "endpoint": "http://localhost:8080/health",
    "interval_sec": 30,
    "timeout_sec": 5,
    "retries": 3,
    "initial_delay_sec": 10
  },
  "restart_policy": "always",
  "artifacts": {
    "upload_stdout": true,
    "upload_stderr": true
  },
  "priority": 7
}
```

**Example: Background worker with TCP health check**

```json
{
  "task_type": "job_indefinite",
  "image": "registry.example.com/yourorg/queue-worker:3.2",
  "cmd": ["./worker", "--queue", "tasks"],
  "resources": { "cpu": 1.0, "memory": "2g" },
  "network": "bridge",
  "timeout_sec": null,
  "health_check": {
    "type": "tcp",
    "port": 9000,
    "interval_sec": 20,
    "timeout_sec": 3,
    "retries": 3
  },
  "restart_policy": "on-failure",
  "priority": 5
}
```

**Behavior:**
- Container should run forever
- If container exits unexpectedly → status: `unhealthy`
- Health checks run every `interval_sec`:
  - Passing → status: `healthy`
  - Failing after `retries` attempts → status: `unhealthy`
- Restart policy:
  - `always`: Restart on any exit (crash or graceful)
  - `on-failure`: Restart only on non-zero exit code
  - `never`: Don't restart (just mark unhealthy)
- Can be explicitly stopped via `POST /v1/tasks/{task_id}/stop` → status: `stopped`
- Observability includes uptime, restart count

---

## 5) Worker Agent — Execution Contract

### 5.1 systemd Unit (Linux)

`/etc/systemd/system/volunteer-agent.service`

```ini
[Unit]
Description=Volunteer Compute Worker with Observability
After=docker.service network-online.target
Requires=docker.service
Wants=network-online.target

[Service]
Type=simple
User=worker
Group=docker
ExecStart=/usr/local/bin/volunteer-agent --config /etc/volunteer-agent/config.yaml
Restart=always
RestartSec=10
KillMode=mixed
KillSignal=SIGTERM
TimeoutStopSec=30

# Security
NoNewPrivileges=true
PrivateTmp=true

# Resource limits
LimitNOFILE=65536
LimitNPROC=4096

# Logging (agent handles pushing to Loki)
StandardOutput=journal
StandardError=journal
SyslogIdentifier=volunteer-agent

[Install]
WantedBy=multi-user.target
```

### 5.2 Windows Service

* Create via `sc.exe` or use NSSM to wrap `volunteer-agent.exe`.
* The agent talks to Docker Desktop’s daemon through the native socket/tcp.

### 5.3 Agent Config

`/etc/volunteer-agent/config.yaml`

```yaml
controller:
  url: https://controller.example.com
  worker_id: node-98327
  mtls:
    cert_file: /etc/volunteer-agent/certs/worker.crt
    key_file:  /etc/volunteer-agent/certs/worker.key
    ca_file:   /etc/volunteer-agent/certs/ca.crt

runtime:
  default_network: bridge        # internet egress allowed
  max_parallel_tasks: 2
  hard_cpu_limit: 0.95           # fraction of host
  hard_mem_limit_bytes: 0.9      # fraction of host mem
  pull_always: true
  allowed_registries:
    - registry.example.com
    - ghcr.io/yourorg

security:
  allow_privileged: false
  extra_caps: []                 # none by default
  deny_host_mounts: true
  image_signature_required: true

# Observability (push-based; no inbound access required)
observability:
  enabled: true
  
  # Metrics push configuration
  metrics:
    enabled: true
    push_interval: 15s
    remote_write_url: https://controller.example.com/observability/metrics/push
    
    # Node-level metrics collection
    node_exporter:
      enabled: true
      collect:
        - cpu              # CPU usage percentage
        - memory           # Memory used/total/available
        - disk             # Disk usage per partition
        - network          # Network RX/TX bytes
        - load             # System load averages
    
    # Container metrics collection (per task)
    cadvisor:
      enabled: true
      collect_interval: 10s
  
  # Logs push configuration
  logs:
    enabled: true
    push_url: https://controller.example.com/observability/logs/push
    
    # Agent's own logs
    agent_logs:
      enabled: true
      level: info        # debug, info, warn, error
    
    # Task container logs (streamed from Docker)
    task_logs:
      enabled: true
      stream_realtime: true
      buffer_size: 1MB
      flush_interval: 5s
  
  # Traces (optional, OpenTelemetry)
  traces:
    enabled: false
    otlp_endpoint: https://controller.example.com/observability/traces
    sample_rate: 0.1   # 10% sampling
  
  # mTLS for observability (reuse control plane certs)
  mtls:
    cert_file: /etc/volunteer-agent/certs/worker.crt
    key_file:  /etc/volunteer-agent/certs/worker.key
    ca_file:   /etc/volunteer-agent/certs/ca.crt
```

### 5.4 Container Run Policy (internet allowed)

* **Default network:** `bridge` (NAT egress)
* **No port publishing** unless specified
* **Security flags:**

  * `--security-opt no-new-privileges`
  * `--cap-drop=ALL` (+ add minimal caps only if explicitly declared)
  * `--pids-limit=100`
  * `--read-only`
  * `--memory` & `--cpus` from task spec
  * Optional: user namespace remap `--user $(nonroot)` or run as UID 65532
* **Artifacts**: bind-mount a scratch volume at `/task-outputs` if needed; upload to S3 after exit.

---

## 6) Controller: APIs (mTLS)

All endpoints require **mTLS**; workers present client certs signed by your CA.

### 6.1 Worker Registration / Heartbeat

`POST /v1/workers/register`

```json
{ "worker_id":"node-98327", "capabilities":{"cpu_cores":8,"mem_bytes":34359738368,"os":"linux","arch":"amd64"}, "labels":{"region":"IN","provider":"volunteer"},"version":"1.3.0" }
```

Response: 200 OK

`POST /v1/workers/heartbeat`

```json
{ "worker_id":"node-98327","running_tasks":["task-abc"],"load":0.37,"free_mem_bytes": 2147483648 }
```

### 6.2 Task Lease (Long Poll)

`POST /v1/tasks/lease`

```json
{ "worker_id":"node-98327","max_tasks":1,"filters":{"os":"linux","arch":"amd64"} }
```

Response:

```json
{ "tasks":[ { "task_id":"task-abc", "image":"registry.example.com/yourorg/model-runner:1.2.3", "cmd":["python","infer.py"], "env":{}, "resources":{"cpu":2,"memory":"4g"}, "network":"bridge", "timeout_sec":1800 } ], "lease_ttl_sec":60 }
```

### 6.3 Task Status & Logs

`POST /v1/tasks/{task_id}/start`

```json
{ "task_id": "task-abc", "container_id": "abc123def456", "started_at": "2025-10-31T10:00:00Z" }
```

`POST /v1/tasks/{task_id}/log` (stream chunks or websocket)

`POST /v1/tasks/{task_id}/complete` (for job_single only)

```json
{ 
  "status": "succeeded",
  "exit_code": 0,
  "artifacts": [{"type":"stdout","uri":"s3://..."}],
  "usage": {
    "cpu_seconds": 123,
    "mem_peak_bytes": 1500000000,
    "net_egress_bytes": 20000000,
    "duration_sec": 620
  }
}
```

`POST /v1/tasks/{task_id}/health` (for job_indefinite only, sent every interval)

```json
{
  "status": "healthy",
  "health_check_result": {
    "passed": true,
    "response_time_ms": 23,
    "checked_at": "2025-10-31T10:30:00Z"
  },
  "uptime_sec": 1800,
  "container_running": true
}
```

**If job_indefinite container exits unexpectedly:**

```json
{
  "status": "unhealthy",
  "reason": "container_exited",
  "exit_code": 137,
  "uptime_sec": 3600,
  "container_running": false
}
```

### 6.3a Task Control (job_indefinite only)

`POST /v1/tasks/{task_id}/stop`

Gracefully stop a long-running task. Worker sends SIGTERM, waits for graceful shutdown, then SIGKILL if needed.

```json
{ "task_id": "task-xyz", "action": "stop", "timeout_sec": 30 }
```

Response: 202 Accepted (command queued)

`POST /v1/tasks/{task_id}/restart`

Restart a long-running task (stop + start).

```json
{ "task_id": "task-xyz", "action": "restart" }
```

Response: 202 Accepted

### 6.4 Submit Job / Query

`POST /v1/jobs` (takes JobSpec)
`GET /v1/jobs/{job_id}`
`GET /v1/tasks?status=running&owner_id=...`

All endpoints also log to an audit table.

### 6.5 Observability Ingestion (mTLS, push-based)

Workers **push** metrics and logs to the Controller (no scraping/inbound access required).

`POST /observability/metrics/push`

* Accepts Prometheus Remote Write format (protobuf, snappy-compressed)
* Worker authenticated via mTLS client cert
* Forwards to Prometheus/VictoriaMetrics backend

`POST /observability/logs/push`

* Accepts Loki push API format (JSON)
* Contains both agent logs and task container logs
* Worker authenticated via mTLS client cert
* Forwards to Loki backend

Request includes `worker_id` extracted from client cert CN; Controller validates and enriches with metadata before forwarding to observability backends.

---

## 7) Scheduler: Placement & Policies

**Baseline**: Pull-based scheduling (workers ask for tasks).

* Filter by `os/arch/labels`.
* Score by: **least loaded**, **data locality** (future), **fair-share** by owner, **priority**.
* Preemption (optional v2): higher-priority task can preempt long-running low-priority tasks (graceful stop with SIGTERM → timeout → SIGKILL).

**Task Type Considerations**

* **job_single**: Short-lived capacity allocation. Released immediately on completion. Scheduler can pack more aggressively.
* **job_indefinite**: Long-term capacity reservation. Resources held indefinitely until explicit stop or failure. Scheduler must account for sustained load.

**Retry Policy**

* **job_single**:
  * Worker crash: task lease expires → **requeue** (bounded `retries`).
  * Image pull failure: classify as **infra** vs **task** error (registry outage vs 404).
  * Deterministic crash: avoid hot-looping; exponential backoff.
  * Failed task (non-zero exit) can be retried if `retries > 0`.

* **job_indefinite**:
  * Worker crash: Controller detects missed heartbeats → marks task `unhealthy` → reassigns to another worker (with affinity preference for same worker if recovers).
  * Container exit with `restart_policy=always`: Worker restarts locally (no requeue).
  * Container exit with `restart_policy=never`: Task stays `unhealthy`, no requeue unless user restarts via API.
  * Health check failures: After consecutive failures → mark `unhealthy`, but task stays assigned (not requeued unless worker dies).

---

## 8) Security & Trust

* **mTLS** between Worker ↔ Controller. Rotate certs periodically.
* **Signed images** (cosign / Notation). Controller rejects unsigned/unknown signatures.
* **No privileged containers**. **No host mounts** unless explicitly whitelisted.
* **No Docker socket mounts**.
* **Outbound-only networking** by default; no inbound `-p` unless task requires it and policy allows.
* **Secrets** via env or mounted files from Controller (wrapped with age/GCP KMS/AWS KMS; decrypt on worker; ephemeral).
* **Process isolation**: drop all capabilities; `no-new-privileges`; `pids-limit`. Consider **gVisor**/Kata for high-risk tasks.
* **Audit**: every task state change and agent command logged with worker fingerprint and time.

**Threat Model (snapshot)**

* **Malicious image** → mitigations: signature, static scan (Trivy), runtime caps, read-only FS, timeouts, network egress rules.
* **Compromised worker** → mitigations: mTLS, per-worker identity, revocation, rate limits, no privileged escalation.
* **Data exfiltration** → mitigations: scoped egress (optional egress proxy), object store pre-signed URLs with short TTL, per-job namespace.

---

## 9) Networking

* **Worker → Controller**: HTTPS (mTLS). Pull model works behind NAT/CGNAT.
* **Task containers**: `--network=bridge` → NAT egress (internet allowed).
* Optional: custom networks per task for isolation; egress proxy for filtering/observability.
* **Large artifact uploads**: direct to S3/MinIO via pre-signed PUT URLs to avoid Controller as bottleneck.

---

## 10) Observability

**Architecture: Push-Based Model**

Volunteer nodes are behind NAT/firewalls with **no inbound access**. The worker agent bootstraps all observability components on startup and **pushes** telemetry to the central Controller.

```
┌─────────────────────────────────────────────────────────────┐
│              Volunteer Node (No Inbound Access)             │
│                                                             │
│  ┌────────────────────────────────────────────────────────┐│
│  │         volunteer-agent (systemd)                      ││
│  │                                                        ││
│  │  ┌──────────────┐  ┌──────────────┐  ┌─────────────┐ ││
│  │  │ Metrics      │  │ Log          │  │ Task        │ ││
│  │  │ Collector    │  │ Collector    │  │ Manager     │ ││
│  │  │              │  │              │  │             │ ││
│  │  │ • Node CPU   │  │ • Agent logs │  │ • Docker    │ ││
│  │  │ • Node Mem   │  │ • Task logs  │  │   stats API │ ││
│  │  │ • Disk I/O   │  │ • Stream     │  │ • Container │ ││
│  │  │ • Network    │  │   Docker logs│  │   metrics   │ ││
│  │  │ • Container  │  │              │  │             │ ││
│  │  │   stats      │  │              │  │             │ ││
│  │  └──────┬───────┘  └──────┬───────┘  └─────────────┘ ││
│  │         │                  │                          ││
│  │  ┌──────▼──────────────────▼──────────────────────┐  ││
│  │  │      Telemetry Pusher (mTLS, every 15s)       │  ││
│  │  └────────────────────────┬──────────────────────┘  ││
│  └─────────────────────────────┼───────────────────────┘│
└─────────────────────────────────┼───────────────────────┘
                                  │
                           Push via mTLS
                                  │
                                  ▼
    ┌─────────────────────────────────────────────────────┐
    │         Controller (Central Server)                 │
    │                                                     │
    │  ┌────────────────────────────────────────────┐    │
    │  │  Observability Ingestion API (mTLS)        │    │
    │  │  /observability/metrics/push               │    │
    │  │  /observability/logs/push                  │    │
    │  └───────┬──────────────────────┬─────────────┘    │
    │          │                      │                  │
    │  ┌───────▼────────┐    ┌────────▼────────┐        │
    │  │ Prometheus/    │    │ Loki            │        │
    │  │ VictoriaMetrics│    │                 │        │
    │  └───────┬────────┘    └────────┬────────┘        │
    │          │                      │                  │
    │  ┌───────▼──────────────────────▼────────┐        │
    │  │          Grafana                      │        │
    │  │  • Node dashboards                    │        │
    │  │  • Task dashboards                    │        │
    │  │  • Alerting                           │        │
    │  └───────────────────────────────────────┘        │
    └─────────────────────────────────────────────────────┘
```

### 10.1 Node-Level Metrics (Collected & Pushed by Worker)

**Metrics collected from volunteer nodes every 10-15s:**

* **CPU:** `volunteer_node_cpu_usage_percent{worker_id, os, arch}`
* **Memory:**
  * `volunteer_node_memory_used_bytes{worker_id}`
  * `volunteer_node_memory_total_bytes{worker_id}`
  * `volunteer_node_memory_available_bytes{worker_id}`
* **Disk:**
  * `volunteer_node_disk_used_bytes{worker_id, mountpoint, device}`
  * `volunteer_node_disk_total_bytes{worker_id, mountpoint, device}`
* **Network:**
  * `volunteer_node_network_rx_bytes_total{worker_id, interface}`
  * `volunteer_node_network_tx_bytes_total{worker_id, interface}`
* **Load Average:**
  * `volunteer_node_load_avg_1m{worker_id}`
  * `volunteer_node_load_avg_5m{worker_id}`
  * `volunteer_node_load_avg_15m{worker_id}`

**Collection method:** Worker agent uses native OS libraries (e.g., `gopsutil` in Go, `psutil` in Python) to gather host metrics. No external exporters needed.

### 10.2 Task-Level Metrics (Per-Container)

**Metrics collected from Docker stats API for each running task container:**

* **CPU:** `volunteer_task_cpu_usage_percent{worker_id, task_id, job_id, task_type, container_name}`
* **Memory:** `volunteer_task_memory_usage_bytes{worker_id, task_id, job_id, task_type, container_name}`
* **Network:**
  * `volunteer_task_network_rx_bytes_total{...}`
  * `volunteer_task_network_tx_bytes_total{...}`
* **Disk I/O:**
  * `volunteer_task_block_read_bytes_total{...}`
  * `volunteer_task_block_write_bytes_total{...}`

**For job_indefinite only:**
* **Uptime:** `volunteer_task_uptime_seconds{worker_id, task_id, job_id}`
* **Restarts:** `volunteer_task_restarts_total{worker_id, task_id, job_id, reason}`
* **Health:** `volunteer_task_health_status{worker_id, task_id, job_id}` (1=healthy, 0=unhealthy)
* **Health Check Latency:** `volunteer_task_health_check_duration_seconds{worker_id, task_id, job_id}`

**Collection method:** Worker agent calls `docker stats` API (same API used by `docker stats` CLI) to collect real-time container metrics.

### 10.3 Agent Metrics

* `volunteer_agent_tasks_running{worker_id, task_type}` — current task count by type (job_single/job_indefinite)
* `volunteer_agent_tasks_total{worker_id, task_type, status}` — lifetime task count by type and status (succeeded/failed/healthy/unhealthy/stopped)
* `volunteer_agent_heartbeat_last_timestamp{worker_id}` — timestamp of last successful heartbeat

### 10.4 Logs (Pushed to Loki)

**Agent Logs:**

* Worker agent emits structured JSON logs (level, message, timestamp, fields)
* Logs include: task lifecycle events, errors, heartbeat status, image pulls, etc.
* Pushed to Loki with labels: `{worker_id, source="agent", level}`

**Task Container Logs:**

* Worker streams stdout/stderr from Docker containers in real-time
* Logs buffered (up to 1MB or 5s) and pushed in batches
* Pushed to Loki with labels: `{worker_id, task_id, job_id, task_type, container_id, source="task_container"}`
* **job_single**: Logs streamed during execution, final logs uploaded to S3/MinIO when task completes
* **job_indefinite**: Logs streamed continuously, rotated/archived to S3/MinIO periodically (e.g., daily) to prevent unbounded growth

### 10.5 Controller Metrics (Self-Monitoring)

**Controller exposes its own metrics via standard Prometheus `/metrics` endpoint (scraped locally):**

* **API:** request latencies, error rates, active connections
* **Scheduler:** queue depth, lease latencies, tasks pending/running/completed
* **Database:** query latencies, connection pool stats
* **Worker Health:** online/offline/draining worker counts, last seen timestamps

### 10.6 Metrics Push Protocol

**Format:** Prometheus Remote Write (protobuf, snappy-compressed)

* Worker agent converts collected metrics to Prometheus `TimeSeries` format
* Compresses with snappy, sends via HTTPS POST with mTLS
* Controller validates client cert, extracts `worker_id` from CN
* Controller forwards to Prometheus/VictoriaMetrics remote write receiver

**Push interval:** 15s (configurable)

**Retry:** Exponential backoff on failure; metrics buffered locally (bounded queue)

### 10.7 Logs Push Protocol

**Format:** Loki Push API (JSON)

```json
{
  "streams": [
    {
      "stream": {
        "worker_id": "node-98327",
        "task_id": "task-abc",
        "job_id": "job-123",
        "source": "task_container"
      },
      "values": [
        ["1698765432000000000", "log line 1"],
        ["1698765433000000000", "log line 2"]
      ]
    }
  ]
}
```

**Push interval:** 5s or when buffer reaches 1000 entries (configurable)

**Retry:** Exponential backoff; logs dropped if buffer full (avoid memory exhaustion)

### 10.8 Tracing (Optional)

**OpenTelemetry:** Task journey traces (submit → schedule → lease → pull → start → complete)

* Worker agent instruments task execution with OTLP
* Spans: image pull, container start, execution, log upload, artifact upload
* Pushed to Jaeger/Tempo via OTLP HTTP
* Sample rate configurable (e.g., 10% to reduce overhead)

### 10.9 Grafana Dashboards

**Pre-built dashboards:**

1. **Node Overview:** All volunteer nodes, CPU/mem/disk/network, health status
2. **Node Detail:** Drill-down per worker, time-series of all metrics
3. **Task Metrics:** Per-task resource usage, task distribution across workers
4. **Task Logs:** Integrated log viewer (Loki data source), filter by task/job/worker
5. **Controller Health:** API latencies, queue depth, scheduler performance

**Alerting:**

* Node offline (no heartbeat > 2 min)
* Node resource exhaustion (CPU > 95%, mem > 90%)
* Task failures spike
* Worker cert expiration (< 7 days)

### 10.10 Why Push-Based?

**Traditional pull-based (Prometheus scraping) doesn't work** for volunteer nodes:

* ❌ Volunteers behind NAT/CGNAT (no public IPs)
* ❌ Firewalls block inbound connections
* ❌ Dynamic IPs complicate scrape targets
* ❌ Requires open ports on volunteer machines (security risk)

**Push-based advantages:**

* ✅ Works behind any firewall/NAT (only requires outbound HTTPS)
* ✅ No open ports on volunteer nodes
* ✅ Same mTLS infrastructure as control plane
* ✅ Volunteers can come/go dynamically
* ✅ No service discovery complexity

### 10.11 Deployment

**Controller observability stack (Docker Compose):**

* Prometheus (with `--web.enable-remote-write-receiver`) OR VictoriaMetrics
* Loki (for logs)
* Grafana (visualization + alerting)
* Optional: Tempo (traces), Alertmanager

**Worker:** No additional dependencies. Agent includes:

* Metrics collector (built-in, uses OS libs)
* Log streamer (built-in, uses Docker API)
* Telemetry pusher (built-in, mTLS client)

---

## 11) Deployment

**Controller**

* Containerized services: API, Scheduler, Worker-API, Web UI.
* Postgres + S3/MinIO.
* Deploy with Docker Compose (dev) and Kubernetes (prod).
* Ingress with TLS (Let’s Encrypt/ACM). Internal services mTLS.

**Worker**

* One binary (`volunteer-agent`) + config + certs.
* Installed as **systemd** service on Linux or Windows Service.
* Requires Docker Engine (or Docker Desktop on Windows).

---

## 12) Execution Flow (Lifecycle)

1. **Worker boots** → initializes observability stack (metrics collector, log collector, pushers) → registers capabilities → heartbeat.
2. **Background: Node metrics collection** → worker continuously collects CPU, memory, disk, network stats → pushes to Controller every 15s.
3. **Worker leases task(s)** (long poll).
4. **Controller assigns task** (response with spec; lease TTL).
5. **Worker pulls image** (verify signature; optional scan) → logs push to Loki.
6. **Worker runs container** based on task type:

### job_single:

7a. **Run container** with optional timeout:
   * `docker run --rm --cpus=X --memory=Y --network=bridge --read-only --security-opt no-new-privileges --cap-drop=ALL --pids-limit=100`
8a. **Background: Container metrics & logs** → worker streams task logs to Loki + collects container stats → pushes metrics every 10s.
9a. **Wait for exit** → container finishes (or timeout kills it).
10a. **Report completion** → status=`succeeded` (exit 0) or `failed` (exit non-zero) → upload artifacts → POST completion with usage stats.
11a. **Controller marks task** succeeded/failed, releases lease, resources freed.

### job_indefinite:

7b. **Run container** without timeout (runs forever):
   * `docker run --rm --cpus=X --memory=Y --network=bridge --read-only --security-opt no-new-privileges --cap-drop=ALL --pids-limit=100`
8b. **Background: Container metrics & logs** → worker streams logs continuously + collects stats + pushes metrics every 10s.
9b. **Monitor loop** (runs continuously):
   * Check if stop command received → graceful shutdown → report `stopped`
   * Check if container exited → report `unhealthy` → restart if `restart_policy` allows
   * Run health checks (if configured) → report `healthy` or `unhealthy`
   * Update uptime, restart count metrics
10b. **Task stays assigned** until explicitly stopped or worker fails. Resources held indefinitely.

### Final:

12. **UI** updates in near real-time (websocket) → operators view live metrics in Grafana, logs in Loki, task status in dashboard.

---

## 13) Reference: Worker Run Command (expanded)

```bash
docker run --rm \
  --cpus="${CPU}" \
  --memory="${MEM}" \
  --network=bridge \
  --read-only \
  --security-opt no-new-privileges \
  --cap-drop=ALL \
  --pids-limit=100 \
  --pull=always \
  --name "task-${TASK_ID}" \
  --env-file "/tmp/task_${TASK_ID}_env" \
  -v "/var/lib/volunteer-agent/tasks/${TASK_ID}/outputs:/task-outputs" \
  "${IMAGE}" "${CMD[@]}"
```

---

## 14) Minimal Worker (Go) — Pseudocode

```go
// Bootstrap observability on startup
obsStack := NewObservabilityStack(config)
obsStack.Start() // Starts metrics collector, log collector, pushers
defer obsStack.Shutdown()

// Main worker loop
for {
  // Collect & push node metrics (runs in background goroutines)
  // obsStack.metricsCollector.CollectNodeMetrics()
  
  // Heartbeat with running tasks status
  hb := Heartbeat(workerID, caps, getRunningTasksStatus()) // mTLS
  
  // Lease tasks
  tasks := LeaseTasks(workerID, maxParallel)
  
  for _, t := range tasks {
    if t.TaskType == "job_single" {
      go runSingleJob(t, obsStack)
    } else if t.TaskType == "job_indefinite" {
      go runIndefiniteJob(t, obsStack)
    }
  }
  
  // Check for stop/restart commands from Controller
  commands := checkTaskCommands(workerID)
  for _, cmd := range commands {
    if cmd.Action == "stop" {
      stopTask(cmd.TaskID, cmd.TimeoutSec)
    } else if cmd.Action == "restart" {
      restartTask(cmd.TaskID)
    }
  }
  
  sleep(jitter(2..5)s)
}

func runSingleJob(task Task, obs *ObservabilityStack) {
  defer RecoverAndReport(task)
  
  obs.logCollector.AddAgentLog("info", "Starting job_single", 
    map[string]string{"task_id": task.TaskID, "job_id": task.JobID})
  
  ensureImageSigned(task.Image)
  pullImage(task.Image)
  
  cid := dockerRun(task, task.TimeoutSec) // Run with timeout
  reportStarted(task.TaskID, cid)
  
  // Stream logs & collect metrics (background)
  go obs.logCollector.StreamContainerLogs(cid, task.TaskID, task.JobID)
  go obs.metricsCollector.CollectContainerMetrics(cid, task.TaskID, task.JobID)
  
  // Wait for container to exit (or timeout)
  result := waitContainer(cid, task.TimeoutSec)
  
  // Determine status based on exit code
  if result.ExitCode == 0 {
    result.Status = "succeeded"
  } else {
    result.Status = "failed"
  }
  
  uploadArtifacts(task.TaskID, task.ArtifactSpec)
  reportCompletion(task.TaskID, result, usageFromStats(cid))
  
  obs.logCollector.AddAgentLog("info", "job_single completed", 
    map[string]string{"task_id": task.TaskID, "status": result.Status})
  
  obs.metricsCollector.IncrementTaskCounter(result.Status)
}

func runIndefiniteJob(task Task, obs *ObservabilityStack) {
  defer RecoverAndReport(task)
  
  obs.logCollector.AddAgentLog("info", "Starting job_indefinite", 
    map[string]string{"task_id": task.TaskID, "job_id": task.JobID})
  
  ensureImageSigned(task.Image)
  pullImage(task.Image)
  
  var cid string
  startTime := time.Now()
  
  for {
    // Start container (first time or restart)
    cid = dockerRun(task, nil) // No timeout for indefinite jobs
    reportStarted(task.TaskID, cid)
    
    // Stream logs & collect metrics (background)
    go obs.logCollector.StreamContainerLogs(cid, task.TaskID, task.JobID)
    go obs.metricsCollector.CollectContainerMetrics(cid, task.TaskID, task.JobID)
    
    // Monitor loop: check health and container status
    for {
      // Check if we should stop (command from Controller)
      if shouldStop(task.TaskID) {
        gracefulShutdown(cid, 30)
        reportStopped(task.TaskID, time.Since(startTime))
        obs.logCollector.AddAgentLog("info", "job_indefinite stopped", 
          map[string]string{"task_id": task.TaskID})
        return // Exit completely
      }
      
      // Check if container is still running
      if containerExited(cid) {
        exitCode := getExitCode(cid)
        uptime := time.Since(startTime).Seconds()
        
        obs.logCollector.AddAgentLog("warn", "job_indefinite container exited", 
          map[string]string{
            "task_id": task.TaskID, 
            "exit_code": fmt.Sprint(exitCode),
            "uptime_sec": fmt.Sprint(uptime),
          })
        
        // Report unhealthy
        reportUnhealthy(task.TaskID, "container_exited", exitCode, uptime)
        
        // Check restart policy
        shouldRestart := (task.RestartPolicy == "always") ||
                        (task.RestartPolicy == "on-failure" && exitCode != 0)
        
        if !shouldRestart {
          obs.metricsCollector.IncrementTaskCounter("unhealthy")
          return // Don't restart, task stays unhealthy
        }
        
        // Restart: break inner loop, continue outer loop
        obs.logCollector.AddAgentLog("info", "Restarting job_indefinite", 
          map[string]string{"task_id": task.TaskID})
        break
      }
      
      // Run health check (if configured)
      if task.HealthCheck != nil {
        health := checkHealth(cid, task.HealthCheck)
        uptime := time.Since(startTime).Seconds()
        
        if health.Passed {
          reportHealthy(task.TaskID, health, uptime)
        } else {
          reportUnhealthy(task.TaskID, "health_check_failed", 0, uptime)
          obs.logCollector.AddAgentLog("warn", "job_indefinite health check failed", 
            map[string]string{"task_id": task.TaskID, "reason": health.Error})
        }
        
        sleep(task.HealthCheck.IntervalSec)
      } else {
        // No health check, just report running
        uptime := time.Since(startTime).Seconds()
        reportHealthy(task.TaskID, nil, uptime)
        sleep(30) // Default check interval
      }
    }
  }
}
```

---

## 15) Testing Strategy

* **Unit**: API validation, scheduler scoring, signature verification.
* **Integration**: spin up Controller + a fake Worker; run sample tasks; assert outcomes.
* **Chaos**: kill worker mid-task → verify lease expiry and retry.
* **Load**: 1k workers, 10k short tasks; target p95 scheduling < 2s.
* **Security**: run “naughty” containers (priv escalation attempts, fork bombs) to validate limits.

---

## 16) Roadmap (MVP → V1 → V2)

**MVP (2–4 weeks)**

* Controller API, Postgres schema, basic scheduler.
* Worker agent (Linux), systemd unit.
* Job submit, single-task execution with internet access, logs in S3.
* mTLS, signed images (enforced).
* Basic UI: submit job, list tasks, view logs.

**V1**

* Windows Worker.
* Quotas per owner; priorities; preemption (soft).
* Observability stack (Prometheus/Loki/Grafana).
* Artifact retention policies.

**V2**

* GPU support (labels: `gpu=true`, NVIDIA runtime).
* Workflow DAGs (multi-task jobs).
* gVisor/Kata toggle per task.
* Spot/preemptible awareness; data locality.

---

## 17) Operational Runbook (Highlights)

* **Add worker**: install Docker → place `volunteer-agent` binary, config, certs → `systemctl enable --now volunteer-agent`.
* **Revoke worker**: mark `state=draining` → wait tasks complete → revoke cert → delete worker.
* **Incident**: queue backlog ↑ → scale workers or rate-limit job submissions.
* **Rotate CA**: dual-sign during transition; reissue worker certs gradually.

---

## 18) Why this meets your requirement

* **Internet access:** default `bridge` network → NAT egress from containers.
* **Safety:** no privileged containers, strong isolation & signed images.
* **Portability:** works on Linux and Windows (with Docker Desktop).
* **Scalability & reliability:** pull-based leasing, idempotent APIs, artifact offload to object storage.
* **Observability:** push-based telemetry works for volunteers behind NAT; comprehensive monitoring of both node health (CPU, memory, disk, network) and task-level metrics (per-container resource usage, logs); no inbound access or open ports required on volunteer machines; single observability stack (Prometheus/Loki/Grafana) for centralized visibility.

---

If you want, I can also generate:

* a **Docker Compose** stack for the Controller (API + Postgres + MinIO),
* a **real Go/Python worker** (not just pseudocode),
* and a **seed UI** to submit jobs and tail logs.

Say the word and I’ll drop the code + config templates in one go.
