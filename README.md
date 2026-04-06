# Neo4j GDS on Azure Databricks

> In early 2026, I needed a runnable example of Neo4j Graph Data Science (GDS) integrated
> with a Databricks cluster. I checked public repositories and didn't find one. So I built it.
> This notebook is that example. If you find others, please share.

**Audience:** Databricks engineers who want to run graph algorithms over data already in
Delta Lake or accessible via Spark — without exporting it first.

## What This Demo Shows

- How to connect an Azure Databricks classic cluster to Neo4j AuraDS via the
  `graphdatascience` Python client (no Maven JARs, no Spark Connector)
- Running community detection (Louvain), centrality (Betweenness, PageRank), and
  connectivity analysis (WCC) on real data
- Sending graph data to Neo4j GDS via the Arrow protocol directly from pandas DataFrames
- Reading GDS results back to a **Spark DataFrame** for downstream analytics

## Architecture

```
Azure Databricks (classic cluster, DBR 13.3 LTS)
  → Spark: load + transform data
  → graphdatascience Python client → Neo4j AuraDS (GDS server-side, bolt+TLS)
  → GDS algorithms: WCC, Betweenness Centrality, Louvain, PageRank
  → stream results back to Spark DataFrame
```

**Neo4j AuraDS** is AuraDB with the GDS plugin built in. The `graphdatascience` Python client
connects directly via bolt+TLS — no separate session provisioning or API keys required.

## Quick Start (~5 min — Phase A)

Validate the full stack in about 5 minutes using a built-in 34-node dataset.

### Step 1 — Create a Neo4j AuraDS instance

1. Go to [console.neo4j.io](https://console.neo4j.io) and sign in.
2. Click **+ New instance** → select **AuraDS**.
   - _AuraDS includes the GDS plugin. AuraDB Free and AuraDB Professional do not include
     GDS and will not work with this notebook._
3. Choose a cloud region. Click **Create**.
4. Download the credentials file when prompted — it contains the URI and generated password.
   - **Connection URI** — `neo4j+s://<instance-id>.databases.neo4j.io`
   - **Username** — `neo4j` (always)
   - **Password** — the generated password from the credentials file
   - _Store the credentials file securely. If you lose the password, you must reset it
     from the instance settings page._
5. Wait for the instance status to show **Running** (~1–2 min).

### Step 2 — Create an Azure Databricks classic cluster

1. In your Azure Databricks workspace, click **Compute** in the left sidebar.
2. Click **+ Create compute**.
3. Set **Databricks Runtime Version** to **13.3 LTS (Spark 3.4.1, Scala 2.12)**.
   - _Other recent LTS versions may work, but 13.3 LTS is tested._
4. Leave all other settings at defaults. Click **Create compute**.
5. Wait for the cluster to show **Running** (~5–10 min).

> **Serverless compute not supported.** This notebook requires a classic all-purpose
> cluster. Serverless SQL warehouses and serverless jobs compute do not support the
> `graphdatascience` Arrow protocol used in `gds.graph.construct()`.

### Step 3 — Import the notebook

1. In Databricks, click **Workspace** in the left sidebar → **Import**.
2. Choose **File** → select `neo4j_aura_analytics_on_databricks.ipynb` from your local
   checkout, or choose **URL** and paste the raw GitHub URL.
3. The notebook opens attached to your running cluster.

### Step 4 — Fill in credentials

1. In the notebook, find **`cell-config`** (the second code cell).
2. Replace the three placeholder values:
   ```python
   NEO4J_URI      = "neo4j+s://<your-instance-id>.databases.neo4j.io"
   NEO4J_PASSWORD = "<your-auradb-instance-password>"
   AURA_INSTANCEID = "<your-instance-id>"   # 8-char hex from the URI
   ```
   Leave `NEO4J_USERNAME = "neo4j"` unchanged.

### Step 5 — Run Phase A cells

1. Run **`cell-install`** — installs `graphdatascience==1.20`, `neo4j`, `pandas`, `networkx`.
   Takes ~1–2 min; triggers an automatic Python kernel restart.
   _After restart, do not re-run `cell-install`._
2. Run **`cell-config`** and **`cell-driver-init`** to re-initialize the session.
3. Continue running all cells through the **Phase A** section.

**Expected Phase A outputs:**

| Cell | What it does | Expected output |
|---|---|---|
| `cell-driver-init` | Connects to AuraDS | `Connected to Neo4j GDS version: X.X` |
| `cell-a1-write-karate` | Builds Karate Club as pandas DataFrames | `34 nodes, 156 edges (undirected)` |
| `cell-a2-session` | Verifies GDS connection | `GDS connection verified ✓` |
| `cell-a3-project` | Constructs GDS in-memory graph via Arrow | `34 nodes, 156 rels` |
| `cell-a4-algorithms` | Runs Louvain + PageRank | `Louvain + PageRank complete.` |
| `cell-a5-stream` | Streams results to pandas | `Louvain communities found: 4` (or similar ≥ 2) |
| `cell-a6-cleanup` | Drops GDS graph | `Stack verified: Azure Databricks → AuraDS GDS → pandas ✓` |

**Expected final result:** Multiple Louvain communities with nodes 0 and 33 (the club
leaders) as the top PageRank nodes — matching the known real-world split of Zachary's
Karate Club. ✓

## Full Demo: NYC Subway Bottleneck Analysis (~55 min — Phase B)

Answers: **which stations, if disrupted, would most severely affect the NYC subway network?**

Loads the MTA GTFS static feed with Spark, derives a stop-adjacency graph, and runs:

- **WCC** — is the network fully connected?
- **Betweenness Centrality** — which stations are bottlenecks?
- **Louvain** — which natural transit communities emerge?

Results are returned to a Spark DataFrame (1,488 enriched stops).

**To run Phase B:** after Phase A completes, continue running all cells in the Phase B
section without restarting the cluster. The `gds` connection established in `cell-driver-init`
persists across phases.

### Known behavior: `cell-b6-project` may time out on cold start

On a freshly started AuraDS instance, `cell-b6-project` may throw a
`FlightUnavailableError` after ~15–18 minutes. Re-run the cell immediately —
the second execution completes in seconds. This is a one-time AuraDS warm-up
cost, not a recurring delay.

### Known behavior: `cell-b8-stream` is slow

`cell-b8-stream` streams three GDS algorithm results back to pandas one property at a time.
On a 1,488-node graph this takes **15–20 minutes per property stream**. The cell comment
warns: `# May be long running, can take over 15 minutes to complete! Please be patient :-)`

Do not interrupt the cell. Let each stream complete before the next begins.

## Cluster Requirements

| Setting | Value |
|---|---|
| Platform | Azure Databricks (classic cluster) |
| Databricks Runtime | 13.3 LTS (Spark 3.4.1, Scala 2.12) |
| Python libraries | `graphdatascience==1.20`, `neo4j`, `pandas>=1.5.0,<2.0`, `networkx` (installed via `cell-install`) |
| Maven libraries | None |
| Neo4j backend | Neo4j AuraDS (GDS plugin included) |

## Related Resources

- [Neo4j GDS Documentation](https://neo4j.com/docs/graph-data-science/current/)
- [graphdatascience Python Client](https://neo4j.com/docs/graph-data-science-client/current/)
- [Neo4j AuraDS](https://neo4j.com/cloud/platform/aura-graph-data-science/)
- [MTA GTFS Developer Resources](https://web.mta.info/developers/)
