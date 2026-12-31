# AI PRIVACY CASE SCANER

#### OVERVIEW
This is a **data pipeline** and **AI agent** for researching and summarizing data protection case law, combining CourtListener's **case law data** with Databricks-based **RAG** and **citation graph analysis**.

#### BUSINESS GOALS
- Enable **data protection specialists and researchers** to quickly find and understand relevant case law
- Summarize **opinions** and surface **citation relationships** between cases
- Support research workflows with both **semantic search** and citation-authority **signals** (ex: most-cited cases)

#### IMPLEMENTATION

Case law is fetched from **CourtListener** via a scheduled **GitHub Actions** pipeline which incrementally ingests new opinions using a checkpoint-based system (backfill/incremental). We chose this ingestion approach for reproducibility when cloning the repo. Indeed, Databricks' free tier **blocks outbound internet access** from inside the platform. With Github Actions, Data lands in a **Databricks Volume**, then flows into **Delta tables** for processing, citation graph analysis, and RAG-based retrieval.

#### TECHNICAL STACK

| LAYER | TECHNOLOGY | STATUS | 
|---|---|---|
| Data source | CourtListener REST API v4 | Implemented |
| Ingestion & Automation | GitHub Actions | Implemented |
| Compute & Storage | Databricks Platform (Unity Catalog, Delta Lake) | Planned |
| Analysis & Compute | Databricks Notebooks (Spark, GraphFrames) | Planned |
| Citation Graph | GraphFrames (PageRank, Citation Network) | Planned |
| Model serving | Databricks Model Serving | Planned |
| Backend API | FastAPI, hosted on Railway | Planned |
| Frontend for MVP | Chatbot UI 1 -> Python Flet (Flet Controls, Page State, Control Properties, Material & Cupertino) | Planned |
| Frontend for MLP | Chatbot UI 2 -> Flutter-Dart (Flutter Widget Tree, Widget Constructors, Material & Cupertino) | Planned |

#### Setup
1. **Create** a free [CourtListener account](https://www.courtlistener.com/sign-in/) and generate an **API token**: `Profile` --> `Account` --> `Developper Tools` --> `Your API Token`

2. **Create** a free [Databricks account](https://www.databricks.com/) and set it up:

- 2.1. **Generate** a **Personal Access Token** (PAT): `Profile (Letter Avatar)` --> `Settings` --> `Developer` --> `Access Tokens (Manage)` --> `Generate New Token`: the **scope** must be set to: `FILES` and `UNITY-CATALOG`

- 2.2. **Create** the target **Unity Catalog Volume** from **Databricks' workspace**: `Catalog` --> `Create` --> `Create a New Volume (Managed)`

- 2.3. **Set permissions** for the new volume: `Catalog` --> `Volume_You_Created` --> `Permissions` --> `Grant`: the persmission are: `READ VOLUME` and `WRITE VOLUME` 

3. **Fork** the Repo and set it up:

- 3.1. Turn on the **Scheduled Workflows** in the repo: `Actions` --> Select each workflow one after the other (`API Data Examples`, `API Data Ingestion - Incremental` and `API Data Ingestion - Historical Backfill`) --> `Meatball Menu` (near `Run Workflow`) --> `Enable Workflow`

- 3.2. Set **Worflow Permissions** to **Read and Write** in the repo: `Settings` --> `Actions` (left bar) --> `General` --> `Workflow Permissions` --> `Read and Write Permission`

- 3.3. Enable **Issues** in the repo: `Settings` --> `General` --> `Features` --> `Issues`

4. **GitHub Secrets**: in your repo settings, add:

| GITHUB SECRETS | WHAT IT IS ? | NOTES | STORED IN |
|---|---|---|---|
| `COURT_LISTENER_KEY`| The CourtListener API token to access case law data |----- | Github Secrets |
| `DATABRICKS_TOKEN_PUSH_VOLUME`| The Databricks Personal Access Token for uploading data to the Volume | API scope must be set to **`FILES`** for uploading and reading files| Github Secrets |
| `DATABRICKS_WORKSPACE_URL`| The Databricks Workspace URL to specify which workspace to send the data to: `https://dbc-xxxxxxxx.cloud.databricks.com` | ----- | Github Secrets |
| `DATABRICKS_VOLUME_PATH`| Target the Volume where data must land in: Databricks Workspace URL to specify which workspace to send the data to: `/Volumes/workspace/default/name_of_volume` | ----- | Github Secrets |

5. Fork the repo
6. ff
6. Have a look at the data examples (**Court Listener API's schema**) : [opinion_example.json](https://github.com/abdoulaity/ai-privacy-case-scanner-databricks/blob/main/data/api_data_examples/opinion_example.json) and [search_example.json](https://github.com/abdoulaity/ai-privacy-case-scanner-databricks/blob/main/data/api_data_examples/search_example.json)
7. **Ingestion Runs**: 
- 7.1. Trigger the **historical backfill workflow**: manually via **GitHub's UI** (`API Data Ingestion - Historical Backfill`) or the included notebook ([01_data_ingestion_court_listener]())
    - first run performs a historical backfill, subsequent runs fetch incrementally using a checkpoint.
6. See `ARCHITECTURE.md` for full pipeline design and technical decisions