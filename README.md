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
1. Create a free [CourtListener account](https://www.courtlistener.com/sign-in/) and generate an API token
2. Create a free [Databricks account](https://www.databricks.com/) and generate a Databricks Personal Access Token (PAT)
3. **Databricks**: in the UI, create the target Unity Catalog Volume, and manage permissions : add `READ VOLUME` and `WRITE VOLUME`
4. **GitHub Secrets**: in your repo settings, add:
| GITHUB SECRETS | WHAT IT IS ? | NOTES | STORED IN |
| :--- | :--- | :--- | :--- |
| `COURT_LISTENER_KEY`| The CourtListener API token to access case law data | | Github Secrets |
| `DATABRICKS_TOKEN_PUSH_VOLUME`| The Databricks Personal Access Token for uploading data to the Volume | API scope must be set to **`FILES`** for uploading and reading files| Github Secrets |
| `DATABRICKS_WORKSPACE_URL`| The Databricks Workspace URL to specify which workspace to send the data to: `https://dbc-xxxxxxxx.cloud.databricks.com` | | Github Secrets |
| `DATABRICKS_VOLUME_PATH`| Target the Volume where data must land in: Databricks Workspace URL to specify which workspace to send the data to: `/Volumes/workspace/default/name_of_volume` | | Github Secrets |

5. Clone the repo
6. Have a look at data examples : ddd and ss
7. **Run ingestion**: trigger the workflow manually (`workflow_dispatch`, via GitHub's UI or the included Databricks trigger notebook) first run performs a historical backfill, subsequent runs fetch incrementally using a checkpoint.
6. See `ARCHITECTURE.md` for full pipeline design and technical decisions