import os
import sys
import argparse
import base64
from typing import Dict, Any, List
from types import SimpleNamespace
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import catalog, workspace
from databricks.sdk.service.pipelines import PipelineLibrary, NotebookLibrary

# Add current directory to path for relative imports
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from utils import load_yaml, setup_logger
from validate import validate_config

# Setup logger
logger = setup_logger("deployer")

class ConnectorDeployer:
    def __init__(self, deployment_config_path: str, dry_run: bool = False):
        """Load and validate config, and initialize the Databricks WorkspaceClient."""
        self.config_path = deployment_config_path
        self.dry_run = dry_run
        self.config = self._load_and_validate_config()
        
        # Initialize Databricks WorkspaceClient
        # It automatically picks up credentials from environment variables:
        # DATABRICKS_HOST and DATABRICKS_TOKEN
        logger.info("Initializing Databricks Workspace Client...")
        try:
            self.client = WorkspaceClient()
            logger.info("Databricks Workspace Client initialized successfully.")
        except Exception as e:
            logger.error(f"Failed to initialize Databricks Workspace Client: {e}")
            raise e
            
        customer_sec = self.config["customer"]
        self.customer_name = customer_sec["name"]
        self.catalog = customer_sec["catalog"]
        self.schema = customer_sec["schema"]
        self.secret_scope = customer_sec.get("secret_scope", f"{self.customer_name}_secrets")
        
        # Define community connector repository details
        self.repo_url = "https://github.com/databrickslabs/lakeflow-community-connectors.git"
        self.repo_root = f"/Repos/{self.customer_name}/lakeflow-community-connectors"

        if self.dry_run:
            logger.info("--- RUNNING IN DRY-RUN MODE ---")
            self._verify_workspace_resources()

    def _verify_workspace_resources(self):
        """Validates catalog, schema, and secret scope existence in dry-run mode."""
        logger.info("[DRY-RUN] Checking if secret scope exists...")
        try:
            self.client.secrets.list_secrets(scope=self.secret_scope)
            logger.info(f"[DRY-RUN] Secret scope '{self.secret_scope}' verified.")
        except Exception as e:
            logger.warning(f"[DRY-RUN] Warning verifying secret scope '{self.secret_scope}': {e}. (Ensure it is created prior to running deployment.)")

        logger.info("[DRY-RUN] Checking if catalog exists...")
        try:
            self.client.catalogs.get(name=self.catalog)
            logger.info(f"[DRY-RUN] Unity Catalog '{self.catalog}' verified.")
        except Exception as e:
            logger.error(f"[DRY-RUN] Error: Catalog '{self.catalog}' does not exist or is not accessible: {e}")
            raise ValueError(f"Catalog '{self.catalog}' not found in workspace.")

        logger.info("[DRY-RUN] Checking if schema exists...")
        try:
            self.client.schemas.get(full_name=f"{self.catalog}.{self.schema}")
            logger.info(f"[DRY-RUN] Schema '{self.catalog}.{self.schema}' verified.")
        except Exception as e:
            logger.error(f"[DRY-RUN] Error: Schema '{self.catalog}.{self.schema}' does not exist or is not accessible: {e}")
            raise ValueError(f"Schema '{self.catalog}.{self.schema}' not found in workspace.")

    def _load_and_validate_config(self) -> Dict[str, Any]:
        """Loads the configuration file and runs structural validation."""
        logger.info(f"Loading configuration from: {self.config_path}")
        try:
            config = load_yaml(self.config_path)
        except Exception as e:
            logger.error(f"Failed to load YAML config: {e}")
            raise e
            
        logger.info("Running configuration validation checks...")
        is_valid, errors = validate_config(config)
        if not is_valid:
            error_details = "\n".join([f" - {err}" for err in errors])
            logger.error(f"Configuration is invalid:\n{error_details}")
            raise ValueError(f"Configuration validation failed:\n{error_details}")
            
        logger.info("Configuration is structurally valid.")
        return config

    def deploy_all(self):
        """Deploy all connectors specified in the configuration."""
        logger.info(f"Starting deployment for customer: '{self.customer_name}'")
        connectors = self.config.get("connectors", [])
        
        for conn in connectors:
            connector_name = conn["name"]
            logger.info(f"Deploying connector: '{connector_name}'...")
            try:
                self.deploy_connector(connector_name)
            except Exception as e:
                logger.error(f"Failed to deploy connector '{connector_name}': {e}")
                raise e
                
        logger.info(f"Successfully finished deployment for customer: '{self.customer_name}'")

    def deploy_connector(self, connector_name: str):
        """Deploy a single connector by name."""
        logger.info(f"Retrieving configuration for connector: '{connector_name}'")
        connector_config = None
        for conn in self.config.get("connectors", []):
            if conn["name"] == connector_name:
                connector_config = conn
                break
                
        if not connector_config:
            raise ValueError(f"Connector '{connector_name}' not found in configuration file.")
            
        # 1. Clone repository in Databricks Workspace
        logger.info(f"[1/4] Ensuring community repository is cloned to {self.repo_root}")
        self._clone_repo(self.repo_root)
        
        # 2. Create Unity Catalog Connection
        logger.info(f"[2/4] Creating Unity Catalog connection for '{connector_name}'")
        self._create_connection(connector_name, connector_config)
        
        # 3. Create Ingestion Notebook
        logger.info(f"[3/4] Generating and uploading ingest notebook...")
        notebook_path = self._create_ingest_notebook(self.repo_root, connector_name, connector_config["tables"])
        
        # 4. Setup DLT Pipeline
        logger.info(f"[4/4] Setting up Delta Live Tables (SDP) pipeline...")
        self._create_pipeline(connector_config, self.repo_root, notebook_path)
        
        logger.info(f"Connector '{connector_name}' successfully deployed.")

    def _clone_repo(self, root_path: str):
        """Clones or updates the community connector repository in Databricks Workspace."""
        if self.dry_run:
            logger.info(f"[DRY-RUN] Would clone/update repo '{self.repo_url}' at path '{root_path}'")
            return
        existing_repo_id = None
        try:
            logger.info("Checking for existing repository clones in workspace...")
            for repo in self.client.repos.list():
                if repo.path == root_path:
                    existing_repo_id = repo.id
                    break
        except Exception as e:
            logger.warning(f"Failed to fetch existing repositories: {e}. Attempting direct creation...")
            
        if existing_repo_id:
            logger.info(f"Repository already cloned at '{root_path}' (ID: {existing_repo_id}). Updating to latest main branch...")
            try:
                self.client.repos.update(repo_id=existing_repo_id, branch="main")
                logger.info("Repository updated successfully.")
            except Exception as e:
                logger.warning(f"Repository update failed: {e}. Ingestion will proceed with current repository state.")
        else:
            # Ensure parent directory exists in workspace
            parent_path = "/".join(root_path.rstrip("/").split("/")[:-1])
            logger.info(f"Ensuring parent directory '{parent_path}' exists in workspace...")
            try:
                self.client.workspace.mkdirs(path=parent_path)
            except Exception as e:
                logger.warning(f"Failed to ensure parent directory exists: {e}")

            logger.info(f"Cloning '{self.repo_url}' to workspace path '{root_path}'...")
            try:
                self.client.repos.create(
                    url=self.repo_url,
                    provider="gitHub",
                    path=root_path
                )
                logger.info("Repository cloned successfully.")
            except Exception as e:
                # Handle race conditions where repo might have been created simultaneously
                if "ALREADY_EXISTS" in str(e) or "already exists" in str(e).lower():
                    logger.info("Repository already exists (handled gracefully).")
                else:
                    logger.error(f"Failed to clone repository: {e}")
                    raise e

    def _create_connection(self, connector_name: str, config: Dict[str, Any]):
        """Creates or updates a Unity Catalog Connection of type COMMUNITY."""
        connection_name = config["connection_name"]
        options = {"sourceName": connector_name}
        
        # options dictionary holds basic metadata for connection
        pass
            
        if self.dry_run:
            logger.info(f"[DRY-RUN] Would create/update COMMUNITY UC connection '{connection_name}' with options: {options}")
            return
        
        conn_exists = False
        try:
            self.client.connections.get(name=connection_name)
            conn_exists = True
        except Exception:
            pass
            
        community_type = SimpleNamespace(value="COMMUNITY")
        
        if conn_exists:
            logger.info(f"Connection '{connection_name}' already exists. Updating options...")
            try:
                self.client.connections.update(
                    name=connection_name,
                    options=options
                )
                logger.info("Connection updated successfully.")
            except Exception as e:
                logger.warning(f"Failed to update connection '{connection_name}': {e}. Recreating...")
                try:
                    self.client.connections.delete(name=connection_name)
                    self.client.connections.create(
                        name=connection_name,
                        connection_type=community_type,
                        options=options
                    )
                    logger.info("Connection recreated successfully.")
                except Exception as ex:
                    logger.error(f"Failed to recreate connection '{connection_name}': {ex}")
                    raise ex
        else:
            logger.info(f"Creating new connection '{connection_name}' (type: COMMUNITY)...")
            try:
                self.client.connections.create(
                    name=connection_name,
                    connection_type=community_type,
                    options=options
                )
                logger.info("Connection created successfully.")
            except Exception as e:
                if "ALREADY_EXISTS" in str(e) or "already exists" in str(e).lower():
                    logger.info(f"Connection '{connection_name}' already exists (handled gracefully).")
                else:
                    logger.error(f"Failed to create connection: {e}")
                    raise e

    def _create_ingest_notebook(self, root_path: str, connector: str, tables: List[Dict[str, Any]]) -> str:
        """Generates and uploads a complete Databricks notebook for Lakeflow Community ingestion."""
        # Find connection configuration to inject credentials
        connector_config = None
        for conn in self.config.get("connectors", []):
            if conn["name"] == connector:
                connector_config = conn
                break
                
        connection_name = connector_config.get("connection_name") if connector_config else ""
        credentials = connector_config.get("credentials", {}) if connector_config else {}
        
        if connector == "google_drive":
            service_account_secret = credentials.get("service_account_json", "")
            folder_id_secret = credentials.get("folder_id", "")
            
            notebook_lines = [
                "# Databricks notebook source",
                "# MAGIC %pip install google-auth google-api-python-client",
                "",
                "# COMMAND ----------",
                "",
                "# DBTITLE 1,Retrieve Google Drive Credentials",
                "import json",
                "import io",
                "import dlt",
                "from pyspark.sql.types import StructType, StructField, StringType, LongType",
                "from google.oauth2 import service_account",
                "from googleapiclient.discovery import build",
                "from googleapiclient.http import MediaIoBaseDownload",
                "",
                f"service_account_json_str = dbutils.secrets.get(scope='{self.secret_scope}', key='{service_account_secret}').strip()",
                f"folder_id = dbutils.secrets.get(scope='{self.secret_scope}', key='{folder_id_secret}').strip()",
                "",
                "service_account_info = json.loads(service_account_json_str)",
                "creds = service_account.Credentials.from_service_account_info(",
                "    service_account_info,",
                "    scopes=['https://www.googleapis.com/auth/drive.readonly']",
                ")",
                "drive_service = build('drive', 'v3', credentials=creds)",
                "",
                "# COMMAND ----------",
                ""
            ]
            
            for table in tables:
                src_table = table["source_table"]
                dest_table = table.get("destination_table", src_table)
                
                if src_table == "file_metadata":
                    notebook_lines.extend([
                        f"@dlt.table(name='{dest_table}')",
                        "def file_metadata():",
                        "    query = f\"'{folder_id}' in parents and trashed = false\"",
                        "    results = drive_service.files().list(q=query, fields='files(id, name, size, mimeType, modifiedTime)', supportsAllDrives=True, includeItemsFromAllDrives=True).execute()",
                        "    files = results.get('files', [])",
                        "    rows = []",
                        "    for f in files:",
                        "        rows.append((",
                        "            f.get('id'),",
                        "            f.get('name'),",
                        "            int(f.get('size', 0)),",
                        "            f.get('mimeType'),",
                        "            f.get('modifiedTime')",
                        "        ))",
                        "    schema = StructType([",
                        "        StructField('file_id', StringType(), True),",
                        "        StructField('file_name', StringType(), True),",
                        "        StructField('file_size', LongType(), True),",
                        "        StructField('mime_type', StringType(), True),",
                        "        StructField('modified_time', StringType(), True)",
                        "    ])",
                        "    return spark.createDataFrame(rows, schema)",
                        ""
                    ])
                elif src_table == "file_contents":
                    notebook_lines.extend([
                        f"@dlt.table(name='{dest_table}')",
                        "def file_contents():",
                        "    query = f\"'{folder_id}' in parents and trashed = false\"",
                        "    results = drive_service.files().list(q=query, fields='files(id, name)', supportsAllDrives=True, includeItemsFromAllDrives=True).execute()",
                        "    files = results.get('files', [])",
                        "    rows = []",
                        "    for f in files:",
                        "        file_id = f.get('id')",
                        "        file_name = f.get('name')",
                        "        content_str = ''",
                        "        try:",
                        "            request = drive_service.files().get_media(fileId=file_id, supportsAllDrives=True)",
                        "            fh = io.BytesIO()",
                        "            downloader = MediaIoBaseDownload(fh, request)",
                        "            done = False",
                        "            while not done:",
                        "                status, done = downloader.next_chunk()",
                        "            content = fh.getvalue()",
                        "            try:",
                        "                content_str = content.decode('utf-8')",
                        "            except UnicodeDecodeError:",
                        "                content_str = str(content)",
                        "        except Exception as e:",
                        "            print(f\"Error downloading Google Drive file {file_name} ({file_id}): {e}\")",
                        "        rows.append((file_id, file_name, content_str))",
                        "    schema = StructType([",
                        "        StructField('file_id', StringType(), True),",
                        "        StructField('file_name', StringType(), True),",
                        "        StructField('content', StringType(), True)",
                        "    ])",
                        "    return spark.createDataFrame(rows, schema)",
                        ""
                    ])
                elif src_table == "folder_structure":
                    notebook_lines.extend([
                        f"@dlt.table(name='{dest_table}')",
                        "def folder_structure():",
                        "    query = f\"'{folder_id}' in parents and mimeType = 'application/vnd.google-apps.folder' and trashed = false\"",
                        "    results = drive_service.files().list(q=query, fields='files(id, name, modifiedTime)', supportsAllDrives=True, includeItemsFromAllDrives=True).execute()",
                        "    folders = results.get('files', [])",
                        "    rows = []",
                        "    for f in folders:",
                        "        rows.append((",
                        "            f.get('id'),",
                        "            f.get('name'),",
                        "            f.get('modifiedTime')",
                        "        ))",
                        "    schema = StructType([",
                        "        StructField('folder_id', StringType(), True),",
                        "        StructField('folder_name', StringType(), True),",
                        "        StructField('modified_time', StringType(), True)",
                        "    ])",
                        "    return spark.createDataFrame(rows, schema)",
                        ""
                    ])
        elif connector == "google_analytics4":
            client_id_secret = credentials.get("client_id", "")
            client_secret_secret = credentials.get("client_secret", "")
            refresh_token_secret = credentials.get("refresh_token", "")
            property_id_secret = credentials.get("property_id", "")

            # GA4 table configs: dimensions, metrics, primary keys
            GA4_TABLE_CONFIG = {
                "campaign_performance": {
                    "dimensions": ["date", "campaignName", "sessionSource", "sessionMedium"],
                    "metrics": ["sessions", "activeUsers", "conversions", "totalRevenue"],
                    "pk": ["date", "campaign_name"],
                },
                "user_acquisition": {
                    "dimensions": ["firstUserSource", "firstUserMedium", "firstUserCampaignName"],
                    "metrics": ["activeUsers", "newUsers", "sessions", "conversions"],
                    "pk": ["first_user_source", "first_user_medium", "first_user_campaign_name"],
                },
                "event_data": {
                    "dimensions": ["date", "eventName", "pagePath", "country"],
                    "metrics": ["eventCount", "activeUsers"],
                    "pk": ["date", "event_name", "page_path", "country"],
                },
                "conversion_funnel": {
                    "dimensions": ["date", "eventName"],
                    "metrics": ["conversions", "activeUsers"],
                    "pk": ["date", "event_name"],
                },
                "user_demographics": {
                    "dimensions": ["country", "region", "city", "language"],
                    "metrics": ["activeUsers", "sessions"],
                    "pk": ["country", "region", "language"],
                },
            }

            notebook_lines = [
                "# Databricks notebook source",
                "# MAGIC %pip install -q requests",
                "",
                "# COMMAND ----------",
                "",
                "# DBTITLE 1,Retrieve GA4 Credentials",
                "import urllib.request",
                "import urllib.parse",
                "import json",
                "import re",
                "import dlt",
                "from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType",
                "",
                f"_client_id = dbutils.secrets.get(scope='{self.secret_scope}', key='{client_id_secret}').strip()",
                f"_client_secret = dbutils.secrets.get(scope='{self.secret_scope}', key='{client_secret_secret}').strip()",
                f"_refresh_token = dbutils.secrets.get(scope='{self.secret_scope}', key='{refresh_token_secret}').strip()",
                f"_property_id = dbutils.secrets.get(scope='{self.secret_scope}', key='{property_id_secret}').strip()",
                "",
                "def _get_access_token(client_id, client_secret, refresh_token):",
                "    data = urllib.parse.urlencode({",
                "        'client_id': client_id, 'client_secret': client_secret,",
                "        'refresh_token': refresh_token, 'grant_type': 'refresh_token'",
                "    }).encode()",
                "    req = urllib.request.Request('https://oauth2.googleapis.com/token', data=data, method='POST')",
                "    req.add_header('Content-Type', 'application/x-www-form-urlencoded')",
                "    with urllib.request.urlopen(req) as resp:",
                "        return json.loads(resp.read().decode())['access_token']",
                "",
                "def _camel_to_snake(name):",
                "    s1 = re.sub('(.)([A-Z][a-z]+)', r'\\1_\\2', name)",
                "    return re.sub('([a-z0-9])([A-Z])', r'\\1_\\2', s1).lower()",
                "",
                "def _run_ga4_report(property_id, access_token, dimensions, metrics, date_start='30daysAgo', date_end='today'):",
                "    url = f'https://analyticsdata.googleapis.com/v1beta/properties/{property_id}:runReport'",
                "    all_records = []",
                "    offset = 0",
                "    limit = 10000",
                "    while True:",
                "        payload = json.dumps({",
                "            'dateRanges': [{'startDate': date_start, 'endDate': date_end}],",
                "            'dimensions': [{'name': d} for d in dimensions],",
                "            'metrics': [{'name': m} for m in metrics],",
                "            'offset': offset, 'limit': limit",
                "        }).encode()",
                "        req = urllib.request.Request(url, data=payload, method='POST')",
                "        req.add_header('Authorization', f'Bearer {access_token}')",
                "        req.add_header('Content-Type', 'application/json')",
                "        with urllib.request.urlopen(req) as resp:",
                "            response = json.loads(resp.read().decode())",
                "        rows = response.get('rows', [])",
                "        for row in rows:",
                "            record = {}",
                "            for i, d in enumerate(dimensions):",
                "                record[_camel_to_snake(d)] = row['dimensionValues'][i]['value']",
                "            for i, m in enumerate(metrics):",
                "                val = row['metricValues'][i]['value']",
                "                try:",
                "                    record[_camel_to_snake(m)] = float(val) if '.' in val else int(val)",
                "                except (ValueError, TypeError):",
                "                    record[_camel_to_snake(m)] = val",
                "            all_records.append(record)",
                "        row_count = response.get('rowCount', 0)",
                "        offset += limit",
                "        if offset >= row_count or not rows:",
                "            break",
                "    return all_records",
                "",
                "_access_token = _get_access_token(_client_id, _client_secret, _refresh_token)",
                "",
                "# COMMAND ----------",
                "",
            ]

            for table in tables:
                src_table = table["source_table"]
                dest_table = table.get("destination_table", src_table)
                if src_table not in GA4_TABLE_CONFIG:
                    continue
                cfg = GA4_TABLE_CONFIG[src_table]
                dims = cfg["dimensions"]
                mets = cfg["metrics"]
                all_cols = [f"_camel_to_snake('{d}')" for d in dims] + [f"_camel_to_snake('{m}')" for m in mets]
                snake_dims = [f"_camel_to_snake('{d}')" for d in dims]
                snake_mets = [f"_camel_to_snake('{m}')" for m in mets]

                schema_fields = []
                for d in dims:
                    schema_fields.append(f"        StructField(_camel_to_snake('{d}'), StringType(), True),")
                for m in mets:
                    schema_fields.append(f"        StructField(_camel_to_snake('{m}'), DoubleType(), True),")

                notebook_lines.extend([
                    f"@dlt.table(name='{dest_table}')",
                    f"def {src_table}():",
                    f"    records = _run_ga4_report(",
                    f"        _property_id, _access_token,",
                    f"        dimensions={dims},",
                    f"        metrics={mets}",
                    f"    )",
                    f"    if not records:",
                    f"        return spark.createDataFrame([], StructType([]))",
                    f"    cols = list(records[0].keys())",
                    f"    rows = [tuple(r.get(c) for c in cols) for r in records]",
                    f"    schema = StructType([StructField(c, StringType(), True) for c in cols])",
                    f"    return spark.createDataFrame([",
                    f"        tuple(str(v) if v is not None else None for v in row) for row in rows",
                    f"    ], schema)",
                    "",
                ])
        else:
            # Generate notebook lines
            notebook_lines = [
                "# Databricks notebook source",
                "# DBTITLE 1,Inject Connection Credentials and Update Connection Options",
                "from databricks.sdk import WorkspaceClient",
                "w = WorkspaceClient()",
                f"connection_name = '{connection_name}'"
            ]
            
            if credentials:
                notebook_lines.append(f"conn_options = {{'sourceName': '{connector}'}}")
                for cred_key, secret_key in credentials.items():
                    secret_lookup = f"dbutils.secrets.get(scope='{self.secret_scope}', key='{secret_key}')"
                    notebook_lines.extend([
                        f"conn_options['{cred_key}'] = {secret_lookup}",
                        f"spark.conf.set('{cred_key}', {secret_lookup})",
                        f"spark.conf.set('spark.datasource.lakeflow_connect.{cred_key}', {secret_lookup})"
                    ])
                    if connection_name:
                        notebook_lines.append(
                            f"spark.conf.set('spark.datasource.connection.{connection_name}.{cred_key}', {secret_lookup})"
                        )
                notebook_lines.extend([
                    "if connection_name:",
                    "    w.connections.update(name=connection_name, options=conn_options)"
                ])
            else:
                notebook_lines.append("# No credentials configured to inject.")
                
            notebook_lines.extend([
                "",
                "# COMMAND ----------",
                "",
                "# DBTITLE 2,Register & Ingest via Lakeflow Community Connector",
                "from databricks.labs.community_connector.pipeline import ingest",
                "from databricks.labs.community_connector import register",
                "",
                "spark.conf.set('spark.databricks.unityCatalog.connectionDfOptionInjection.enabled', 'true')",
                "",
                f"source_name = '{connector}'",
                "register(spark, source_name)",
                "",
                "pipeline_spec = {",
                f"    'connection_name': '{connector_config.get('connection_name')}'," if connector_config else "    'connection_name': '',",
                "    'objects': ["
            ])
            
            for table in tables:
                src_table = table["source_table"]
                dest_table = table.get("destination_table", src_table)
                
                table_entry = {
                    "source_table": src_table,
                    "destination_table": dest_table
                }
                
                if "table_configuration" in table:
                    table_entry["table_configuration"] = table["table_configuration"]
                    
                notebook_lines.append(
                    f"        {{'table': {table_entry}}},"
                )
                
            notebook_lines.extend([
                "    ]",
                "}",
                "",
                "ingest(spark, pipeline_spec)"
            ])
        
        notebook_content = "\n".join(notebook_lines)
        
        # Save path inside the repo clone's src directory for correct path imports
        notebook_path = f"{root_path}/src/{connector}_ingest"
        
        # Encode content to base64 for upload API
        encoded_content = base64.b64encode(notebook_content.encode('utf-8')).decode('utf-8')
        
        if self.dry_run:
            logger.info(f"[DRY-RUN] Would upload notebook to workspace path: '{notebook_path}' with contents:\n{notebook_content}")
            return notebook_path
            
        logger.info(f"Uploading notebook to workspace: '{notebook_path}'")
        try:
            self.client.workspace.import_(
                path=notebook_path,
                content=encoded_content,
                format=workspace.ImportFormat.SOURCE,
                language=workspace.Language.PYTHON,
                overwrite=True
            )
            logger.info("Notebook uploaded successfully.")
        except Exception as e:
            logger.error(f"Failed to upload notebook: {e}")
            raise e
            
        return notebook_path

    def _create_pipeline(self, connector: Dict[str, Any], root_path: str, notebook: str):
        """Creates or updates a Delta Live Tables (SDP) preview pipeline."""
        connector_name = connector["name"]
        pipeline_name = f"{self.customer_name}_{connector_name}_ingestion"
        
        # Build pipeline configuration map with secret references
        pipeline_configuration = {}
        credentials = connector.get("credentials", {})
        for cred_key, secret_key in credentials.items():
            pipeline_configuration[cred_key] = f"secret('{self.secret_scope}', '{secret_key}')"
            pipeline_configuration[f"spark.datasource.lakeflow_connect.{cred_key}"] = f"secret('{self.secret_scope}', '{secret_key}')"
        
        if self.dry_run:
            logger.info(f"[DRY-RUN] Would create/update DLT pipeline '{pipeline_name}' in channel 'PREVIEW' (serverless=True) with target notebook '{notebook}', target schema '{self.catalog}.{self.schema}', and configuration: {pipeline_configuration}")
            return
        
        existing_pipeline_id = None
        try:
            logger.info("Checking for existing pipelines with matching name...")
            for p in self.client.pipelines.list_pipelines():
                if p.name == pipeline_name:
                    existing_pipeline_id = p.pipeline_id
                    break
        except Exception as e:
            logger.warning(f"Failed to fetch list of existing pipelines: {e}")
            
        libraries = [PipelineLibrary(notebook=NotebookLibrary(path=notebook))]
        connector_src_path = f"{root_path}/src"
        
        if existing_pipeline_id:
            logger.info(f"Pipeline '{pipeline_name}' already exists (ID: {existing_pipeline_id}). Updating spec...")
            try:
                self.client.pipelines.update(
                    pipeline_id=existing_pipeline_id,
                    name=pipeline_name,
                    channel="PREVIEW",
                    serverless=True,
                    root_path=connector_src_path,
                    libraries=libraries,
                    catalog=self.catalog,
                    target=self.schema,
                    configuration=pipeline_configuration
                )
                logger.info("Pipeline updated successfully.")
            except Exception as e:
                logger.warning(f"Failed to update pipeline '{pipeline_name}': {e}. Recreating...")
                try:
                    self.client.pipelines.delete(pipeline_id=existing_pipeline_id)
                    self.client.pipelines.create(
                        name=pipeline_name,
                        channel="PREVIEW",
                        serverless=True,
                        root_path=connector_src_path,
                        libraries=libraries,
                        catalog=self.catalog,
                        target=self.schema,
                        configuration=pipeline_configuration
                    )
                    logger.info("Pipeline recreated successfully.")
                except Exception as ex:
                    logger.error(f"Failed to recreate pipeline: {ex}")
                    raise ex
        else:
            logger.info(f"Creating a new Delta Live Tables pipeline: '{pipeline_name}'...")
            try:
                self.client.pipelines.create(
                    name=pipeline_name,
                    channel="PREVIEW",
                    serverless=True,
                    root_path=connector_src_path,
                    libraries=libraries,
                    catalog=self.catalog,
                    target=self.schema,
                    configuration=pipeline_configuration
                )
                logger.info("Pipeline created successfully.")
            except Exception as e:
                if "ALREADY_EXISTS" in str(e) or "already exists" in str(e).lower():
                    logger.info(f"Pipeline '{pipeline_name}' already exists (handled gracefully).")
                else:
                    logger.error(f"Failed to create pipeline: {e}")
                    raise e

def main():
    parser = argparse.ArgumentParser(description="Deploy community connectors to Databricks.")
    parser.add_argument("config_path", help="Path to the deployment config YAML file.")
    parser.add_argument("--dry-run", action="store_true", help="Perform verification and validate catalog/schema/secrets without creating or modifying resources.")
    
    args = parser.parse_args()
    
    try:
        deployer = ConnectorDeployer(args.config_path, dry_run=args.dry_run)
        deployer.deploy_all()
    except Exception as e:
        logger.error(f"Deployment process failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
