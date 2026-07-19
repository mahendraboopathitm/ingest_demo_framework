import os
import sys
import argparse
import shutil
import yaml

# We conditionally import questionary so that non-interactive mode doesn't strictly crash 
# if dependencies aren't installed yet, but we expect it to be there for the wizard.
try:
    import questionary
except ImportError:
    questionary = None

def get_available_connectors(base_dir):
    connectors_dir = os.path.join(base_dir, "connectors")
    if not os.path.exists(connectors_dir):
        return []
    return [d for d in os.listdir(connectors_dir) if os.path.isdir(os.path.join(connectors_dir, d))]

def generate_databricks_bundle(client_name, catalog, schema, selected_connectors, out_dir):
    """Generate a databricks.yml Asset Bundle configuration."""
    
    # We define a basic DAB structure. The pipelines will be added under resources.
    bundle_data = {
        "bundle": {
            "name": f"{client_name}_ingestion_bundle"
        },
        "variables": {
            "catalog": {"default": catalog},
            "schema": {"default": schema}
        },
        "resources": {
            "pipelines": {}
        },
        "targets": {
            "dev": {
                "default": True,
                "mode": "development",
                "workspace": {
                    "host": "https://<REPLACE_WITH_YOUR_WORKSPACE_HOST>.cloud.databricks.com"
                }
            },
            "prod": {
                "mode": "production",
                "workspace": {
                    "host": "https://<REPLACE_WITH_YOUR_WORKSPACE_HOST>.cloud.databricks.com"
                }
            }
        }
    }
    
    for conn in selected_connectors:
        pipeline_name = f"{conn}_ingest"
        bundle_data["resources"]["pipelines"][pipeline_name] = {
            "name": f"{client_name}_{conn}_pipeline",
            "serverless": True,
            "catalog": "${var.catalog}",
            "target": "${var.schema}",
            "libraries": [
                {
                    "notebook": {
                        "path": f"./src/{conn}_ingest.py" # Placeholder for where deploy.py generates notebooks
                    }
                }
            ]
        }
        
    yaml_path = os.path.join(out_dir, "databricks.yml")
    with open(yaml_path, "w") as f:
        yaml.dump(bundle_data, f, sort_keys=False)
    
    print(f"Generated Databricks Asset Bundle config at {yaml_path}")


def extract_repo(base_dir, client_name, catalog, schema, selected_connectors):
    out_dir = f"C:\\{client_name}"
    
    if os.path.exists(out_dir):
        shutil.rmtree(out_dir)
    os.makedirs(out_dir, exist_ok=True)
    
    print(f"\n--- Generating Custom Repository for {client_name} ---")
    print(f"Output Directory: {out_dir}")
    
    # 1. Copy Core Files
    print("Copying core framework files...")
    core_dirs = ["scripts", "etl", "tests", "presales", ".github", ".agents"]
    for d in core_dirs:
        src = os.path.join(base_dir, d)
        dst = os.path.join(out_dir, d)
        if os.path.exists(src):
            shutil.copytree(src, dst)
            
    # Copy root files
    src_req = os.path.join(base_dir, "requirements.txt")
    if os.path.exists(src_req):
        shutil.copy2(src_req, out_dir)
        
    src_readme = os.path.join(base_dir, "README-customer-bundle.md")
    if os.path.exists(src_readme):
        shutil.copy2(src_readme, os.path.join(out_dir, "README.md"))
        
    # Substitute {{CUSTOMER_NAME}} in deploy.yml
    workflow_path = os.path.join(out_dir, ".github", "workflows", "deploy.yml")
    if os.path.exists(workflow_path):
        try:
            with open(workflow_path, 'r') as wf:
                wf_content = wf.read()
            wf_content = wf_content.replace("{{CUSTOMER_NAME}}", client_name)
            with open(workflow_path, 'w') as wf:
                wf.write(wf_content)
            print("Configured GitHub workflow with client name.")
        except Exception as e:
            print(f"Warning: Failed to configure GitHub workflow: {e}")
            
    # 2. Copy Selected Connectors
    print(f"Extracting {len(selected_connectors)} requested connectors...")
    out_connectors_dir = os.path.join(out_dir, "connectors")
    os.makedirs(out_connectors_dir, exist_ok=True)
    
    for conn in selected_connectors:
        src_conn = os.path.join(base_dir, "connectors", conn)
        dst_conn = os.path.join(out_connectors_dir, conn)
        if os.path.exists(src_conn):
            shutil.copytree(src_conn, dst_conn)
            print(f"  - Extracted: {conn}")
            
    # 3. Generate Databricks Asset Bundle (DABs) configuration
    generate_databricks_bundle(client_name, catalog, schema, selected_connectors, out_dir)
    
    # 4. Generate deployment.yaml (legacy/compatibility config)
    deployments_dir = os.path.join(out_dir, "deployments", client_name)
    os.makedirs(deployments_dir, exist_ok=True)
    
    connector_configs = []
    for c in selected_connectors:
        conn_dict = {"name": c}
        # Attempt to read default tables and credentials from example.yaml
        example_yaml_path = os.path.join(base_dir, "connectors", c, "example.yaml")
        if os.path.exists(example_yaml_path):
            try:
                with open(example_yaml_path, 'r') as ex_f:
                    example_data = yaml.safe_load(ex_f)
                    
                # The example.yaml might have a list of connectors under 'connectors' key
                if "connectors" in example_data:
                    for ex_conn in example_data["connectors"]:
                        if ex_conn.get("name") == c:
                            if "connection_name" in ex_conn:
                                conn_dict["connection_name"] = ex_conn["connection_name"]
                            if "credentials" in ex_conn:
                                conn_dict["credentials"] = ex_conn["credentials"]
                            if "tables" in ex_conn:
                                conn_dict["tables"] = ex_conn["tables"]
                            break
            except Exception as e:
                print(f"Warning: Failed to parse example.yaml for {c}: {e}")
                
        connector_configs.append(conn_dict)
    
    deploy_config = {
        "customer": {
            "name": client_name,
            "catalog": catalog,
            "schema": schema
        },
        "connectors": connector_configs
    }
    
    with open(os.path.join(deployments_dir, "deployment.yaml"), "w") as f:
        yaml.dump(deploy_config, f, sort_keys=False)
        
    print("\nExtraction Complete! The custom client repository is ready.")
    print("You can navigate to the output directory and run `databricks bundle deploy`.")


def interactive_mode(base_dir):
    if not questionary:
        print("Error: 'questionary' module not found. Run 'pip install questionary' or use non-interactive flags.")
        sys.exit(1)
        
    print("Welcome to the Lakeflow Interactive CLI")
    
    client_name = questionary.text("What is the client's name?").ask()
    catalog = questionary.text("What is the Unity Catalog name?").ask()
    schema = questionary.text("What is the target schema name?").ask()
    
    available_connectors = get_available_connectors(base_dir)
    if not available_connectors:
        print("No connectors found in the repository.")
        sys.exit(1)
        
    print("\nTip: Use arrow keys to navigate, press SPACE to select/deselect, then press ENTER to confirm.\n")
    
    selected_connectors = None
    while not selected_connectors:
        selected_connectors = questionary.checkbox(
            "Which connectors would you like to enable?",
            choices=available_connectors,
            instruction="(Press Space to select, Enter to confirm)"
        ).ask()
        
        if selected_connectors is None:
            # User pressed Ctrl+C
            print("\nCancelled by user. Exiting.")
            sys.exit(0)
        
        if not selected_connectors:
            print("No connectors selected! You must select at least one. Use SPACE to check items.\n")
        
    extract_repo(base_dir, client_name, catalog, schema, selected_connectors)


def main():
    parser = argparse.ArgumentParser(description="Generate a custom Databricks client repository.")
    parser.add_argument("--non-interactive", action="store_true", help="Run in non-interactive mode for AI agents.")
    parser.add_argument("--customer", type=str, help="Customer name (required in non-interactive mode).")
    parser.add_argument("--catalog", type=str, default="main", help="Target Unity Catalog.")
    parser.add_argument("--schema", type=str, default="default", help="Target schema.")
    parser.add_argument("--connectors", type=str, help="Comma-separated list of connectors to include.")
    
    args = parser.parse_args()
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    
    if args.non_interactive:
        if not args.customer or not args.connectors:
            print("Error: --customer and --connectors are required in non-interactive mode.")
            sys.exit(1)
        selected_connectors = [c.strip() for c in args.connectors.split(",")]
        extract_repo(base_dir, args.customer, args.catalog, args.schema, selected_connectors)
    else:
        interactive_mode(base_dir)

if __name__ == "__main__":
    main()
