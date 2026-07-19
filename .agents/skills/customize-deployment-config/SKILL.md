---
name: customize-deployment-config
description: Guidelines for managing and updating the deployment.yaml configuration file, listing available tables for connectors, and adding new source/destination tables.
---

# Guidelines for Customizing deployment.yaml

Use this skill when the user asks to modify the `deployment.yaml` file, queries what tables are available for a given connector, or asks to configure new tables.

## 1. Inspecting Connector Specifications
To find out what tables are supported for any connector:
- Inspect the corresponding metadata file at `connectors/<connector_name>/connector.yaml`.
- Look at the `available_tables` list to see available options, descriptions, and schemas.

## 2. Counting / Listing Available Tables
If the user asks: *"How many tables can be created for [connector_name]?"* or *"What tables are available?"*:
1. Locate `connectors/<connector_name>/connector.yaml`.
2. List the table names and their descriptions.
3. Present them in a clean markdown table.

## 3. Modifying deployment.yaml
When the user asks to add, remove, or modify a table configuration:
1. Locate `deployments/<customer_name>/deployment.yaml`.
2. Ensure you match the structure of the `connectors` list.
3. Add the mapping to the `tables` list under the correct connector:
   ```yaml
   tables:
     - source_table: "<source_table_from_connector_yaml>"
       destination_table: "<destination_table_name>"
       # (Include table_configuration if specified in example.yaml/connector.yaml)
   ```
4. Only use `source_table` values that exist in the connector's `available_tables`.
5. Keep yaml formatting clean and do not modify other configurations (e.g. `customer` credentials/workspace_url).
