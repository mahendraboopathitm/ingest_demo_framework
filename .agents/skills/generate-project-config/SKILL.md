---
name: generate-project-config
description: Use this skill when the user asks to configure a new customer, generate a Databricks Asset Bundle (databricks.yml) for deployment, or extract a custom repository for a client.
---

# Instructions for generating a project config

When asked to generate a deployment configuration for a new client or extract a custom repo:
1. Do NOT manually create the YAML file or copy files yourself.
2. Instead, use the `run_command` tool to execute our CLI script in non-interactive mode.
3. Command syntax: `python scripts/cli.py --non-interactive --customer <CLIENT_NAME> --connectors <COMMA_SEPARATED_LIST>`
   - Example: `python scripts/cli.py --non-interactive --customer acme_corp --connectors youtube,google_ads`
4. The script will automatically generate the Databricks Asset Bundle and extract the requested connectors into the `out/<CLIENT_NAME>_repo/` directory.
5. After running the command, inform the user that their custom repository (including the `databricks.yml` and `README.md`) was generated successfully and is ready for `databricks bundle deploy`.
