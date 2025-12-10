# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "environment": {
# META       "environmentId": "894291a9-f8d5-4ea0-8d4d-a41d3d9b7541",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## Generate View Definitions
# ---
# Notebook to generate view definitions of assets which are currently live. This notebook will extract the table name, schema version and column names of assets specified in the live_assets array in order to generate two parameters: 
# 
# **table_column_map**: which will be a dictionary mapping of the table names and column values
# 
# **live_table_names** which will be an array/list of the table names in the format asset_name_sv_schema_version where asset name and schema version are the asset names and schema versions as defined by the config files for the live assets.
# 
# **Note**: If the columns of specific assets need to be amended/changed, they have to be specified in the code.

# CELL ********************

%run nb_helper_functions_parent_caller

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Retrieve Schema of Live Assets
# ---
# 
# **Always ensure that the schemas of all assets defined in live_assets variable below are run in their own cell.**
# 
# Note that this won't be needed if we switch to operating using python wheel.

# CELL ********************

global_configs = globals()['global_configs']

# Initialize dictionaries to hold table names and their columns
table_column_map = {}
live_table_names = []
# Combine the asset infos from dimensions & facts. 
# Excluding harmonized asset info for supplier and application as this should use the same name & schema version for dimensions
all_asset_infos = list(dimensions.values()) + list(facts.values())

live_assets = [asset_list['name'] for asset_list in all_asset_infos if asset_list['live']==True]


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_application

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_application_source

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_application_map

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_date

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_ticket

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_fact_ticket_event

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_fact_outage

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_fact_contract

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_fact_app_classification_map

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_app_classification

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_user_group

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_fact_user_group_map

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_user

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_service

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_supplier

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_supplier_source

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_supplier_map

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_fact_time_card

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_schema_dim_project

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Creation of Non-PII/PII Views
# - Depending on whether the _**pii_assets**_ parameter is defined or not, the following cells in this section generate view definitions for pii/non-pii views respectively. 

# MARKDOWN ********************

# #### Amending Column Names for Specific Assets
# ---
# If you need to amend or override the column names for specific assets, you can do so by updating the **column_overrides** dictionary below. This allows you to specify custom columns for any asset.
# 
# Instructions:
# - For any asset where you want to amend the columns, add an entry to the column_overrides dictionary.
# - The key should be the asset_name (e.g., 'dim_application'). This should be the exact same name as defined in the live_assets variable above.
# - The value should be a list of column names you want to include for that asset. For example, if dim_application should only have the column names 'ApplicationKey', 'Name', 'ApplicationType', then the column_overrides dict will be:
# column_overrides = {
#     'dim_application': ['ApplicationKey', 'Name', 'ApplicationType',]
# }


# CELL ********************

# Define any column overrides for specific assets as defined in the example above. 
# Selecting all columns by default
column_overrides = {}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

pii_assets = None # "dim_app_classification, dim_application, dim_application_source, dim_ticket, dim_user_group, dim_user, fact_contract"
combined_assets = None # False

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if pii_assets:
    # Convert comma-separated string into a list of asset names (with whitespace removed)
    pii_assets_list = [asset.strip() for asset in pii_assets.split(",")]

    # Include only those assets from pii_assets that are also live
    live_assets = [asset for asset in pii_assets_list if asset in live_assets]

# Output only when not running for combined asset view definitions
if combined_assets == False:
    # Loop through each asset in live_assets
    for asset_name in live_assets:
        # Find the asset_info in all_asset_infos based on the asset_name
        asset_info = next((info for info in all_asset_infos if info['name'] == asset_name), None)
        if asset_info is None:
            print(f"Asset {asset_name} not found in dimensions")
            continue
        schema_version = asset_info['schema_version']
        
        # Get the schema variable name
        schema_var_name = f"schema_{asset_name}_v{schema_version}"
        
        schema = globals().get(schema_var_name)
        
        if schema is None:
            print(f"Schema {schema_var_name} not found")
            continue
        
        # Get the column names
        if asset_name in column_overrides:
            # Use the overridden columns
            column_names = column_overrides[asset_name]
            print(f"Using overridden columns for {asset_name}: {column_names}")
        else:
            # Use the columns from the schema for pii/non pii assets
            if pii_assets:
                # Override table name
                table_name = f"{asset_name}_pii_sv_{schema_version}"
                personal_and_sensitive_fields = [row for row in schema if row["personal"] or row["sensitive"]]
                # Adding a default for primary key & partition fields as these may not always be defined for assets
                primary_key = asset_info.get("primary_key", None)
                partition_fields = asset_info.get("partition_by", []) 
                column_names = {
                    col for col in 
                    {primary_key, "AttributesKey", "TableName"} | 
                    {row["field"] for row in personal_and_sensitive_fields} | 
                    set(partition_fields or []) 
                    if col is not None
                }
            else:
                table_name = f"{asset_name}_sv_{schema_version}"
                column_names = [field['field'] for field in schema]
        
        # Build the SELECT clause
        column_names=set(column_names)
        select_clause = ', '.join(column_names)
        
        # Add to the table_column_map
        table_column_map[table_name] = select_clause

        # Add to live_table_names
        live_table_names.append(table_name)

    # Prepare the outputs
    outputs = {
        'table_column_map': table_column_map,
        'live_table_names': live_table_names
    }

    # Output the parameters so that they can be called in ADF Run Activity
    mssparkutils.notebook.exit(json.dumps(outputs))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Creation of Combined Asset Views
# - Where a PII view for an asset exists, this section generates the view definitions for the combined assets: a combination of all fields in the pii and non-pii views (deduped by column name) joined on the Primary key.

# CELL ********************

def parse_columns(col_string):
    """Split comma-separated column string into a list of column names."""
    return [col.strip() for col in col_string.split(",") if col.strip()]

# Dynamic combined view mapping container
combined_mapping = {}
combined_live_assets = []

# Only process if the combined_assets flag is set to True
if combined_assets:
    # Retrieve outputs from the earlier steps
    non_pii_outputs = json.loads(mssparkutils.notebook.run("nb_generate_views", timeout_seconds=3600, arguments={
        "pii_assets": None,
        "combined_assets": False
    }))
    pii_outputs = json.loads(mssparkutils.notebook.run("nb_generate_views", timeout_seconds=3600, arguments={
        "pii_assets": pii_assets,
        "combined_assets": False
    }))
    
    # Convert comma-separated string to a list
    pii_assets_list = [asset.strip() for asset in pii_assets.split(",") if asset.strip()]
    
    for pii_table in pii_outputs["live_table_names"]:
        # Derive asset base name
        if "_pii_sv_" not in pii_table:
            print(f"Skipping table {pii_table} as it does not match the expected PII naming pattern.")
            continue
        asset_base = pii_table.split("_pii_sv_")[0]
        schema_version = pii_table.split("_pii_sv_")[1]
        
        # Ensure the asset is in the defined pii_assets_list list
        if asset_base not in pii_assets_list:
            print(f"Skipping {pii_table} as it is not in the PII assets list.")
            continue
        
        # Determine the corresponding non-PII table name
        non_pii_table = f"{asset_base}_sv_{schema_version}"

        # Retrieve column lists
        non_pii_cols_str = non_pii_outputs["table_column_map"].get(non_pii_table, "")
        pii_cols_str = pii_outputs["table_column_map"].get(pii_table, "")
        
        # Parse into lists
        non_pii_cols = parse_columns(non_pii_cols_str)
        pii_cols = parse_columns(pii_cols_str)
        
        # Determine primary key dynamically
        # Find the asset_info in all_asset_infos based on the asset_name
        asset_info = next((info for info in all_asset_infos if info['name'] == asset_base), None)
        join_key = asset_info.get("primary_key", None)
        
        # Build the SELECT clause
        select_columns = []

        non_pii_set = set(non_pii_cols)
        for col in pii_cols:
            select_columns.append(f"pii.[{col}]")  # Always take PII version if available

        for col in non_pii_cols:
            if col not in pii_cols:  # If not replaced by PII, keep Non-PII version
                select_columns.append(f"main.[{col}]")

        # Join the columns into a single SELECT clause
        select_clause = ",\n".join(select_columns)
        
        # Define view names
        non_pii_view = f"vw_{asset_base}"
        pii_view = f"vw_{asset_base}_pii"
        combined_view = f"vw_{asset_base}_combined"
        
        # Build the SQL statement
        sql_statement = f"""CREATE OR ALTER VIEW {combined_view} AS
        SELECT
        {select_clause}
        FROM [lh_conformed].[dbo].[{non_pii_view}] main
        LEFT OUTER JOIN [lh_conformed_pii].[dbo].[{pii_view}] pii
        ON main.[{join_key}] = pii.[{join_key}];
        """
        # Print SQL for verification
        print(f"Creating combined view for asset: {asset_base}")
        
        combined_mapping[asset_base] = sql_statement
        combined_live_assets.append(asset_base)

    # Optionally, output the combined mapping for downstream use
    outputs = {
        "combined_table_mapping": combined_mapping,
        "combined_live_assets": combined_live_assets
    }

    # Exit with the outputs so they can be passed to the next pipeline step.
    mssparkutils.notebook.exit(json.dumps(outputs))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
