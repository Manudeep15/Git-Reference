# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "",
# META       "default_lakehouse_workspace_id": ""
# META     },
# META     "environment": {
# META       "environmentId": "894291a9-f8d5-4ea0-8d4d-a41d3d9b7541",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# #### Generate Conformed - Dim Application
# ---
# Notebook to perform the creation of Dim Application, storing the table in the `Conformed` Lakehouse as delta format
# 
# 
# ###### **<u>Step 1: Import common libraries and helper functions</u>**
# 
# - Import any required public libraries and custom functions via `%run` magic command. 
# - Custom functions are defined and stored within other notebooks within `notebooks/utilities/nb_helper_functions_<action>.py`.

# CELL ********************

%run nb_helper_functions_parent_caller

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

# MARKDOWN ********************

# ###### **<u>Step 2: Define Parameters</u>**
# - The following cell is noted as a Parameter cell; default values can be overwritten when the notebook is executed either via DAG calls or Data Factory Pipelines. 
# - To 'parameterize' a code cell, click on the `...` 'more command' button on the right as you hover your cursor over the cell and click `[@] Toggle parameter cell`

# PARAMETERS CELL ********************

trigger_time = None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **<u>Step 3: Extract configurations and table schema</u>**
# - Extract global configuration and table specific configuration defined in `notebooks/nb_configs.py`. 
# - Extract table schema defined in `notebooks/schemas/<source> or <target/<facts> or <dimension>>/`

# CELL ********************

table_name = 'dim_application'
conformed_layer = 'dimensions'

global_configs = globals()['global_configs']
target_table_configs = globals()[conformed_layer][table_name]
target_schema = globals()[f"schema_{table_name}_v{target_table_configs['schema_version']}"]

primary_key = target_table_configs['primary_key']
attributes_key = target_table_configs['attributes_key']
supplier_key = target_table_configs['supplier_key']
domain_key = target_table_configs['domain_key']
metadata_fields = global_configs['metadata_fields']

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Main Code Block
# ---
# ###### **<u>Step 3: Perform ETL</u>**
# Extract, transform and load data.

# CELL ********************

def retrieve_user_uupn(df: DataFrame, user_df: DataFrame, personal_schema: list, table: str, output_col: str) -> DataFrame:
    """
    This function joins the provided DataFrame `df` with the `user_df` DataFrame on `SysId` from `user_df` 
    and a specified column (`output_col`) in `df`. It performs the following actions:

    - Joins `df` with `user_df` on the column `output_col` from `df` and `SysId` from `user_df`.
    - Creates a new column `output_col` (provided as an input) that prioritizes the `UUPN` (Universal Unique Principal Name) 
      from `user_df`. If `UUPN` is null, the value from the `Email` field is used. If both `UUPN` and `Email` are absent,
      it uses the `SysId` field from `df`. The values in `output_col` are left raw, meaning they are not hashed or transformed.
    - Adds a new column `HashedFieldPropertyName_<output_col>` that indicates the source of the `output_col`. This column can contain one of the following values:
      - "UUPN" if `UUPN` is used in the `output_col`.
      - "Email" if `UUPN` is absent and `Email` is used.
      - "SysId" if both `UUPN` and `Email` are absent, meaning `SysId` is used.
    - Drops the original `UUPN` and `Email` columns after they are no longer needed.

    Parameters:
    df (DataFrame): The primary DataFrame to which `user_df` will be joined. This DataFrame contains the column (`output_col`) 
                    that will be matched to `SysId` in `user_df`.
    user_df (DataFrame): A DataFrame containing user details, specifically the `SysId`, `UUPN`, and `Email` fields.
    personal_schema (list): A list of dictionaries representing the schema to be used for the join operation. 
                             This schema is used to identify the join field between `df` and `user_df`.
    table (str): The table name from `personal_schema` that identifies the join field (typically `SysId`).
    output_col (str): The name of the column in `df` to which we want to join `SysId` from `user_df`.

    Returns:
    DataFrame: The transformed DataFrame with the new column `output_col` containing the raw values 
               (UUPN, Email, or SysId), and the new column `HashedFieldPropertyName_<output_col>` indicating the source of the value.
    """
    
    # Join df on output_col (the column in df we want to join with SysId from user_df)
    join_field = "SysId"
    
    # Dynamically create the column name for HashedFieldPropertyName based on output_col
    hashed_property_name_col = f"HashedFieldPropertyName_{output_col}"

    df = df \
        .join(F.broadcast(user_df), df[output_col] == user_df[join_field], 'left') \
        .withColumn(output_col, 
                    F.coalesce(F.col('UUPN'), F.col('Email'), F.col('SysId'))) \
        .withColumn(hashed_property_name_col, 
                    F.when(F.col('UUPN').isNotNull(), F.lit('UUPN'))  
                     .otherwise(F.when(F.col('Email').isNotNull(), F.lit('Email'))  
                                .otherwise(F.lit('SysId')))) \
        .drop(*['SysId', 'UUPN', 'Email'])

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

##### START EXTRACT #####
df_dicts = read_all_required_dataframes(target_table_configs['required_tables'], target_schema, trigger_time, False)
##### END EXTRACT #####

# SYS USER LOOKUP
df_sys_user = df_dicts['sys_user'].select(*['SysId', "UUPN", "Email"])
excluded_keys = [primary_key]
cmdb_ci_appl_schema = [x for x in target_schema if x['field'].endswith('Key') and x['field'] not in excluded_keys and 'cmdb_ci_appl' in x['from'].keys() and (x.get('calculated_field', False) is True)]

##### START TRANSFORMATION #####
# leanix - application transformations
df_application = df_dicts['Application'] \
    .filter((F.col('Name').isNotNull()) | (F.col('Name') != '')) \
    .withColumn('ApplicationStatus', F.when(F.col('Status') == 'ACTIVE', F.lit(True)).otherwise(F.lit(False))) \
    .transform(lambda df_application: conformed_select_alias_and_cast(df_application, target_schema, 'Application', 'before')) \
    .withColumn('SplitArray', F.split('DisplayName', ' / ')) \
    .withColumn('HierarchyLevel1', F.when(F.size(F.col('SplitArray')) > 0, F.col('SplitArray').getItem(0)).otherwise(None)) \
    .withColumn('HierarchyLevel2', F.when(F.size(F.col('SplitArray')) > 1, F.col('SplitArray').getItem(1)).otherwise(None)) \
    .withColumn('HierarchyLevel3', F.when(F.size(F.col('SplitArray')) > 2, F.col('SplitArray').getItem(2)).otherwise(None)) \
    .transform(lambda df_application: add_hash_key(df_application, primary_key, ['Name'], globals()['lean_ix']['name']))
    
# servicenow - cmdb_ci_appl transformations - PK deduplicated due to known issue at source, can be removed once resolved
df_cmdb_ci_appl = df_dicts['cmdb_ci_appl'] \
    .filter((F.col('Name').isNotNull()) & (F.col('Name') != '') & (F.col('SysClassName') == 'Application')) \
    .transform(lambda df_cmdb_ci_appl: conformed_select_alias_and_cast(df_cmdb_ci_appl, target_schema, 'cmdb_ci_appl', 'before')) \
    .transform(lambda df_cmdb_ci_appl: add_hash_key(df_cmdb_ci_appl, primary_key, ['Name'], globals()['service_now']['name'])) \
    .transform(lambda df_cmdb_ci_appl: add_hash_key(df_cmdb_ci_appl, supplier_key, ['Vendor'], globals()['service_now']['name'])) \
    .transform(lambda df_cmdb_ci_appl: add_hash_key(df_cmdb_ci_appl, domain_key, ['Fqdn'])) \
    .transform(lambda df: retrieve_user_uupn(df, df_sys_user, cmdb_ci_appl_schema, 'cmdb_ci_appl', 'UBCOwner')) \
    .transform(lambda df: retrieve_user_uupn(df, df_sys_user, cmdb_ci_appl_schema, 'cmdb_ci_appl', 'UDROwner')) \
    .transform(lambda df: retrieve_user_uupn(df, df_sys_user, cmdb_ci_appl_schema, 'cmdb_ci_appl', 'OwnedBy')) \
    .transform(lambda df: add_hash_key(df, 'BusinessContinuityOwnerKey', ['UBCOwner'])) \
    .transform(lambda df: add_hash_key(df, 'DisasterRecoveryOwnerKey', ['UDROwner'])) \
    .transform(lambda df: add_hash_key(df, 'OwnedByKey', ['OwnedBy'])) \
    .transform(lambda df: deduplicate_by_keys(df, ['Name'], ['LastUpdatedOnDateTime']))


# servicenow - create personal related foreign keys - only extract fields ending with 'Key' from servicenow
# Note - not required to bring in hash email from pull user given these will be overridden to 'UNKNOWN'
personal_schema = [x for x in target_schema if x['field'].endswith('Key') and x['field'] != primary_key and 'cmdb_ci_appl' in x['from'].keys()]
for row in personal_schema:
  df_cmdb_ci_appl = df_cmdb_ci_appl.withColumn(row['field'], F.lit(None).cast(row['dataType']))
df_cmdb_ci_appl =  df_cmdb_ci_appl.transform(lambda df: fill_unknown_columns(df, [primary_key] + metadata_fields))


# union both dataframe, add IsMaster, re-order and add attributes hash
attributes = [f['field'] for f in target_schema if f['field'] not in metadata_fields + [primary_key]]
df = df_application \
    .unionByName(df_cmdb_ci_appl, allowMissingColumns=True) \
    .select(*[F.col(f['field']).cast(f['dataType']) for f in target_schema]) \
    .transform(lambda df: add_hash_key(df, attributes_key, attributes))

# add IsMaster field and remove key values identified as causing duplicates
df = df \
    .withColumn('IsMaster', F.when(F.col('SourceSystem') == globals()['lean_ix']['name'], F.lit(True)).otherwise(F.lit(False))) \

# DQ FIX
df = df.where(~(df.ApplicationKey.isin([-849862343517725175, 5896695335020484737])))
##### END TRANSFORMATION #####


##### START PRIVACY #####
# Note: masking only happens at the harmonisation stage
##### END PRIVACY #####

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Running Data Quality Checks**
# 
# ---
# - [Check the Data Quality Checks Wiki for info on running DQ checks](https://informaeds.visualstudio.com/Global%20Support/_wiki/wikis/Global-Support.wiki/38/Running-Data-Quality-Checks).


# CELL ********************

%run nb_helper_functions_data_quality

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Variable to store error data from runs (if any)
errors = []

try:
    #Non PII Data
    execute_write_to_lakehouse_with_dq_checks(df=df, layer='Conformed', write_mode_cleansed=None, partition_by = None, pii_enabled = False)
except Exception as e:
    errors.append(f"Non-PII Data Check failed: {str(e)}")

# Raise error if any checks failed
if errors:
    raise Exception("One or more data quality checks failed:\n" + "\n".join(errors))
else:
    print("Both Non-PII and PII Data Quality Checks completed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
