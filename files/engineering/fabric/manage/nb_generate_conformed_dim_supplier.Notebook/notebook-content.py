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

# #### Generate Conformed - Dim Supplier
# ---
# Notebook to perform the creation of Dim Supplier, storing the table in the `Conformed` Lakehouse as delta format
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

%run nb_schema_dim_supplier

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import expr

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

table_name = 'dim_supplier'
conformed_layer = 'dimensions'

global_configs = globals()['global_configs']
target_table_configs = globals()[conformed_layer][table_name]
target_schema = globals()[f"schema_{table_name}_v{target_table_configs['schema_version']}"]

primary_key = target_table_configs['primary_key']
attributes_key = target_table_configs['attributes_key']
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

from pyspark.sql.functions import array_contains

def retrieve_user_uupn(df: DataFrame, user_df: DataFrame, personal_schema: list, table: str, output_col: str) -> DataFrame:
    """
    This function joins the provided DataFrame `df` with the `user_df` DataFrame using the schema provided 
    in `personal_schema`. It performs the following actions:

    - Joins `df` with `user_df` based on the specified `join_field` from `personal_schema`, using a left join.
    - Renames the `SysId` column from `user_df` to match the join field in `df`.
    - Creates a new column `output_col` (provided as an input) that prioritizes the `UUPN` (Universal Unique Principal Name) 
      from `user_df`. If `UUPN` is null, the value from the `Email` field is used. If both `UUPN` and `Email` are absent,
      it uses the `SysId` field from `df`. The values in `output_col` are left raw, meaning they are not hashed or transformed.
    - Adds a new column `HashedFieldPropertyName` that indicates the source of the `output_col`. This column can contain one of the following values:
      - "UUPN" if `UUPN` is used in the `output_col`.
      - "Email" if `UUPN` is absent and `Email` is used.
      - "Manager" if both `UUPN` and `Email` are absent, meaning `SysId` is used.
    - Drops the original `UUPN` column from the resulting DataFrame.

    Parameters:
    df (DataFrame): The primary DataFrame to which `user_df` will be joined.
    user_df (DataFrame): A DataFrame containing user details, specifically the `SysId`, `UUPN`, and `Email` fields.
    personal_schema (list): A list of dictionaries representing the schema to be used for the join operation. 
                             This schema is used to identify the join field between `df` and `user_df`.
    table (str): The table name from `personal_schema` that identifies the join field (typically `SysId`).
    output_col (str): The name of the column that will store the chosen value (either from `UUPN`, `Email`, or `SysId`).

    Returns:
    DataFrame: The transformed DataFrame with the new column `output_col` containing the raw values 
               (UUPN, Email, or SysId), and the new column `HashedFieldPropertyName` indicating the source of the value.
    """
    for row in personal_schema:
        join_field = row['from'][table]

        df = df \
            .join(F.broadcast(user_df.withColumnRenamed('SysId', join_field)), join_field, 'left') \
            .withColumn(output_col, 
                        F.coalesce(F.col('UUPN'), F.col('Email'), F.col(join_field))) \
            .withColumn("HashedFieldPropertyName", 
                        F.when(F.col('UUPN').isNotNull(), F.lit('UUPN'))  
                         .otherwise(F.when(F.col('Email').isNotNull(), F.lit('Email'))  
                                    .otherwise(F.lit(join_field)))) \
                                    .drop(*['UUPN', 'Email'])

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

##### LOOKUP SYS USER #####
excluded_keys = [primary_key,'SysCreatedBy',
'SecurityServiceOwnerKey',
'UBusinessOwner',
'SysUpdatedBy']
df_sys_user = df_dicts['sys_user'].select(*['SysId', "UUPN", "Email"])
core_company_schema = [x for x in target_schema if x['field'].endswith('Key') and x['field'] not in excluded_keys and 'core_company' in x['from'].keys()]

##### START TRANSFORMATION #####
# Coupa - suppliers transformations (master)
df_suppliers = df_dicts['suppliers'] \
    .filter((F.col('Name').isNotNull()) & (F.col('Name') != '')) \
    .transform(lambda df: conformed_select_alias_and_cast(df, target_schema, 'suppliers', 'before')) \
    .transform(lambda df: add_hash_key(df, primary_key, ['Name'], globals()['service_now']['name'])) \
    .transform(lambda df: add_hash_key(df, 'SupplierParentKey', ['Parent'], globals()['service_now']['name'])) \

df_contracts = df_dicts['contracts'] \
    .select(*["SupplierName", "ContentGroups"]) \
    .withColumnRenamed("ContentGroups", "BusinessGroups") \
    .withColumnRenamed("SupplierName", "SupplierName_Alias") \
    .withColumn("IsTechnologySupplier",
    expr("exists(BusinessGroups, x -> x like '%Technology%')"))

df_suppliers = df_suppliers \
    .join(
    df_contracts, df_suppliers["Name"] == df_contracts["SupplierName_Alias"], "inner") \
    .drop("SupplierName_Alias") \
    .dropDuplicates(['SupplierName', 'SupplierKey'])

# leanix - provider transformations
df_provider = df_dicts['Provider'] \
    .filter((F.col('Name').isNotNull()) | (F.col('Name') != '')) \
    .transform(lambda df: conformed_select_alias_and_cast(df, target_schema, 'Provider', 'before')) \
    .transform(lambda df: add_hash_key(df, primary_key, ['Name'], globals()['lean_ix']['name'])) \
    .transform(lambda df: add_hash_key(df, 'SupplierParentKey', ['RelToParent'], globals()['lean_ix']['name'])) \
    .transform(lambda df: fill_unknown_columns(df, [primary_key] + metadata_fields + ['SupplierParentKey']))

# ServiceNow - create personal related foreign keys  
personal_schema = [x for x in target_schema if x['field'].endswith('Key')  
                   and x['field'] != primary_key  
                   and x['field'] != 'SupplierParentKey'  # exclude non-user keys  
                   and 'core_company' in x['from'].keys()] 

# ServiceNow - core_company transformations
df_core_company = (df_dicts['core_company']
    .filter((F.col('Name').isNotNull()) & (F.col('Name') != ''))
    .filter(F.col('Vendor') == 'true')
    .filter(F.col('UActive') == 'true')
    .transform(lambda df: deduplicate_by_keys(df, ['Name'], ['SysCreatedOn']))
    .withColumn('SupplierStatus', F.when(F.col('UActive') == 'true', F.lit('Active')).otherwise(F.lit('Inactive')))
    .withColumn('IsVendor', F.when(F.col('Vendor') == 'true', F.lit(True)).otherwise(F.lit(False)))) \
    .transform(lambda df: retrieve_user_uupn(df, df_sys_user, core_company_schema, 'core_company', 'USecurityServiceOwner')) \
    .transform(lambda df: retrieve_user_uupn(df, df_sys_user, core_company_schema, 'core_company', 'UBusinessOwner')) \
    .transform(lambda df: retrieve_user_uupn(df, df_sys_user, core_company_schema, 'core_company', 'SysCreatedBy')) \
    .transform(lambda df: retrieve_user_uupn(df, df_sys_user, core_company_schema, 'core_company', 'SysUpdatedBy')) \
    .transform(lambda df: add_hash_key(df, 'SecurityServiceOwnerKey', ['USecurityServiceOwner'])) \
    .transform(lambda df: add_hash_key(df, 'BusinessOwnerKey', ['UBusinessOwner'])) \
    .transform(lambda df: add_hash_key(df, 'CreatedByKey', ['SysCreatedBy'])) \
    .transform(lambda df: add_hash_key(df, 'LastUpdatedByKey', ['SysUpdatedBy'])) \


# Apply the schema transformation
df_core_company = df_core_company \
    .transform(lambda df: conformed_select_alias_and_cast(df, target_schema, 'core_company', 'before')) \
    .transform(lambda df: add_hash_key(df, primary_key, ['Name'], globals()['service_now']['name'])) \
    .transform(lambda df: fill_unknown_columns(df, [primary_key] + metadata_fields + excluded_keys))

# Ensure all required columns are present
required_columns = [f['field'] for f in target_schema]
for col in required_columns:
    if col not in df_core_company.columns:
        df_core_company = df_core_company.withColumn(col, F.lit(None))

# Union the dataframes, add IsMaster and de-duplicate
attributes = [f['field'] for f in target_schema if f['field'] not in metadata_fields + [primary_key]]

df = df_suppliers \
    .unionByName(df_provider, allowMissingColumns=True) \
    .unionByName(df_core_company, allowMissingColumns=True) \
    .select(*[F.col(f['field']) for f in target_schema]) \
    .withColumn('IsTechnologySupplier', F.when((F.col('SourceSystem') == 'Coupa') & (F.col('ContentGroups').contains('Technology')), F.lit(True)) 
        .otherwise(F.lit(False))) \
    .filter((F.col('SourceSystem') != 'Coupa') | (F.col('IsTechnologySupplier') == True)) \
    .transform(lambda df: add_hash_key(df, attributes_key, attributes)) \
    .withColumn('IsMaster', F.when(F.col('SourceSystem') == globals()['coupa']['name'], F.lit(True)) 
        .otherwise(F.lit(False))) \
    .transform(lambda df: deduplicate_by_keys(df, [primary_key], ['LastUpdatedDateTime'])) \

##### END TRANSFORMATION #####

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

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

##### START WRITE #####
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
