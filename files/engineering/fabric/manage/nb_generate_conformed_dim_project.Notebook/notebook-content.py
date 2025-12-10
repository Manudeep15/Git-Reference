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

# #### Generate Conformed - Dim Project
# ---
# Notebook to perform the creation of Fact Contract, storing the table in the `Conformed` Lakehouse as delta format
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

%run nb_schema_dim_project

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

table_name = 'dim_project'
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

# CELL ********************

def retrieve_user_uupn(df: DataFrame, df_sys_user: DataFrame, source_join_column: str, target_join_column: str , default_column: str, new_column: str) -> DataFrame:
    """
    This function joins the provided DataFrame `df` with the `user_df` DataFrame using source input columns

    - Joins `df` with `user_df` based on the specified `souce join column` from `target join column`, using a left join and
     added lower case conversion to get correct userkey for mixed case.it will be removed after 
     project wide lower case logic implementation.
    
    - Creates a new column `new_column` (provided as an input) that prioritizes the `UUPN` (Universal Unique Principal Name) 
      from `user_df`. If `UUPN` is null, the value from the `Email` field is used. If both `UUPN` and `Email` are absent,
      it uses the `souce join column` field from `df`. The values in `target join column` are left raw, meaning they are not hashed or transformed.
    - Drops the original `UUPN` column from the resulting DataFrame.

    Parameters:
    df (DataFrame): The primary DataFrame to which `user_df` will be joined.
    df_sys_user (DataFrame): A DataFrame containing user details, specifically the `SysId`, `UUPN`, `Email`, `UserName` fields.
    source_join_column (str): column to use in the join condition from source table (sys_users)
    target_join_column (str): column to use from the target table in the join condition (target table)
    default column (st): if UUPN or Email is not matched then retrun default value to new column
    new_column (str): The name of the column that will store the chosen value (either from `UUPN`, `Email`, or `SysId`).

    Returns:
    DataFrame: The transformed DataFrame with the new column based on inputs containing the raw values 
               (UUPN, Email, SysId, or UserName).
    """  
    df = (df 
        .join(F.broadcast(df_sys_user), F.lower(df[target_join_column]) == F.lower(df_sys_user[source_join_column]), 'left') 
        .withColumn(new_column, 
                    F.coalesce(F.col('UUPN'), F.col('Email'), F.col(default_column)))
        .drop(*['SysId', 'UUPN', 'Email','UserName'])
        )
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
##### START USER EXTRACT #####
df_sys_user = df_dicts['sys_user'].select(*['SysId', "UUPN", "Email","UserName"])
##### END EXTRACT #####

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

# extract service now project relavent fields
df_demand = df_dicts['dmn_demand'] \
    .transform(lambda df: conformed_select_alias_and_cast(df, target_schema, 'dmn_demand', 'before'))
##### START TRANSFORMATION #####
df_demand = df_demand \
.withColumn("Category",lit("Demand"))\
.withColumn("DemandProjectName",F.expr("substring(Demand, 1, length(Demand) - length(Number))"))\
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'SysId', 'ProjectManager', 'ProjectManager','ProjectManager')) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'UserName', 'SysCreatedBy', 'SysCreatedBy','SysCreatedBy')) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'UserName', 'SysUpdatedBy', 'SysUpdatedBy','SysUpdatedBy')) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'SysId', 'OpenedBy', 'OpenedBy','OpenedBy')) \
.transform(lambda df: add_hash_key(df, 'UserProjectManagerKey', ['ProjectManager'], None)) \
.transform(lambda df: add_hash_key(df, 'SysCreatedByKey', ['SysCreatedBy'], None))\
.transform(lambda df: add_hash_key(df, 'SysUpdatedByKey', ['SysUpdatedBy'], None))\
.transform(lambda df: add_hash_key(df, 'UserOpenedByKey', ['OpenedBy'], None))\
.transform(lambda df: add_hash_key(df, 'DemandProjectKey', ['Number'], None))\
.drop('Number','Demand')
##### END TRANSFORMATION #####

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# extract service now project relavent fields
df_project = df_dicts['pm_project'] \
    .transform(lambda df: conformed_select_alias_and_cast(df, target_schema, 'pm_project', 'before'))
##### START TRANSFORMATION #####
df_project = df_project \
.withColumn("Category",lit("Project"))\
.withColumn("DemandProjectName",F.expr("substring(Task, 1, length(Task) - length(Number))"))\
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'SysId', 'ProjectManager', 'ProjectManager','ProjectManager')) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'UserName', 'SysCreatedBy', 'SysCreatedBy','SysCreatedBy')) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'UserName', 'SysUpdatedBy', 'SysUpdatedBy','SysUpdatedBy')) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'SysId', 'OpenedBy', 'OpenedBy','OpenedBy')) \
.transform(lambda df: add_hash_key(df, 'UserProjectManagerKey', ['ProjectManager'], None)) \
.transform(lambda df: add_hash_key(df, 'SysCreatedByKey', ['SysCreatedBy'], None))\
.transform(lambda df: add_hash_key(df, 'SysUpdatedByKey', ['SysUpdatedBy'], None))\
.transform(lambda df: add_hash_key(df, 'UserOpenedByKey', ['OpenedBy'], None))\
.transform(lambda df: add_hash_key(df, 'DemandProjectKey', ['Number'], None))\
.drop('Number','Task')
##### END TRANSFORMATION #####

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Union all dataframes
df = df_demand \
    .unionByName(df_project, allowMissingColumns=True) 
# Add attributes hash
attributes = [f['field'] for f in target_schema if f['field'] not in metadata_fields + [primary_key]]
df = df.transform(lambda df: add_hash_key(df, attributes_key, attributes)) 
##### START PRIVACY #####
df,df_privacy = handle_personal_and_sensitive_fields(df, target_schema, primary_key, None)
##### END PRIVACY ######  

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Running Data Quality Checks**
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

##### START WRITE #####
try:
    #Non PII Data
    execute_write_to_lakehouse_with_dq_checks(df=df, layer='Conformed', write_mode_cleansed=None, partition_by = None, pii_enabled = False)
except Exception as e:
    errors.append(f"Non-PII Data Check failed: {str(e)}")

#PII Data
if df_privacy:
    try:
        execute_write_to_lakehouse_with_dq_checks(df=df_privacy, layer='Conformed', write_mode_cleansed=None, partition_by = None, pii_enabled = True)
    except Exception as e:
        errors.append(f"PII Data Check failed: {str(e)}")
##### END WRITE #####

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
