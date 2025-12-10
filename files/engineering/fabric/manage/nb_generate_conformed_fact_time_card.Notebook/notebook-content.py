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

# #### Generate Conformed - Fact Time Card
# ---
# Notebook to perform the creation of Fact Time Card, storing the table in the Conformed Lakehouse as delta format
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

%run nb_schema_fact_time_card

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

table_name = 'fact_time_card'
conformed_layer = 'facts'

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

# extract service now time card relavent fields
df_time_card = df_dicts['time_card'] \
    .transform(lambda df: conformed_select_alias_and_cast(df, target_schema, 'time_card', 'before'))

##### START TRANSFORMATION #####
# Flatten time card into separate rows for each day
df_time_card = df_time_card.select(
    "*",
    lit("Sunday").alias("day_name"), F.col("Sunday").alias("TimeSpentHours"), lit(0).alias("day_offset")
).union(
df_time_card.select(
    "*",
        lit("Monday").alias("day_name"), F.col("Monday").alias("TimeSpentHours"), lit(1).alias("day_offset")
    )
).union(
df_time_card.select(
    "*",
        lit("Tuesday").alias("day_name"), F.col("Tuesday").alias("TimeSpentHours"), lit(2).alias("day_offset")
    )
).union(
df_time_card.select(
    "*",
        lit("Wednesday").alias("day_name"), F.col("Wednesday").alias("TimeSpentHours"), lit(3).alias("day_offset")
    )
).union(
df_time_card.select(
    "*",
        lit("Thursday").alias("day_name"), F.col("Thursday").alias("TimeSpentHours"), lit(4).alias("day_offset")
    )
).union(
df_time_card.select(
    "*",
        lit("Friday").alias("day_name"), F.col("Friday").alias("TimeSpentHours"), lit(5).alias("day_offset")
    )
).union(
df_time_card.select(
    "*",
        lit("Saturday").alias("day_name"), F.col("Saturday").alias("TimeSpentHours"), lit(6).alias("day_offset")
    )
)

df_time_card = df_time_card.withColumn("WeekStartsOn", col("WeekStartsOn").cast("date"))

# Calculate the actual day for each users based on their `week_starts_on`
df_time_card = (df_time_card.withColumn(
    "EntryDate", 
    F.date_add(col("WeekStartsOn"), col("day_offset")))
    .transform(lambda df: add_hash_key(df, 'TimecardKey', ['SysId','EntryDate'], globals()['service_now']['name']))
     )
# ServiceNow - transformations
df_time_card = df_time_card \
.withColumn("TicketKey",F.when(F.col("Category") == "Task work", F.col("TaskID"))) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'SysId', 'ApprovedBy', 'ApprovedBy','ApprovedBy')) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'UserName', 'UpdatedBy', 'UpdatedBy','UpdatedBy')) \
.transform(lambda df: retrieve_user_uupn(df, df_sys_user, 'SysId', 'User', 'User','UserEmail')) \
.transform(lambda df: add_hash_key(df, 'UserKey', ['UserEmail'], None)) \
.transform(lambda df: add_hash_key(df, 'UpdatedByKey', ['UpdatedBy'], None)) \
.transform(lambda df: add_hash_key(df, 'ApprovedByKey', ['ApprovedBy'], None)) \
.transform(lambda df: add_hash_key(df, 'ProjectKey', ['UProject'], None)) \
.transform(lambda df: add_hash_key(df, 'TicketKey', ['TicketKey'], globals()['service_now']['name'])) 


# Drop unnecessary columns (i.e., start_day and day_offset)
df_time_card = (df_time_card.drop("WeekStartsOn", "day_offset","day_name"
            ,"Sunday","Monday","Tuesday","Wednesday","Thursday","Friday","Saturday","SysId","User","SysUpdatedBy")
             .withColumnRenamed("UProject","ProjectCode")
            .withColumnRenamed("UProjectName","ProjectName")
            .dropDuplicates()                       
 )
##### END TRANSFORMATION #####

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

##### START EXTRACT #####
df_dicts = read_all_required_dataframes(target_table_configs['required_tables'], target_schema, trigger_time, False)
##### END EXTRACT #####
# extract service now time card relavent fields
df_worklogs = df_dicts['worklogs'] \
    .transform(lambda df: conformed_select_alias_and_cast(df, target_schema, 'worklogs', 'before'))

##### START TRANSFORMATION #####
#lookup projectname
df_worklogs = (df_worklogs.join(df_dicts['projects']
            , df_worklogs.projectID == df_dicts['projects'].Id, how="left")
            .select(df_worklogs["*"], df_dicts['projects']["Name"].alias('ProjectName'))
            )
#lookup project code
df_worklogs = (df_worklogs.join(df_dicts['issues']
            , df_worklogs.Issue == df_dicts['issues'].Id, how="left")
            .select(df_worklogs["*"], df_dicts['issues']["Summary"].alias('IssueSummary')
            ,df_dicts['issues']["ProjectCode"].alias('ProjectCode'))          
            )
#lookup user details
df_worklogs = (df_worklogs.join(df_dicts['users']
            , df_worklogs.Author == df_dicts['users'].AccountId, how="left")
            .select(df_worklogs["*"], df_dicts['users']["EmailAddress"].alias('UserEmail')
           )
           .withColumnRenamed("TimeSpentSeconds","TimeSpentHours")
           .withColumnRenamed("StartDate","EntryDate") 
           .withColumn("TimeSpentHours", F.round(F.col("TimeSpentHours") / 3600, 2)) )
# tempo & atlassian - transformations
df_worklogs = df_worklogs \
.transform(lambda df: retrieve_user_uupn(df_worklogs, df_sys_user, 'UUPN', 'UserEmail', 'UserEmail','UserKey')) \
.transform(lambda df: add_hash_key(df, 'UserKey', ['UserKey'], None)) \
.transform(lambda df: add_hash_key(df, 'ProjectKey', ['ProjectCode'], None)) \
.transform(lambda df: add_hash_key(df, 'TimecardKey', ['tempoWorklogId'], globals()['tempo']['name'])) \
.drop('projectID','Author','tempoWorklogId') \
.dropDuplicates()
##### END TRANSFORMATION #####

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Union all dataframes
df = df_worklogs \
    .unionByName(df_time_card, allowMissingColumns=True) 
# Add attributes hash
attributes = [f['field'] for f in target_schema if f['field'] not in metadata_fields + [primary_key]]
df = df.transform(lambda df: add_hash_key(df, attributes_key, attributes)) 
# add partitions
df = df.withColumns({"Year": F.year("EntryDate"), "Month": F.month("EntryDate")})
##### START PRIVACY #####
df,df_privacy = handle_personal_and_sensitive_fields(df, target_schema, primary_key, target_table_configs['partition_by'])
##### END PRIVACY ######  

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

##### START WRITE #####
try:
    #Non PII Data
    execute_write_to_lakehouse_with_dq_checks(df=df, layer='Conformed', write_mode_cleansed=None, partition_by = target_table_configs['partition_by'], pii_enabled = False)
except Exception as e:
    errors.append(f"Non-PII Data Check failed: {str(e)}")

#PII Data
if df_privacy:
    try:
        execute_write_to_lakehouse_with_dq_checks(df=df_privacy, layer='Conformed', write_mode_cleansed=None, partition_by = target_table_configs['partition_by'], pii_enabled = True)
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
