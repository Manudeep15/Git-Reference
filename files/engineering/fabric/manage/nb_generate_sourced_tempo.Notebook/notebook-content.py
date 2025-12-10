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

# ### Generate Sourced - JIRA TEMPO
# Generic notebook to extract records via API from JIRA TEMPO tables, before storing the raw data within the `Sourced` Lakehouse as parquet format.
# 
# ###### **<u>Step 1: Import common libraries and helper functions</u>**
# 
# - Import any required public libraries and custom functions via `%run` magic command. 
# - For custom functions, import the `nb_helper_functions_parent_caller.py` notebook to collectively bring in all the required custom functions.

# CELL ********************

%run nb_helper_functions_parent_caller

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **<u>Step 2: Define Parameters</u>**
# The following cell is noted as a Parameter cell; default values can be overwritten when the notebook is executed either via DAG calls or Data Factory Pipelines. To 'parameterize' a code cell, click on the `...` 'more command' button on the right as you hover your cursor over the cell and click `[@] Toggle parameter cell`


# PARAMETERS CELL ********************

trigger_time = None 
table_name = None 
from_date = None  # Format: YYYY-MM-DD
to_date =  None      # Format: YYYY-MM-DD

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **<u>Step 3: Extract configurations and table schema</u>**
# - Extract global configuration and table specific configuration defined in `notebooks/nb_configs.py`. 
# - Extract table schema defined in `notebooks/schemas/<source> or <target/<facts> or <dimension>>/


# CELL ********************

global_configs = globals()['global_configs']
source_configs = globals()['tempo']
lookup_configs = globals()['atlassian']
table_configs = source_configs['source_tables'][table_name]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# check if 'historical' ingest type. For delta load, calculate from and to dates
mode = 'historical' if from_date and to_date and trigger_time else None

load_type = table_configs['load_type']
if mode:
    from_date=datetime.strptime(from_date, '%Y-%m-%dT%H:%M:%SZ')
    from_date = from_date.strftime("%Y-%m-%d")
    to_date=datetime.strptime(to_date, '%Y-%m-%dT%H:%M:%SZ')
    to_date = to_date.strftime("%Y-%m-%d")
    print(f'Historical load for table: {table_name} from {from_date} to {to_date}')
elif load_type == 'delta':
    print(f'Delta load for table: {table_name}')
    triggerdate=datetime.strptime(trigger_time, '%Y-%m-%dT%H:%M:%SZ')
    date=triggerdate.strftime("%Y-%m-%d")
    from_date = (datetime.strptime(date,"%Y-%m-%d") - timedelta(days=table_configs['delta_days'])).strftime("%Y-%m-%d")
    to_date = (datetime.strptime(date,"%Y-%m-%d") -  timedelta(days=1)).strftime("%Y-%m-%d")
elif load_type == 'full':
    print(f'Full load for table: {table_name}')
    from_date = to_date = None
else: 
    raise Exception(f"Unknown load type: {load_type}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Main Code Block
# ---
# ###### **<u>Step 4: Perform ETL</u>**
# - extract API token for JIRA TEMPO system stored in environment based Azure Key Vault
# - initiate JIRA TEMPO reader class and query
# - retrieve records from table specified from parameter cell
# - write records as to Sourced Lakehouse

# CELL ********************

# Extract Tempo secrets
tempo_username = extract_secret(source_configs['kv_username'])
tempo_password = extract_secret(source_configs['kv_password'])
tempo_base_url = source_configs['api_base_url']
# Extract Atlassian secrets
atlassian_username = extract_secret(lookup_configs['kv_username'])
atlassian_password = extract_secret(lookup_configs['kv_password'])
atlassian_url = lookup_configs['api_base_url']

# Initialize TempoReader
tempo_reader = TempoReader(tempo_username,tempo_password,tempo_base_url)

# Get data
try:
    if table_name == 'worklogs':
        # Initialize TempoReader
        schema=None
        reader = AtlassianReader(atlassian_username
                                ,atlassian_password
                                ,atlassian_url
                                ,'projects'
                                ,schema
                                ,from_date
                                ,to_date)
        projects=reader.make_api_call()
        projectDF = pd.DataFrame.from_dict(projects)
        worklog_all=[]
        for projectIndex in range(len(projectDF)):
            worklog = tempo_reader.get_worklogs(from_date, to_date, projectDF['id'][projectIndex])
            worklog_all.extend(worklog)

except Exception as e:
    print(f"Error processing {table_name}: {str(e)}")
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# write data to Sourced Lakehouse
if worklog_all:
    write_parquet_to_lakehouse(
        worklog_all, 
        global_configs['sourced_lh_name'], 
        source_configs['name'], 
        table_name, 
        table_configs['schema_version'], 
        trigger_time, 
        'append' if mode else 'overwrite'
        )
else:
    print(f"No records retrieved for table {table_name} for dates between {from_date} and {to_date}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
