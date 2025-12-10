# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# ##### Worklogs Schema
# ---

# CELL ********************

schema_worklogs_v1 = [
{'from': 'self', 'to': 'Self', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'tempoWorklogId', 'to': 'TempoWorklogId', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'issue', 'to': 'Issue', 'dataType': StringType(), 'personal': False,'sensitive': False, 'nested': {'sub_fields': [{'name': 'id', 'dataType': StringType()}]}},
{'from': 'timeSpentSeconds', 'to': 'TimeSpentSeconds', 'dataType': IntegerType(), 'personal': False,'sensitive': False},
{'from': 'billableSeconds', 'to': 'BillableSeconds', 'dataType': IntegerType(), 'personal': False,'sensitive': False},
{'from': 'startDate', 'to': 'StartDate', 'dataType': DateType(), 'personal': False,'sensitive': False},
{'from': 'startTime', 'to': 'StartTime', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'description', 'to': 'Description', 'dataType': StringType(), 'personal': False,'sensitive': True },
{'from': 'createdAt', 'to': 'CreatedAt', 'dataType': TimestampType(), 'personal': False,'sensitive': False},
{'from': 'updatedAt', 'to': 'UpdatedAt', 'dataType': TimestampType(), 'personal': False,'sensitive': False},
{'from': 'author', 'to': 'Author', 'dataType': StringType(), 'personal': False,'sensitive': False, 'nested': {'sub_fields': [{'name': 'accountId', 'dataType': StringType()}]}},
{'from': 'attributes', 'to': 'Attributes', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'projectId', 'to': 'ProjectId', 'dataType': IntegerType(), 'personal': False,'sensitive': False}
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
