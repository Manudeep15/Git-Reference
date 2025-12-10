# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# ##### Users Schema
# ---

# CELL ********************

schema_users_v1 = [
{'from': 'self', 'to': 'Self', 'dataType': StringType(), 'personal': True,  'sensitive': False},
{'from': 'accountId', 'to': 'AccountId', 'dataType': StringType(), 'personal': False, 'sensitive': False},
{'from': 'accountType', 'to': 'AccountType', 'dataType': StringType(), 'personal': False, 'sensitive': False},
{'from': 'emailAddress', 'to': 'EmailAddress', 'dataType': StringType(), 'personal': True,  'sensitive': False},
{'from': 'avatarUrls', 'to': 'AvatarUrls', 'dataType': StringType(), 'personal': False, 'sensitive': False},
{'from': 'displayName', 'to': 'DisplayName', 'dataType': StringType(), 'personal': True, 'sensitive': False},
{'from': 'active', 'to': 'Active', 'dataType': BooleanType(), 'personal': False, 'sensitive': False},
{'from': 'locale', 'to': 'Locale', 'dataType': StringType(), 'personal': False, 'sensitive': False},
{'from': 'timeZone', 'to': 'TimeZone', 'dataType': StringType(), 'personal': False, 'sensitive': False}
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ##### Projects Schema
# ---

# CELL ********************

schema_projects_v1 = [
{'from': 'expand', 'to': 'Expand', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'self', 'to': 'Self', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'id', 'to': 'Id', 'dataType': IntegerType(), 'personal': False,'sensitive': False},
{'from': 'key', 'to': 'Key', 'dataType': StringType(), 'personal': False,'sensitive': True },
{'from': 'name', 'to': 'Name', 'dataType': StringType(), 'personal': False,'sensitive': True},
{'from': 'avatarUrls', 'to': 'AvatarUrls', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'simplified', 'to': 'Simplified', 'dataType': BooleanType(), 'personal': False,'sensitive': False},
{'from': 'style', 'to': 'Style', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'isPrivate', 'to': 'IsPrivate', 'dataType': BooleanType(), 'personal': False,'sensitive': False},
{'from': 'properties', 'to': 'Properties', 'dataType': StringType(), 'personal': False,'sensitive': False},
{'from': 'entityId', 'to': 'EntityId', 'dataType': StringType(), 'personal': False,'sensitive': True },
{'from': 'uuid', 'to': 'Uuid', 'dataType': StringType(), 'personal': False,'sensitive': True },
{'from': 'projectCategory', 'to': 'ProjectCategory', 'dataType': StringType(), 'personal': False,'sensitive': True }
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ##### Issues Schema
# ---

# CELL ********************

schema_issues_v1 = [
    {'from': 'id', 'to': 'Id', 'dataType': IntegerType(), 'personal': False, 'sensitive': False},
    {'from': 'key', 'to': 'Key', 'dataType': StringType(), 'personal': False, 'sensitive': True},
    {'from': 'summary', 'to': 'Summary', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'nested': {'fields': { 'sub_fields': [{'name': 'summary', 'dataType': StringType()}] }}},
    {'from': 'created', 'to': 'Created', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'nested': {'fields': { 'sub_fields': [{'name': 'created', 'dataType': TimestampType()}] }}},
    {'from': 'updated', 'to': 'Updated', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'nested': {'fields': { 'sub_fields': [{'name': 'updated', 'dataType': TimestampType()}] }}},
    {'from': 'customfield_20766', 'to': 'ProjectCode', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'nested': {'fields': { 'customfield_20766': {'sub_fields': [{'name': 'value', 'dataType': StringType()}] }}}}
   
   ]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
