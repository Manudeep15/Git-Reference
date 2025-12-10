# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

schema_fact_time_card_v1 = [
{'field':'Issue', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'Issue'}},
{'field':'EntryDate', 'dataType': DateType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'StartDate','time_card': 'WeekStartsOn'}, 'calculated_field': True},
{'field':'TimeSpentHours', 'dataType': DecimalType(8,2), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'TimeSpentSeconds', 'time_card': 'Monday'}, 'calculated_field': True},
{'field':'TimeSpentHours', 'dataType': DecimalType(8,2), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'TimeSpentSeconds', 'time_card': 'Tuesday'  }, 'calculated_field': True},
{'field':'TimeSpentHours', 'dataType': DecimalType(8,2), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'TimeSpentSeconds', 'time_card': 'Wednesday'}, 'calculated_field': True},
{'field':'TimeSpentHours', 'dataType': DecimalType(8,2), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'TimeSpentSeconds', 'time_card': 'Thursday' }, 'calculated_field': True},
{'field':'TimeSpentHours', 'dataType': DecimalType(8,2), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'TimeSpentSeconds', 'time_card': 'Friday'}, 'calculated_field': True},
{'field':'TimeSpentHours', 'dataType': DecimalType(8,2), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'TimeSpentSeconds', 'time_card': 'Saturday' }, 'calculated_field': True},
{'field':'TimeSpentHours', 'dataType': DecimalType(8,2), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'TimeSpentSeconds', 'time_card': 'Sunday'}, 'calculated_field': True},
{'field':'WorklogDescription', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'from':  {'worklogs': 'Description'}},
{'field':'CreatedDateTime', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'CreatedAt','time_card': 'SysCreatedOn'}},
{'field':'UpdatedDateTime', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'UpdatedAt','time_card': 'SysUpdatedOn'}},
{'field':'UserEmail', 'dataType': StringType(), 'personal': True,  'sensitive': False, 'from':  {'worklogs': 'Author','time_card': 'User'}, 'calculated_field': True},
{'field':'ProjectName', 'dataType': StringType(), 'personal': False, 'sensitive': True,  'from':  {'worklogs': 'projectID','time_card': 'UProjectName'}, 'calculated_field': True},
{'field':'ProjectCode', 'dataType': StringType(), 'personal': False, 'sensitive': True,  'from':  {'worklogs': 'projectID','time_card': 'UProject'}, 'calculated_field': True},
{'field':'IssueSummary', 'dataType': StringType(), 'personal': False, 'sensitive': True,  'from':  {'worklogs': 'Issue'}, 'calculated_field': True},
{'field':'TaskID' , 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'Task'}},
{'field':'Category' , 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'Category'}},
{'field':'Division' , 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'UDivision'}},
{'field':'ApprovedOnDateTime', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':  {'time_card':  'ApprovedOn'}},
{'field':'BusinessGroup', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'UBusinessGroup'}},
{'field':'UpdatedBy' , 'dataType': StringType(), 'personal': True,  'sensitive': False, 'from':  {'time_card': 'SysUpdatedBy'}},
{'field':'State'  , 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'State'}},
{'field':'Billable' , 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'UBillable'}},
{'field':'ApprovedBy', 'dataType': StringType(), 'personal': True,  'sensitive': False, 'from':  {'time_card': 'ApprovedBy'}},
{'field':'BusinessUnit', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'UBusinessUnit'}},
{'field':'ParentTask', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'TopTask'}},
{'field':'UserKey' , 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'Author','time_card': 'User'}, 'calculated_field': True},
{'field':'TicketKey' , 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'Issue', 'time_card': 'Task'}, 'calculated_field': True},
{'field':'TimecardKey', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'tempoWorklogId','time_card': 'SysId' }, 'calculated_field': True},
{'field':'ProjectKey', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'projectID','time_card': 'UProject'}, 'calculated_field': True},
{'field':'UpdatedByKey', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'SysUpdatedBy'}, 'calculated_field': True},
{'field':'ApprovedByKey', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'time_card': 'ApprovedBy'}, 'calculated_field': True},
{'field':'PipelineUpdatedDate', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'PipelineUpdatedDate','time_card': 'PipelineUpdatedDate'}},
{'field':'ReceiptDate', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'ReceiptDate','time_card': 'ReceiptDate'}},
{'field':'AllocatedDate', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'AllocatedDate','time_card': 'AllocatedDate'}},
{'field':'SourceSystem', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'SourceSystem','time_card': 'SourceSystem'}},
{'field':'TableName' , 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':  {'worklogs': 'TableName','time_card': 'TableName'}}
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
