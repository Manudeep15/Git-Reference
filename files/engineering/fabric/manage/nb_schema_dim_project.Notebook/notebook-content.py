# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

schema_dim_project_v1 = [
{'field':'DemandProjectKey', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'Number','pm_project': 'Number'}, 'calculated_field': True},
{'field':'BookingCodeID', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'from':{'dmn_demand': 'Number','pm_project': 'Number'}},
{'field':'Category', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'Number','pm_project': 'Number'}, 'calculated_field': True},
{'field':'DemandProjectName', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'from':{'dmn_demand': 'Demand','pm_project': 'Task'}, 'calculated_field': True},
{'field':'RelatedDemandID', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'from':{'pm_project': 'Demand'}},
{'field':'RelatedProjectID', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'from':{'dmn_demand': 'Project'}},
{'field':'Status', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'State','pm_project': 'State'}},
{'field':'UserProjectManagerKey', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'ProjectManager','pm_project': 'ProjectManager'}, 'calculated_field': True},
{'field':'ProjectManager', 'dataType': StringType(), 'personal': True,'sensitive': False, 'from':{'dmn_demand': 'ProjectManager','pm_project': 'ProjectManager'}, 'calculated_field': True},
{'field':'CostCode', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'from':{'dmn_demand': 'UCostCode','pm_project': 'UCostCode'}},
{'field':'Description', 'dataType': StringType(), 'personal': False, 'sensitive': True, 'from':{'dmn_demand': 'Description','pm_project': 'Description'}},
{'field':'SysCreatedOn', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'SysCreatedOn','pm_project': 'SysCreatedOn'}},
{'field':'SysCreatedBy', 'dataType': StringType(), 'personal': True,'sensitive': False, 'from':{'dmn_demand': 'SysCreatedBy','pm_project': 'SysCreatedBy'}, 'calculated_field': True},
{'field':'SysCreatedByKey', 'dataType': StringType(), 'personal': False,'sensitive': False, 'from':{'dmn_demand': 'SysCreatedBy','pm_project': 'SysCreatedBy'}, 'calculated_field': True},
{'field':'SysUpdatedOn', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'SysUpdatedOn','pm_project': 'SysUpdatedOn'}},
{'field':'SysUpdatedBy', 'dataType': StringType(), 'personal': True,'sensitive': False, 'from':{'dmn_demand': 'SysUpdatedBy','pm_project': 'SysUpdatedBy'}, 'calculated_field': True},
{'field':'SysUpdatedByKey', 'dataType': StringType(), 'personal': False,'sensitive': False, 'from':{'dmn_demand': 'SysUpdatedBy','pm_project': 'SysUpdatedBy'}, 'calculated_field': True},
{'field':'StartDateTime', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'StartDate','pm_project': 'StartDate'}},
{'field':'EndDateTime', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'pm_project': 'EndDate'}},
{'field':'UserOpenedByKey', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'OpenedBy','pm_project': 'OpenedBy'}, 'calculated_field': True},
{'field':'OpenedBy', 'dataType': StringType(), 'personal': True,'sensitive': False, 'from':{'dmn_demand': 'OpenedBy','pm_project': 'OpenedBy'}, 'calculated_field': True},
{'field':'ClosedAt', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'ClosedAt','pm_project': 'ClosedAt'}},
{'field':'OpenedAt', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'OpenedAt','pm_project': 'OpenedAt'}},
{'field':'PipelineUpdatedDate', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'PipelineUpdatedDate','pm_project': 'PipelineUpdatedDate'}},
{'field':'ReceiptDate', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'ReceiptDate','pm_project': 'ReceiptDate'}},
{'field':'AllocatedDate', 'dataType': TimestampType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'AllocatedDate','pm_project': 'AllocatedDate'}},
{'field':'SourceSystem', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'SourceSystem','pm_project': 'SourceSystem'}},
{'field':'TableName', 'dataType': StringType(), 'personal': False, 'sensitive': False, 'from':{'dmn_demand': 'TableName','pm_project': 'TableName'}}
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
