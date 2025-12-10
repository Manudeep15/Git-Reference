import requests
import json
import time
import sys
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

MAX_RETRIES = 3  # Maximum number of retries
RETRY_DELAY = 5  # Initial delay in seconds for exponential backoff (used in deploy_to_stage function)

def set_fabric_request_headers(tenant_id, refresh_token):
    base_url = "https://api.fabric.microsoft.com/v1"

    refresh_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
    body = {
        'grant_type': 'refresh_token',
        'refresh_token': refresh_token
    }
    try:
        response = requests.post(refresh_url, data=body)
        response.raise_for_status()
        access_token = response.json().get('access_token')
        #print(f'test {response.json()}')
        fabric_headers = {
        'Content-Type': 'application/json',
        'Authorization': f'Bearer {access_token}'
        }
        print('Access Token generated successfully')
    except requests.exceptions.RequestException as e:
        error=response.json()
        raise Exception(f"Failed to Authorize: Error Codes:{error.get('error_codes')}\
                  \n Error :{error.get('error')}\
                  \n Error Description:{error.get('error_description')}")

    return base_url, fabric_headers

def get_fabric_workspace_by_name(base_url, fabric_headers, workspace_name):
    get_workspaces_url = f"{base_url}/workspaces"
    response = requests.get(get_workspaces_url, headers=fabric_headers)
    response.raise_for_status()
    workspaces = response.json().get('value', [])

    workspace = next((ws for ws in workspaces if ws['displayName'] == workspace_name), None)
    return workspace

def get_fabric_notebook_by_name(base_url, fabric_headers, workspace, notebook_name):
    get_items_url = f"{base_url}/workspaces/{workspace['id']}/items/"
    response = requests.get(get_items_url, headers=fabric_headers)
    response.raise_for_status()
    items = response.json().get('value', [])

    item = next((item for item in items if item['displayName'] == notebook_name), None)
    return item

def update_fabric_workspace_from_git(base_url, fabric_headers, workspace_name):
    try:
        workspace = get_fabric_workspace_by_name(base_url, fabric_headers, workspace_name)
        print(f"Workspace Name: {workspace['displayName']}")
        if not workspace:
            raise Exception(f"A workspace with the name '{workspace_name}' was not found.")

        if workspace['displayName'] != 'gs_tdm_dev':
            raise Exception(f"Git update to workspace '{workspace['displayName']}' not allowed.")
        
        
        """
        if any issue in the sync then remove the commented lines and reset the connection
        in workspace.
        git connection used in fabric
        connection name - TDM_CICD_Deployment
        connection id - eff29ac9-ec76-4bb6-95a3-7cdd460a8019
        """
        '''
        #disconnect
        disconnect= f"{base_url}/workspaces/{workspace['id']}/git/disconnect"
        response = requests.post(disconnect, headers=fabric_headers)
        if response.status_code == 200:
            print(f"Disconnected Git from {workspace['displayName']} successfully")
        else:
            error=response.json()
            raise Exception(f"Git Disconnect Failed: Error Status Code:{response.status_code}\
                  \n Error Code:{error.get('errorCode')}\
                  \n Error Message:{error.get('message')}")
        
        #connect
        connect= f"{base_url}/workspaces/{workspace['id']}/git/connect"
        connectbody=        {
                "gitProviderDetails": {
                    "ownerName": "InformaTSS",
                    "gitProviderType": "GitHub",
                    "repositoryName": "TDMIngestion",
                    "branchName": "main",
                    "directoryName": "/src/engineering/fabric/managed"
                    }
                    ,"myGitCredentials": {
                        "source": "ConfiguredConnection"
                        , "connectionId": "eff29ac9-ec76-4bb6-95a3-7cdd460a8019"
                        }
            }
      
        response = requests.post(connect, headers=fabric_headers, json=connectbody)
        if response.status_code == 200:
            print(f"connected Git {workspace['displayName']} successfully")
        else:
            error=response.json()
            raise Exception(f"git connection Failed: Error Status Code:{response.status_code}\
                  \n Error Code:{error.get('errorCode')}\
                  \n Error Message:{error.get('message')}")
        
        #initializeConnection
        initializeConnection= f"{base_url}/workspaces/{workspace['id']}/git/initializeConnection"
        initializeConnectionbody= {
                                    "initializationStrategy": "PreferRemote"
                                  }
      
        response = requests.post(initializeConnection, headers=fabric_headers, json=initializeConnectionbody)
        if response.status_code == 200:
            print(f"Initialize Connection {workspace['displayName']} successfully")
        elif response.status_code == 202:
            print(f"Initialize Connection Request accepted {workspace['displayName']} and in progress")
        else:
            error=response.json()
            raise Exception(f"Initialize Connection Failed: Error Status Code:{response.status_code}\
                  \n Error Code:{error.get('errorCode')}\
                  \n Error Message:{error.get('message')}")
        '''
        #status
        status = f"{base_url}/workspaces/{workspace['id']}/git/status"
        response = requests.get(status, headers=fabric_headers)
        if response.status_code == 200:
            git_status_response = response.json()
            #print(git_status_response)
            print(f"Git status {workspace['displayName']} completed successfully")
        elif response.status_code == 202:
            git_status_response = response.json()
            #print(git_status_response)
            print(f"Git status {workspace['displayName']} accepted and in progress")
        else:
            error=response.json()
            raise Exception(f"Git Status Failed: Error Status Code:{response.status_code}\
                  \n Error Code:{error.get('errorCode')}\
                  \n Error Message:{error.get('message')}")
        
        #updateFromGit
        updateFromGit = f"{base_url}/workspaces/{workspace['id']}/git/updateFromGit"
        updateFromGitbody = {
            "remoteCommitHash": git_status_response["remoteCommitHash"],
            "workspaceHead": git_status_response["workspaceHead"],
            "conflictResolution": {
                'conflictResolutionPolicy': "PreferRemote",
                'conflictResolutionType': "Workspace",
            },
            "options": {
                "allowOverrideItems": True
            }
        }
        
        response = requests.post(updateFromGit, headers=fabric_headers, json=updateFromGitbody)
        response.raise_for_status()
        operation_id = response.headers.get('x-ms-operation-id')
        retry_after = response.headers.get('Retry-After')
        if response.status_code == 200 or response.status_code == 202:
            print(f"Long Running Operation ID: '{operation_id}' has been scheduled for updating the workspace '{workspace_name}' from Git with a retry-after time of '{retry_after}' seconds.", flush=True)
            print(f"Workspace Update From Git {workspace['displayName']} Initiated")
        else:
            error=response.json()
            raise Exception(f"GWorkspace Update From Git Failed: Error Status Code:{response.status_code}\
                  \n Error Code:{error.get('errorCode')}\
                  \n Error Message:{error.get('message')}")
        
    except requests.exceptions.RequestException as e:
        print(f"Failed to update the workspace '{workspace_name}' from Git. Error response: {str(e)}")
        sys.exit(1)
    except Exception as e:
        print(f"Failed to update the workspace '{workspace_name}' from Git. Error response: {str(e)}")
        sys.exit(1)

def get_fabric_deployment_pipeline_by_name(base_url, fabric_headers, deployment_pipeline_name):
    # Get deployment pipelines
    get_deployment_pipeline_url = f"{base_url}/deploymentPipelines"
    response = requests.get(get_deployment_pipeline_url, headers=fabric_headers)
    deployment_pipelines = response.json().get('value', [])

    # Try to find the deployment pipeline by display name
    deployment_pipeline = next((dp for dp in deployment_pipelines if dp['displayName'] == deployment_pipeline_name), None)

    return deployment_pipeline

def get_fabric_deployment_pipeline_stages(base_url, fabric_headers, deployment_pipeline_id):
    # Get deployment pipeline stages
    get_deployment_pipeline_stages_url = f"{base_url}/deploymentPipelines/{deployment_pipeline_id}/stages"
    response = requests.get(get_deployment_pipeline_stages_url, headers=fabric_headers)
    deployment_pipeline_stages = response.json().get('value', [])

    return deployment_pipeline_stages

def manage_workspace(base_url, fabric_headers, workspace_name=None, workspace_id=None, operation='create'):
    try:
        if operation == 'create':
            body = {"displayName": workspace_name}
            workspace_url = f"{base_url}/workspaces/"
            response = requests.post(workspace_url, headers=fabric_headers, json=body)
        elif operation == 'delete':
            # This deletes all Fabric Item content within the workspace
            workspace_url = f"{base_url}/workspaces/{workspace_id}"
            response = requests.delete(workspace_url, headers=fabric_headers)

        response.raise_for_status()
        
        operation_id = response.headers.get('x-ms-operation-id')
        retry_after = response.headers.get('Retry-After')
        if operation_id and retry_after:
            print(f"Long Running Operation ID: '{operation_id}' scheduled for deploying to stage with a retry-after time of '{retry_after}' seconds.", flush=True)
            poll_lro_status(base_url, fabric_headers, operation_id, retry_after)

        if operation == 'create':
            return response.json()['id']
        
    except Exception as e:
        action = "create" if operation == 'create' else "delete"
        workspace_ident = workspace_name if operation == 'create' else workspace_id
        print(f"Failed to {action} workspace {workspace_ident}. Error: {str(e)}")
        raise

def assign_role_to_workspace(base_url, fabric_headers, workspace_id, role, group_object_id):
    try:
        workspace_url = f"{base_url}/workspaces/{workspace_id}/roleAssignments"

        json_data = {
            "principal": {
                "id": group_object_id,
                "groupDetails": {
                    "groupType": "SecurityGroup"
                },
                "type": "Group"
            },
            "role": role
        }

        response = requests.post(workspace_url, headers=fabric_headers, data=json.dumps(json_data))
        response.raise_for_status()
        
        operation_id = response.headers.get('x-ms-operation-id')
        retry_after = response.headers.get('Retry-After')
        if operation_id and retry_after:
            print(f"Long Running Operation ID: '{operation_id}' scheduled for deploying to stage with a retry-after time of '{retry_after}' seconds.", flush=True)
            poll_lro_status(base_url, fabric_headers, operation_id, retry_after)

    except requests.exceptions.RequestException as e:
        print(f"Failed to assign Admin role for workspace. Error: {e}")
        raise
    except Exception as e:
        print(f"Failed to assign Admin role for workspace. Error: {e}")
        raise

def deploy_to_stage(base_url, fabric_headers, deployment_pipeline_id, source_stage_id, target_stage_id):
    try:
        post_deploy_url = f"{base_url}/deploymentPipelines/{deployment_pipeline_id}/deploy"
        body = {
            "sourceStageId": source_stage_id,
            "targetStageId": target_stage_id,
            "note": "Automated deployment"
        }

        logging.info(f"Sending deployment request to URL: {post_deploy_url}")
        logging.debug(f"Request headers: {fabric_headers}")
        logging.debug(f"Request body: {body}")

        retries = 0
        while retries < MAX_RETRIES:
            try:
                response = requests.post(post_deploy_url, headers=fabric_headers, json=body)
                logging.info(f"Deployment request sent. Status Code: {response.status_code}")

                # If the request succeeds, check the status code
                if response.status_code == 200 or response.status_code == 202:
                    operation_id = response.headers.get('x-ms-operation-id')
                    retry_after = response.headers.get('Retry-After', 10)  # Default to 10 seconds if not provided
                    logging.info(f"Long Running Operation ID: '{operation_id}' scheduled for deploying to stage with a retry-after time of '{retry_after}' seconds.")
                    poll_lro_status(base_url, fabric_headers, operation_id, retry_after)
                    return
                else:
                    logging.error(f"Failed to deploy. Status Code: {response.status_code}. Response: {response.text}")
                    response.raise_for_status()

            except requests.exceptions.RequestException as e:
                logging.error(f"Request failed: {str(e)}")

            # Exponential backoff for retries
            retries += 1
            if retries < MAX_RETRIES:
                delay = RETRY_DELAY * (2 ** retries)  # Exponential backoff
                logging.info(f"Retrying in {delay} seconds... (Attempt {retries}/{MAX_RETRIES})")
                time.sleep(delay)
            else:
                logging.error("Max retries reached. Deployment failed.")
                raise Exception("Max retries reached. Deployment failed.")

    except requests.exceptions.RequestException as e:
        logging.error(f"Failed to deploy to stage. Error: {str(e)}", exc_info=True)
        raise
    except Exception as e:
        logging.error(f"Failed to deploy to stage. Error: {str(e)}", exc_info=True)
        raise

def run_notebook(base_url, fabric_headers, workspace_id, notebook_id):
    """
    Run the specified notebook and poll its job status.
    """
    try:
        run_notebook_url = f"{base_url}/workspaces/{workspace_id}/items/{notebook_id}/jobs/instances?jobType=RunNotebook"
        logging.info(f"Initiating notebook run. URL: {run_notebook_url}")
        
        response = requests.post(run_notebook_url, headers=fabric_headers)
        logging.info(f"Notebook run initiated. Status Code: {response.status_code}")
        
        # Raise an exception if the request failed
        response.raise_for_status()
        
        # Check for the 202 response (Accepted)
        if response.status_code == 202:
            location = response.headers.get('Location')
            logging.info(f"Job location obtained: {location}")
            
            while True:
                logging.info("Polling for job status...")
                
                # Wait for 10 seconds before polling again
                time.sleep(10)
                
                # Make the request to get the job status
                notebook_run_response = requests.get(location, headers=fabric_headers)
                logging.info(f"Job status request sent. Status Code: {notebook_run_response.status_code}")
                
                if notebook_run_response.status_code != 200:
                    logging.error(f"Failed to get job status. Response: {notebook_run_response.text}")
                    sys.exit(1)
                
                # Parse the JSON response
                status_response = notebook_run_response.json()
                job_status = status_response.get("status")
                logging.info(f"Job status: {job_status}")
                
                # Handle different job statuses
                if job_status == "Completed":
                    logging.info("Job completed successfully.")
                    break
                elif job_status in ["InProgress", "NotStarted"]:
                    logging.info(f"Job is {job_status}. Waiting for 30 seconds before polling again.")
                    time.sleep(30)
                else:
                    logging.error(f"Job failed with status: {job_status}. Full response: {status_response}")
                    sys.exit(1)
        else:
            logging.error(f"Unexpected response status: {response.status_code}. Response: {response.text}")
            sys.exit(1)

    except requests.exceptions.RequestException as e:
        logging.error(f"Request failed during notebook execution. Error: {str(e)}")
        raise
    except Exception as e:
        logging.error(f"Unexpected error during notebook execution. Error: {str(e)}")
        raise

def poll_lro_status(base_url, fabric_headers, operation_id, retry_after, max_timeout=300):
    start_time = time.time()

    while time.time() - start_time <= max_timeout:
        try:
            operation_status_url = f"{base_url}/operations/{operation_id}/result"
            response = requests.get(operation_status_url, headers=fabric_headers)
            
            if response.json().get('errorCode') != 'OperationNotSucceeded':
                response.raise_for_status()

            status = response.json().get('status')
            if status in ['Succeeded', 'Failed']:
                print(f"Operation ID '{operation_id}' status: {status}")
                return

            if retry_after:
                retry_after_seconds = int(retry_after)
                print(f"Waiting for {retry_after_seconds} seconds before polling again...", flush=True)
                time.sleep(retry_after_seconds)

        except requests.exceptions.RequestException as e:
            print(f"Error occurred while polling operation status: {str(e)}")
            raise
        except Exception as e:
            print(f"Error occurred while polling operation status: {str(e)}")
            raise

    print(f"Reached maximum timeout of {max_timeout} seconds. Exiting polling.")
