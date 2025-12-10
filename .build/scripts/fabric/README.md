# Fabric Automation Scripts

## Overview
The scripts in this folder are intended to manage the automation of Fabric resources in a non-interactive manner so that they can be integrated into CICD pipelines.

These scripts work as a thin wrapper over published microsoft Fabric REST APIs that allow us to call on different sets of functionality:
- [`git`](https://learn.microsoft.com/en-us/rest/api/fabric/core/git): These APIs allow us to synchronise content from our Git Repository into an associated Fabric Workspace.
- [`workspaces`](https://learn.microsoft.com/en-us/rest/api/fabric/core/workspaces): These APIs allow us to interact with Fabric Workspaces.
- [`deployment-pipelines`](https://learn.microsoft.com/en-us/rest/api/fabric/core/deployment-pipelines): These APIs allow us to interact with Deployment Pipelines, including initiating deployments between stages.

As of June '24, the APIs listed above do not support using non-interactive identities for authentication, meaning that the calls must be initiated by a user. Service principal (a.k.a "non-interactive authentication") support is due later in the year, currently [earmarked for Q3 '24](https://learn.microsoft.com/en-gb/fabric/release-plan/shared-experiences#fabric-core-rest-apis-support-service-principal) according to the Fabric Public Roadmap.

To utilise these APIs non-interactively until then, Microsoft currently advises [acquiring Microsoft Entra token's for users that have the appropriate delegated scopes](https://learn.microsoft.com/en-us/rest/api/fabric/articles/scopes) via a client application.

## Prerequisites

These scripts require a refresh token with the necessary delegated scopes. By configuring a client application within Entra with public client flows enabled, users can login to a client application and grant permissions for the application to use their identity on its behalf. See [OAuth 2.0 on-behalf-of flow](https://learn.microsoft.com/en-us/entra/identity-platform/v2-oauth2-on-behalf-of-flow#protocol-diagram) for further details.

To create an application with the necessary permissions configured, follow these steps:

- In the Azure portal, create a new App Registration set up for mobile and desktop applications using the following redirect URL: https://login.microsoftonline.com/common/oauth2/nativeclient
- In the authentication page enable "Allow public client flows" from under Advanced Settings.
- Grant the following API Permissions:
  - Delegated Pipeline.Deploy
  - Delegated Pipeline.Read.All
  - Delegated Workspace.GitUpdate.All
  - Delegated Workspace.Read.All
- There is no need to create a client secret, as users will authenticate as themselves.

This application can additionally be secured so that user or group assignment is required before a token flow can be initiated as follows:

- Go to Enterprise applications and select the application you just created.
- Under Manage, select Properties and set Assignment required? to Yes.
- Select Save.
- Under Manage, select Users and groups.
- Select Add user/group and add the users and groups permitted to use this application.
- Once you've added all the users and groups, select Assign.

## Usage

### Requesting a Refresh Token (Run Once, Until Token Expires)

- Call `./request-entra-delegated-token.py`, substituting in your values as required.

``` py
python3 request-entra-delegated-token.py {CLIENT_ID} {TENANT_ID}
```

> You can read help information for this script (and any other python script in this folder) by adding the `--help` flag, e.g. `python3 request-entra-delegated-token.py --help`.

- This script will initiate a device code flow so that a user can login to grant permission to the application. You should see the following printed to the console:

``` txt
To sign in, use a web browser to open the page https://microsoft.com/devicelogin and enter the code XXXXXXXXX to authenticate.
```

- Follow the link providing the code to login, and then accept the delegated permissions the application is requesting. Note that this may require Azure admin approval, and you will be prompted if this is the case.
- Once you have successfully completed the on-behalf-of flow, the script will return a refresh token which is typically valid for 90 days. This token will be used to request short-lived access tokens as required for further API calls, but does not explicitly grant access to these APIs themselves. Copy this token and ensure that is stored in a **secure location**, remember:
  
  - The refresh token is used to authenticate requests as the signed-in user, so it must be closely guarded.
  - Running this script will produce a new 90 day token but does not invalidate old ones, so ensure they are disposed of when no longer in use.

### Update Fabric Workspace from Git

This script should be executed as part of CICD pipelines to synchronise changes with the `main` branch to the associated workspace.

- Call `./update-fabric-workspace-from-git.py`, substituting in your values as required.

``` sh
python3 update-fabric-workspace-from-git.py --tenant-id {TENANT_ID} --refresh-token {REFRESH_TOKEN} --workspace-name {WORKSPACE_NAME}
```

- On successful execution, this script should return a long running operation ID that can be queried to poll for success. This script does not currently implement this call, running asynchronously instead.

### Deploy Fabric Pipeline Stage

This script should be executed as part of CICD pipelines to deploy content from a source workspace to a target workspace. Workspaces should exist in adjacent stages within an associated deployment pipeline, e.g. DEV -> TEST, TEST -> PROD.

- Call `./deploy-fabric-pipeline-stage.py`, substituting in your values as required.

``` py
python3 deploy-fabric-pipeline-stage.py {DEPLOYMENT_PIPELINE_NAME} {REFRESH_TOKEN} {TENANT_ID} {WORKSPACE_NAME} {SOURCE_STAGE_NAME} {TARGET_STAGE_NAME}                                           
```

- On successful execution, this script should return a long running operation ID that can be queried to poll for success. This script does not currently implement this call, running asynchronously instead.
