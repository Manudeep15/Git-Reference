import argparse
import sys
from shared import set_fabric_request_headers, get_fabric_deployment_pipeline_by_name, get_fabric_deployment_pipeline_stages, deploy_to_stage

def main():
    parser = argparse.ArgumentParser(description="Deploy to a Fabric deployment pipeline stage")
    parser.add_argument(
        "-t",
        "--tenant-id",
        dest="tenantId",
        type=str,
        required=True,
        help="The Azure Tenant ID the target Fabric Workspace belongs to.",
    )
    parser.add_argument(
        "-r",
        "--refresh-token",
        dest="refreshToken",
        type=str,
        required=True,
        help="The Refresh Token that is used to authenticate requests to the Fabric REST APIs. See the README for instructions on creating this if it does not exist.",
    )
    parser.add_argument(
        "-dpn",
        "--deployment-pipeline-name",
        dest="deploymentPipelineName",
        type=str,
        required=True,
        help="The Deployment Pipeline Name in Fabric.",
    )
    parser.add_argument(
        "-ssn",
        "--source-stage-name",
        dest="sourceDeploymentPipelineStageName",
        type=str,
        required=True,
        help="Source Deployment Pipeline Stage Name.",
    )
    parser.add_argument(
        "-tsn",
        "--target-stage-name",
        dest="targetDeploymentPipelineStageName",
        type=str,
        required=True,
        help="Target Deployment Pipeline Stage Name.",
    )


    args = parser.parse_args()

    try:
        print("Setting Fabric request headers...", flush=True)
        base_url, fabric_headers = set_fabric_request_headers(args.tenantId, args.refreshToken)

        print("Getting Fabric Deployment Pipeline...", flush=True)
        deployment_pipeline = get_fabric_deployment_pipeline_by_name(base_url, fabric_headers, args.deploymentPipelineName)

        if not deployment_pipeline:
            raise Exception(f"Deployment Pipeline '{args.deploymentPipelineName}' not found.")

        if deployment_pipeline['displayName'] != 'gs_tdm_dp':
            raise Exception(f"Deployment not allowed on '{deployment_pipeline['displayName']}'.")
        
        print(f"Getting Stages for Deployment Pipeline {deployment_pipeline['displayName']}...", flush=True)
        stages = get_fabric_deployment_pipeline_stages(base_url, fabric_headers, deployment_pipeline['id'])
        if not stages:
            raise Exception("No stages found for the deployment pipeline.")

        print(f"Deploying from stage {args.sourceDeploymentPipelineStageName} to stage {args.targetDeploymentPipelineStageName}...", flush=True)
        source_stage_id = next(stage['id'] for stage in stages if stage['displayName'] == args.sourceDeploymentPipelineStageName)
        target_stage_id = next(stage['id'] for stage in stages if stage['displayName'] == args.targetDeploymentPipelineStageName)
        deploy_to_stage(base_url, fabric_headers, deployment_pipeline['id'], source_stage_id, target_stage_id)

    except Exception as e:
        print(f"Error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()
