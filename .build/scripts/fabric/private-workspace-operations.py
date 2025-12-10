import argparse
import sys
from shared import set_fabric_request_headers, get_fabric_workspace_by_name, manage_workspace, assign_role_to_workspace

def main():
    parser = argparse.ArgumentParser(description="Create a Private Developer Workspace")
    parser.add_argument("tenantId", type=str, help="Tenant ID")
    parser.add_argument("refreshToken", type=str, help="Refresh Token")
    parser.add_argument("developerName", type=str, help="Developer Name")
    parser.add_argument("action", type=str, help="Workspace create or delete")
    parser.add_argument("engineeringGroupID", type=str, help="Engineering Security Group ID")

    args = parser.parse_args()

    try:
        if args.action not in ['create', 'delete']:
            print(f'Workspace action {args.action} not recognized')
            sys.exit(1)

        print("Setting Fabric request headers...")
        base_url, fabric_headers = set_fabric_request_headers(args.tenantId, args.refreshToken)
        workspace_name = f"gs_tdm_dev_private_workspace_{args.developerName}"

        print("Checking if workspace exists...")
        workspace = get_fabric_workspace_by_name(base_url, fabric_headers, workspace_name)

        if workspace and not workspace['displayName'].startswith('gs_tdm_dev_private'):
            print(f"{args.action} not allowed on workspace: {workspace['displayName']}")
            sys.exit(1)

        if workspace and args.action == 'create':
            print(f"A workspace with the requested name already exists: {workspace['displayName']}")
            sys.exit(0)

        if not workspace and args.action == 'delete':
            print(f"A workspace with the requested name does not exists: {workspace_name}")
            sys.exit(1)
        
        print(f"{args.action.capitalize()} workspace...")
        id = manage_workspace(base_url, fabric_headers, workspace_name, workspace['id'] if workspace else None, args.action)

        if args.action.lower() == 'create':
            print(f"Successfully created workspace {workspace_name}")
            print("Adding workspace role assignment...")
            assign_role_to_workspace(base_url, fabric_headers, id, "Admin", args.engineeringGroupID)
            print("Successfully assigned role to workspace")
        else:
            print(f"Successfully deleted workspace {workspace_name}")

    except Exception as e:
        print(f"Error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()
