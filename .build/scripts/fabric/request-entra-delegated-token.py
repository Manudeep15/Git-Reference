import argparse
import msal
import json
import time

def main():
    # Create the parser
    parser = argparse.ArgumentParser(description="Entra Delegated Token Requester")

    # Add arguments
    parser.add_argument("clientId", type=str, help="The Client ID of the App Registration the user is attempting to login on-behalf-of.")
    parser.add_argument("tenantId", type=str, help="The Tenant ID of the Entra Tenant the App Registration belongs to.")

    # Parse the arguments
    args = parser.parse_args()

    # Access the arguments
    clientId = args.clientId
    tenantId = args.tenantId

    # Constants
    SCOPES = ["https://api.fabric.microsoft.com/.default"]

    # Variables
    refreshToken = None

    # Initiate MSAL client
    app = msal.PublicClientApplication(
    client_id=clientId,
    authority=f"https://login.microsoftonline.com/{tenantId}"
    )

    # Invoke device flow
    flow = app.initiate_device_flow(scopes=SCOPES)

    # Check if the user_code is part of the flow response
    if "user_code" not in flow:
        raise ValueError(f"Failed to create device flow. Err: {json.dumps(flow, indent=4)}")

    # Set an expiration time for the flow (60 seconds from now)
    flow['expires_at'] = int(time.time()) + 60

    # Display the authentication message to the user
    print(flow["message"])

    # Attempt to acquire the token by the device flow
    result = app.acquire_token_by_device_flow(flow)

    # Check if the authentication was successful
    if "access_token" in result:
        print("Successfully authenticated.")
        # Store the refresh token from the result
        refreshToken = result['refresh_token']
        print(refreshToken)
    else:
        # Handle authentication failure
        print(f"Authentication failed. Result was: {result}")
        raise Exception(f"Authentication failed. Error: {result}")

if __name__ == "__main__":
    main()