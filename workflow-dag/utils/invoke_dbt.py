def get_gcp_auth_token(audience):
    """
    make_authorized_get_request makes a GET request to the specified HTTP endpoint
    by authenticating with the ID token obtained from the google-auth client library
    using the specified audience value.
    """
    # Cloud Run uses your service's hostname as the `audience` value
    # audience = 'https://my-cloud-run-service.run.app/'
    # For Cloud Run, `endpoint` is the URL (hostname + path) receiving the request
    # endpoint = 'https://my-cloud-run-service.run.app/my/awesome/url'
    import google.auth.transport.requests
    import google.oauth2.id_token

    auth_req = google.auth.transport.requests.Request()
    id_token = google.oauth2.id_token.fetch_id_token(auth_req, audience)
    return id_token


def invoke_dbt_command(jwt, service_hostname, shell_command, timeout):
    from airflow.exceptions import AirflowBadRequest
    import requests

    print("dbt service - invoking command: " + str(shell_command))
    print(f"jwt: {jwt}")
    print(f"service_hostname: {service_hostname}")
    print(f"shell_command: {shell_command}")
    print(f"timeout: {timeout}")

    headers = {"Content-Type": "text/plain", "Authorization": "Bearer " + jwt}
    params = {"timeout": timeout}
    response = requests.post(
        service_hostname + "/exec", params=params, headers=headers, data=shell_command
    )
    print("dbt service - response code:" + str(response.status_code))
    print("dbt service - response body:")
    print(response.text)
    if response.status_code != 200:
        raise AirflowBadRequest(
            "dbt service command has failed. HTTP code: "
            + str(response.status_code)
            + " | "
            + str(response.text)
        )
