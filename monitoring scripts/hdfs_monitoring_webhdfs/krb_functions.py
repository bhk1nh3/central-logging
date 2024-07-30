import requests
from requests import Response
from requests_kerberos import HTTPKerberosAuth, REQUIRED

kerbos_auth= HTTPKerberosAuth(mutual_authentication=REQUIRED, sanitize_mutual_error_response=False)


def webhdfs_api_call(protocol_node_port: str, path: str, api_endpoint: str) -> Response:
    """
    helper function to check whether connectivity via webhdfds works as expected
    (by listing content of tech user home)
    :param protocol_node_port: name node and port
    :param path: path to insert (without leading or trailing slashes)
    :param api_endpoint: webhdfs endpoint to call, e.g.?op=LISTSTATUs
    :return: the rest call's response
    """
    headers = {'content-type': 'application/octet-stream'}
    url = f"{protocol_node_port}/webhdfs/v1/{path}{api_endpoint}"
    print("calling webhdfs api: %s", url)
    r: Response = requests.get(url, headers=headers,verify='/hdfs_monitoring/Bosch-CA-bundle.cert.pem', auth=kerbos_auth)
    print(r)
    return r
