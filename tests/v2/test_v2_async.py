import json
import pytest
import time

from context_v2 import (ApiKeyAuth,
                       AsyncFirecrest,
                       AsyncExternalDownload,
                       AsyncExternalUpload,
                       TransferJobTimeoutException,
                       correlation_id,
                       NotImplementedOnAPIversion,
                       UnexpectedStatusException)
from werkzeug.wrappers import Response
from werkzeug.wrappers import Request
from handlers import (fc_server,
                      filesystem_handler,
                      read_json_file,
                      status_handler,
                      submit_handler)


@pytest.fixture
def valid_client(fc_server):
    class ValidAuthorization:
        def get_access_token(self):
            return "VALID_TOKEN"

    client = AsyncFirecrest(
        firecrest_url=fc_server.url_for("/"),
        authorization=ValidAuthorization()
    )
    client.set_api_version("2.99.0") # Set to a high enough version for all tests
    return client


@pytest.fixture
def invalid_client(fc_server):
    class InvalidAuthorization:
        def get_access_token(self):
            return "INVALID_TOKEN"

    return AsyncFirecrest(
        firecrest_url=fc_server.url_for("/"),
        authorization=InvalidAuthorization()
    )


@pytest.mark.asyncio
async def test_systems(valid_client):
    data = read_json_file("v2/responses/systems.json")
    resp = await valid_client.systems()
    assert resp == data["response"]["systems"]


@pytest.mark.asyncio
async def test_partitions(valid_client):
    data = read_json_file("v2/responses/partitions.json")
    resp = await valid_client.partitions("cluster")
    assert resp == data["response"]["partitions"]


@pytest.mark.asyncio
async def test_nodes(valid_client):
    data = read_json_file("v2/responses/nodes.json")
    resp = await valid_client.nodes("cluster")
    assert resp == data["response"]["nodes"]


@pytest.mark.asyncio
async def test_reservations(valid_client):
    data = read_json_file("v2/responses/reservations.json")
    resp = await valid_client.reservations("cluster")
    assert resp == data["response"]["reservations"]


@pytest.mark.asyncio
async def test_userinfo(valid_client):
    data = read_json_file("v2/responses/userinfo.json")
    resp = await valid_client.userinfo("cluster")
    assert resp == data["response"]


@pytest.mark.asyncio
async def test_head(valid_client):
    data = read_json_file("v2/responses/head.json")
    resp = await valid_client.head("cluster", "/path/to/file")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_head_bytes(valid_client):
    data = read_json_file("v2/responses/head_bytes.json")
    resp = await valid_client.head("cluster", "/path/to/file", num_bytes=8)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_head_bytes_exclude_trailing(valid_client):
    data = read_json_file("v2/responses/head_bytes_exclude_trailing.json")
    resp = await valid_client.head("cluster", "/path/to/file",
                                   num_bytes=8, exclude_trailing=True)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_head_lines(valid_client):
    data = read_json_file("v2/responses/head_lines.json")
    resp = await valid_client.head("cluster", "/path/to/file",
                                  num_lines=4)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_head_lines_exclude_trailing(valid_client):
    data = read_json_file("v2/responses/head_lines_exclude_trailing.json")
    resp = await valid_client.head("cluster", "/path/to/file",
                                   exclude_trailing=True, num_lines=4)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_head_lines_and_bytes(valid_client):
    with pytest.raises(ValueError) as excinfo:
        await valid_client.head("cluster", "/path/to/file", num_bytes=8,
                                num_lines=4)

    assert str(excinfo.value) == (
        "You cannot specify both `num_bytes` and `num_lines`."
    )


@pytest.mark.asyncio
async def test_tail(valid_client):
    data = read_json_file("v2/responses/tail.json")
    resp = await valid_client.tail("cluster", "/path/to/file")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_tail_bytes(valid_client):
    data = read_json_file("v2/responses/tail_bytes.json")
    resp = await valid_client.tail("cluster", "/path/to/file", num_bytes=8)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_tail_bytes_exclude_beginning(valid_client):
    data = read_json_file("v2/responses/tail_bytes_exclude_beginning.json")
    resp = await valid_client.tail("cluster", "/path/to/file",
                                   num_bytes=8, exclude_beginning=True)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_tail_lines(valid_client):
    data = read_json_file("v2/responses/tail_lines.json")
    resp = await valid_client.tail("cluster", "/path/to/file",
                             num_lines=4)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_tail_lines_exclude_beginning(valid_client):
    data = read_json_file("v2/responses/tail_lines_exclude_beginning.json")
    resp = await valid_client.tail("cluster", "/path/to/file",
                                   exclude_beginning=True, num_lines=4)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_tail_lines_and_bytes(valid_client):
    with pytest.raises(ValueError) as excinfo:
        await valid_client.tail("cluster", "/path/to/file", num_bytes=8,
                                 num_lines=4)

    assert str(excinfo.value) == (
        "You cannot specify both `num_bytes` and `num_lines`."
    )


@pytest.mark.asyncio
async def test_ls(valid_client):
    data = read_json_file("v2/responses/ls.json")
    resp = await valid_client.list_files("cluster", "/home/user")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_ls_dereference(valid_client):
    data = read_json_file("v2/responses/ls_dereference.json")
    resp = await valid_client.list_files("cluster", "/home/user",
                                         dereference=True)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_ls_hidden(valid_client):
    data = read_json_file("v2/responses/ls_hidden.json")
    resp = await valid_client.list_files("cluster", "/home/user",
                                         show_hidden=True)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_ls_recursive(valid_client):
    data = read_json_file("v2/responses/ls_recursive.json")
    resp = await valid_client.list_files("cluster", "/home/user",
                                         recursive=True)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_ls_uid(valid_client):
    data = read_json_file("v2/responses/ls_uid.json")
    resp = await valid_client.list_files("cluster", "/home/user",
                                         numeric_uid=True)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_ls_invalid_path(valid_client):
    data = read_json_file("v2/responses/ls_invalid_path.json")
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await valid_client.list_files("cluster", "/invalid/path")

    byte_content = excinfo.value.responses[-1].content
    decoded_string = byte_content.decode('utf-8')
    response_dict = json.loads(decoded_string)
    message = response_dict["message"]

    assert str(message) == (
        "ls: cannot access '/invalid/path': No such file or directory"
    )


@pytest.mark.asyncio
async def test_view(valid_client):
    data = read_json_file("v2/responses/view.json")
    resp = await valid_client.view("cluster", "/home/user/file")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_view_size_and_offset(valid_client, fc_server):
    data = read_json_file("v2/responses/view.json")
    seen = []

    def view_handler(request: Request):
        seen.append(dict(request.args))
        return Response(
            json.dumps(data["response"]),
            status=200,
            content_type="application/json",
        )

    fc_server.expect_oneshot_request(
        "/filesystem/cluster/ops/view", method="GET"
    ).respond_with_handler(view_handler)
    resp = await valid_client.view(
        "cluster", "/home/user/file", size=100, offset=20
    )
    assert resp == data["response"]["output"]
    assert seen == [{"path": "/home/user/file", "size": "100", "offset": "20"}]

    # When not set, the parameters are left to the server's defaults
    fc_server.expect_oneshot_request(
        "/filesystem/cluster/ops/view", method="GET"
    ).respond_with_handler(view_handler)
    await valid_client.view("cluster", "/home/user/file")
    assert seen[-1] == {"path": "/home/user/file"}



@pytest.mark.asyncio
async def test_stat(valid_client):
    data = read_json_file("v2/responses/stat.json")
    resp = await valid_client.stat("cluster", "/home/user/file")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_stat_dereference(valid_client):
    data = read_json_file("v2/responses/stat_dereference.json")
    resp = await valid_client.stat("cluster", "/home/user/file",
                                   dereference=True)
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_file_type(valid_client):
    data = read_json_file("v2/responses/file.json")
    resp = await valid_client.file_type("cluster", "/home/user/file")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_checksum(valid_client):
    data = read_json_file("v2/responses/checksum.json")
    resp = await valid_client.checksum("cluster", "/home/user/file")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_mkdir(valid_client):
    data = read_json_file("v2/responses/mkdir.json")
    resp = await valid_client.mkdir("cluster", "/home/user/file")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_chown(valid_client):
    data = read_json_file("v2/responses/chown.json")
    resp = await valid_client.chown("cluster", "/home/user/file",
                                    "test1", "users")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_chown_not_permitted(valid_client):
    data = read_json_file("v2/responses/chown_not_permitted.json")
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await valid_client.chown("cluster", "/home/test1/xxx",
                                 "test1", "users")

    exc = excinfo.value
    assert str(exc) == (
        f"last request: 403 {data['response']}"
        f" [X-Request-ID: {exc.request_id},"
        f" X-Correlation-ID: {exc.correlation_id}]: expected status 200"
    )


@pytest.mark.asyncio
async def test_chmod(valid_client):
    data = read_json_file("v2/responses/chmod.json")
    resp = await valid_client.chmod("cluster", "/home/user/xxx",
                                    "777")
    assert resp == data["response"]["output"]


@pytest.mark.asyncio
async def test_rm(valid_client):
    data = read_json_file("v2/responses/rm.json")
    resp = await valid_client.rm("cluster", "/home/user/file")
    assert resp == data["response"]# ["output"]


@pytest.mark.asyncio
async def test_job_info(valid_client):
    data = read_json_file("v2/responses/job_info.json")
    resp = await valid_client.job_info("cluster")
    assert resp == data["response"]["jobs"]


@pytest.mark.asyncio
async def test_job_info_jobid(valid_client):
    data = read_json_file("v2/responses/job_info.json")
    resp = await valid_client.job_info("cluster", "1")
    assert resp == data["response"]["jobs"]


@pytest.mark.asyncio
async def test_job_allusers(valid_client):
    data = read_json_file("v2/responses/job_info_all_users.json")
    resp = await valid_client.job_info("cluster", allusers=True)
    assert resp == data["response"]["jobs"]


@pytest.mark.asyncio
async def test_job_info_account(valid_client):
    data = read_json_file("v2/responses/job_info_account.json")
    resp = await valid_client.job_info("cluster", account="users2")
    assert resp == data["response"]["jobs"]


@pytest.mark.asyncio
async def test_job_info_name(valid_client):
    data = read_json_file("v2/responses/job_info_name.json")
    resp = await valid_client.job_info("cluster", name="allocation")
    assert resp == data["response"]["jobs"]


@pytest.mark.asyncio
async def test_job_info_name_old_api(valid_client):
    valid_client.set_api_version("2.5.7")
    with pytest.raises(NotImplementedOnAPIversion):
        await valid_client.job_info("cluster", name="allocation")


@pytest.mark.asyncio
async def test_job_info_time_window(valid_client):
    data = read_json_file("v2/responses/job_info_time_window.json")
    resp = await valid_client.job_info("cluster", time_window="7d")
    assert resp == data["response"]["jobs"]


@pytest.mark.asyncio
async def test_job_info_time_window_old_api(valid_client):
    valid_client.set_api_version("2.5.7")
    with pytest.raises(NotImplementedOnAPIversion):
        await valid_client.job_info("cluster", time_window="7d")


@pytest.mark.asyncio
async def test_job_metadata(valid_client):
    data = read_json_file("v2/responses/job_metadata.json")
    resp = await valid_client.job_metadata("cluster", "1")
    assert resp == data["response"]["jobs"]


@pytest.mark.asyncio
async def test_job_submit(valid_client):
    data = read_json_file("v2/responses/job_submit.json")
    resp = await valid_client.submit("cluster", "/path/to/dir",
                                     script_str="...")
    assert resp == data["response"]


@pytest.mark.asyncio
async def test_job_submit_partition_reservation(valid_client):
    data = read_json_file("v2/responses/job_submit.json")
    resp = await valid_client.submit("cluster", "/path/to/dir",
                                     script_str="...",
                                     partition="part_a",
                                     reservation="res_a")
    assert resp == data["response"]


@pytest.mark.asyncio
async def test_job_submit_partition_old_api(valid_client):
    valid_client.set_api_version("2.5.3")
    with pytest.raises(NotImplementedOnAPIversion):
        await valid_client.submit("cluster", "/path/to/dir",
                                  script_str="...", partition="part_a")


@pytest.mark.asyncio
async def test_job_submit_reservation_old_api(valid_client):
    valid_client.set_api_version("2.5.3")
    with pytest.raises(NotImplementedOnAPIversion):
        await valid_client.submit("cluster", "/path/to/dir",
                                  script_str="...", reservation="res_a")


@pytest.mark.asyncio
async def test_job_submit_optional_params(valid_client, fc_server):
    data = read_json_file("v2/responses/job_submit.json")
    fc_server.expect_oneshot_request(
        "/compute/cluster/jobs",
        method="POST",
        json={
            "job": {
                "working_directory": "/path/to/dir",
                "script": "...",
                "env": ["VAR=value"],
                "name": "myjob",
                "standardInput": "/dev/null",
                "standardOutput": "job.out",
                "standardError": "job.err",
                "constraints": "gpu",
                "nodes": 2,
                "tasksPerNode": 4,
                "cpusPerTask": 8,
                "memoryPerNode": 1024,
                "timeLimit": 30,
            }
        },
    ).respond_with_json(data["response"], status=data["status_code"])
    resp = await valid_client.submit(
        "cluster", "/path/to/dir",
        script_str="...",
        env_vars=["VAR=value"],
        name="myjob",
        standard_input="/dev/null",
        standard_output="job.out",
        standard_error="job.err",
        constraints="gpu",
        nodes=2,
        tasks_per_node=4,
        cpus_per_task=8,
        memory_per_node=1024,
        time_limit=30,
    )
    assert resp == data["response"]


@pytest.mark.asyncio
async def test_job_submit_job_description_old_api(valid_client, fc_server):
    # These fields are not new in 2.6.2 and must not be version-gated
    data = read_json_file("v2/responses/job_submit.json")
    valid_client.set_api_version("2.6.1")
    fc_server.expect_oneshot_request(
        "/compute/cluster/jobs",
        method="POST",
        json={
            "job": {
                "working_directory": "/path/to/dir",
                "script": "...",
                "name": "myjob",
                "standardInput": "/dev/null",
                "standardOutput": "job.out",
                "standardError": "job.err",
                "constraints": "gpu",
            }
        },
    ).respond_with_json(data["response"], status=data["status_code"])
    resp = await valid_client.submit(
        "cluster", "/path/to/dir",
        script_str="...",
        name="myjob",
        standard_input="/dev/null",
        standard_output="job.out",
        standard_error="job.err",
        constraints="gpu",
    )
    assert resp == data["response"]


@pytest.mark.parametrize(
    "arg",
    ["nodes", "tasks_per_node", "cpus_per_task", "memory_per_node",
     "time_limit"],
)
@pytest.mark.asyncio
async def test_job_submit_resources_old_api(valid_client, arg):
    valid_client.set_api_version("2.6.1")
    with pytest.raises(NotImplementedOnAPIversion, match=arg):
        await valid_client.submit("cluster", "/path/to/dir",
                                  script_str="...", **{arg: 1})


@pytest.mark.asyncio
async def test_job_info_old_api(valid_client):
    # The default arguments must work with any version of the API
    data = read_json_file("v2/responses/job_info.json")
    valid_client.set_api_version("2.2.6")
    resp = await valid_client.job_info("cluster")
    assert resp == data["response"]["jobs"]


@pytest.mark.asyncio
async def test_job_info_allusers_old_api(valid_client):
    valid_client.set_api_version("2.2.6")
    with pytest.raises(NotImplementedOnAPIversion):
        await valid_client.job_info("cluster", allusers=True)


@pytest.mark.asyncio
async def test_cp_old_api(valid_client, fc_server):
    valid_client.set_api_version("2.2.7")
    fc_server.expect_oneshot_request(
        "/filesystem/cluster/transfer/cp", method="POST"
    ).respond_with_json({"transferJob": {"jobId": 1}}, status=201)
    resp = await valid_client.cp("cluster", "/path/a", "/path/b",
                                 blocking=False)
    assert resp == {"transferJob": {"jobId": 1}}

    with pytest.raises(NotImplementedOnAPIversion):
        await valid_client.cp("cluster", "/path/a", "/path/b",
                              dereference=True, blocking=False)


@pytest.mark.asyncio
async def test_job_submit_no_script(valid_client):
    with pytest.raises(ValueError) as excinfo:
        await valid_client.submit("cluster", "/path/to/dir")

    assert str(excinfo.value) == (
        "Exactly one of the arguments `script_str`, "
        "`script_local_path` or `script_remote_path` must be set."
    )


def _version_header_client(httpserver, app_version):
    class ValidAuthorization:
        def get_access_token(self):
            return "VALID_TOKEN"

    headers = {"f7t-appversion": app_version} if app_version else None
    data = read_json_file("v2/responses/systems.json")
    httpserver.expect_request(
        "/status/systems", method="GET"
    ).respond_with_json(data["response"], headers=headers)
    return AsyncFirecrest(
        firecrest_url=httpserver.url_for("/"),
        authorization=ValidAuthorization()
    )


@pytest.mark.asyncio
async def test_api_version_autodetect(httpserver):
    client = _version_header_client(httpserver, "2.6.1")
    assert str(client._api_version) == "2.6.2"
    await client.systems()
    assert str(client._api_version) == "2.6.1"


@pytest.mark.asyncio
async def test_api_version_autodetect_invalid_version(httpserver):
    client = _version_header_client(httpserver, "2.x.x")
    await client.systems()
    assert str(client._api_version) == "2.6.2"


@pytest.mark.asyncio
async def test_api_version_autodetect_no_header(httpserver):
    client = _version_header_client(httpserver, None)
    await client.systems()
    assert str(client._api_version) == "2.6.2"


@pytest.mark.asyncio
async def test_api_version_explicit_disables_autodetect(httpserver):
    client = _version_header_client(httpserver, "2.6.1")
    client.set_api_version("2.3.0")
    await client.systems()
    assert str(client._api_version) == "2.3.0"


@pytest.mark.asyncio
async def test_tracing_headers(valid_client, fc_server):
    await valid_client.systems()
    await valid_client.partitions("cluster")

    requests = [req for req, _ in fc_server.log]
    assert len(requests) == 2
    for req in requests:
        assert req.headers["X-Request-ID"]
        assert req.headers["X-Correlation-ID"]

    # Every request gets a fresh request ID and every method call gets its
    # own auto-generated correlation ID
    assert (
        requests[0].headers["X-Request-ID"] !=
        requests[1].headers["X-Request-ID"]
    )
    assert (
        requests[0].headers["X-Correlation-ID"] !=
        requests[1].headers["X-Correlation-ID"]
    )


@pytest.mark.asyncio
async def test_user_provided_correlation_id(valid_client, fc_server):
    with correlation_id("my-workflow-id"):
        await valid_client.systems()
        await valid_client.partitions("cluster")

    requests = [req for req, _ in fc_server.log]
    assert len(requests) == 2
    for req in requests:
        assert req.headers["X-Correlation-ID"] == "my-workflow-id"

    # The request IDs are still unique per request
    assert (
        requests[0].headers["X-Request-ID"] !=
        requests[1].headers["X-Request-ID"]
    )


@pytest.mark.asyncio
async def test_exception_carries_tracing_ids(invalid_client, fc_server):
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await invalid_client.systems()

    exc = excinfo.value
    requests = [req for req, _ in fc_server.log]
    assert exc.request_id == requests[-1].headers["X-Request-ID"]
    assert exc.correlation_id == requests[-1].headers["X-Correlation-ID"]
    # The IDs show up in the exception message
    assert exc.request_id in str(exc)
    assert exc.correlation_id in str(exc)


@pytest.mark.asyncio
async def test_api_key_auth(fc_server):
    data = read_json_file("v2/responses/systems.json")
    client = AsyncFirecrest(
        firecrest_url=fc_server.url_for("/"),
        authorization=ApiKeyAuth("VALID_KEY"),
    )
    client.set_api_version("2.99.0")
    assert await client.systems() == data["response"]["systems"]


@pytest.mark.asyncio
async def test_api_key_auth_invalid(fc_server):
    client = AsyncFirecrest(
        firecrest_url=fc_server.url_for("/"),
        authorization=ApiKeyAuth("INVALID_KEY"),
    )
    client.set_api_version("2.99.0")
    with pytest.raises(UnexpectedStatusException):
        await client.systems()


@pytest.mark.asyncio
async def test_async_auth_headers(fc_server):
    class AsyncAuthorization:
        async def auth_headers(self):
            return {"Authorization": "Bearer VALID_TOKEN"}

    data = read_json_file("v2/responses/systems.json")
    client = AsyncFirecrest(
        firecrest_url=fc_server.url_for("/"),
        authorization=AsyncAuthorization(),
    )
    client.set_api_version("2.99.0")
    assert await client.systems() == data["response"]["systems"]


# Retry policy tests

import httpx  # noqa: E402
from unittest.mock import AsyncMock  # noqa: E402
from context_v2 import RetryPolicy, RetryRule  # noqa: E402


def _no_sleep(policy):
    for key in list(policy.rules):
        for rule in policy.rules_for(key):
            rule.backoff_factor = 0
            rule.max_backoff = 0

    return policy


def _hits(fc_server, path, method=None):
    return [
        req for req, _ in fc_server.log
        if req.path == path and (method is None or req.method == method)
    ]


def _fail_once(fc_server, path, method, status, body=None, headers=None):
    body = body if body is not None else {"message": f"failure {status}"}
    fc_server.expect_oneshot_request(path, method=method).respond_with_json(
        body, status=status, headers=headers
    )


@pytest.fixture
def retry_client(valid_client):
    _no_sleep(valid_client.retry_policy)
    return valid_client


@pytest.mark.asyncio
async def test_retry_transient_status_then_success(retry_client, fc_server):
    data = read_json_file("v2/responses/systems.json")
    _fail_once(fc_server, "/status/systems", "GET", 503)
    _fail_once(fc_server, "/status/systems", "GET", 424)
    _fail_once(fc_server, "/status/systems", "GET", 502)
    resp = await retry_client.systems()
    assert resp == data["response"]["systems"]
    assert len(_hits(fc_server, "/status/systems")) == 4


@pytest.mark.asyncio
async def test_retry_budget_exhausted(retry_client, fc_server):
    retry_client.retry_policy.rules[503].max_retries = 1
    _fail_once(fc_server, "/status/systems", "GET", 503)
    _fail_once(fc_server, "/status/systems", "GET", 503)
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await retry_client.systems()

    assert len(_hits(fc_server, "/status/systems")) == 2
    last = excinfo.value.responses[-1]
    assert last.status_code == 503
    assert last.extensions["firecrest_retries"] == 1


@pytest.mark.asyncio
async def test_retry_504_only_for_idempotent_requests(retry_client, fc_server):
    # Reading the job information is safe to repeat
    _fail_once(fc_server, "/compute/cluster/jobs/1", "GET", 504)
    resp = await retry_client.job_info("cluster", "1")
    assert isinstance(resp, list)
    assert len(_hits(fc_server, "/compute/cluster/jobs/1")) == 2

    # The submission may have gone through before the timeout: not retried
    _fail_once(fc_server, "/compute/cluster/jobs", "POST", 504)
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await retry_client.submit("cluster", "/path/to/dir", script_str="...")

    assert excinfo.value.responses[-1].status_code == 504
    assert len(_hits(fc_server, "/compute/cluster/jobs", "POST")) == 1


@pytest.mark.asyncio
async def test_retry_pre_command_status_on_submit(retry_client, fc_server):
    data = read_json_file("v2/responses/job_submit.json")
    _fail_once(fc_server, "/compute/cluster/jobs", "POST", 503)
    resp = await retry_client.submit("cluster", "/path/to/dir", script_str="...")
    assert resp == data["response"]
    assert len(_hits(fc_server, "/compute/cluster/jobs", "POST")) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 401, 403, 404, 500, 501])
async def test_no_retry_on_other_statuses(retry_client, fc_server, status):
    _fail_once(fc_server, "/status/systems", "GET", status)
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await retry_client.systems()

    assert excinfo.value.responses[-1].status_code == status
    assert len(_hits(fc_server, "/status/systems")) == 1


@pytest.mark.asyncio
async def test_retry_rule_with_message_pattern(retry_client, fc_server):
    retry_client.retry_policy.rules[500] = RetryRule(
        message="exit status:124", backoff_factor=0
    )
    _fail_once(fc_server, "/status/systems", "GET", 500,
               body={"message": "Remote process failed with exit status:124"})
    await retry_client.systems()
    assert len(_hits(fc_server, "/status/systems")) == 2

    _fail_once(fc_server, "/status/systems", "GET", 500,
               body={"message": "Remote process failed with exit status:1"})
    with pytest.raises(UnexpectedStatusException):
        await retry_client.systems()

    assert len(_hits(fc_server, "/status/systems")) == 3


@pytest.mark.asyncio
async def test_retry_rate_limit(retry_client, fc_server):
    _fail_once(fc_server, "/status/systems", "GET", 429,
               headers={"Retry-After": "0"})
    await retry_client.systems()
    assert len(_hits(fc_server, "/status/systems")) == 2

    retry_client.num_retries_rate_limit = 1
    _fail_once(fc_server, "/status/systems", "GET", 429,
               headers={"Retry-After": "0"})
    _fail_once(fc_server, "/status/systems", "GET", 429,
               headers={"Retry-After": "0"})
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await retry_client.systems()

    assert excinfo.value.responses[-1].status_code == 429
    assert len(_hits(fc_server, "/status/systems")) == 4


@pytest.mark.asyncio
async def test_retry_budgets_are_per_rule(retry_client, fc_server):
    retry_client.retry_policy.rules[503].max_retries = 1
    retry_client.num_retries_rate_limit = 1
    _fail_once(fc_server, "/status/systems", "GET", 429,
               headers={"Retry-After": "0"})
    _fail_once(fc_server, "/status/systems", "GET", 503)
    await retry_client.systems()
    assert len(_hits(fc_server, "/status/systems")) == 3


@pytest.mark.asyncio
async def test_retry_transport_errors(retry_client, monkeypatch):
    rules = retry_client.retry_policy.rules
    get = AsyncMock(side_effect=httpx.ConnectError("connection refused"))
    monkeypatch.setattr(retry_client._session, "get", get)
    with pytest.raises(httpx.ConnectError):
        await retry_client.systems()

    assert get.call_count == 1 + rules[httpx.ConnectError].max_retries

    # A read timeout may have reached the server: a submission is not
    # repeated...
    post = AsyncMock(side_effect=httpx.ReadTimeout("timed out"))
    monkeypatch.setattr(retry_client._session, "post", post)
    with pytest.raises(httpx.ReadTimeout):
        await retry_client.submit("cluster", "/path/to/dir", script_str="...")

    assert post.call_count == 1

    # ...but a read is
    get = AsyncMock(side_effect=httpx.ReadTimeout("timed out"))
    monkeypatch.setattr(retry_client._session, "get", get)
    with pytest.raises(httpx.ReadTimeout):
        await retry_client.systems()

    assert get.call_count == 1 + rules[httpx.ReadTimeout].max_retries


@pytest.mark.asyncio
async def test_disabled_retry_policy(fc_server):
    class ValidAuthorization:
        def get_access_token(self):
            return "VALID_TOKEN"

    client = AsyncFirecrest(
        firecrest_url=fc_server.url_for("/"),
        authorization=ValidAuthorization(),
        retry_policy=RetryPolicy.disabled(),
    )
    _fail_once(fc_server, "/status/systems", "GET", 503)
    with pytest.raises(UnexpectedStatusException):
        await client.systems()

    assert len(_hits(fc_server, "/status/systems")) == 1


@pytest.mark.asyncio
async def test_cancel_job_already_completed_after_retry(retry_client, fc_server):
    already_done = {
        "message": "scancel: error: Kill job error on job id 1: "
                   "Job/step already completing or completed"
    }
    _fail_once(fc_server, "/compute/cluster/jobs/1", "DELETE", 504)
    _fail_once(fc_server, "/compute/cluster/jobs/1", "DELETE", 500,
               body=already_done)
    assert await retry_client.cancel_job("cluster", "1") == {}
    assert len(_hits(fc_server, "/compute/cluster/jobs/1", "DELETE")) == 2

    # Without a previous attempt the error is reported as usual
    _fail_once(fc_server, "/compute/cluster/jobs/1", "DELETE", 500,
               body=already_done)
    with pytest.raises(UnexpectedStatusException):
        await retry_client.cancel_job("cluster", "1")

    assert len(_hits(fc_server, "/compute/cluster/jobs/1", "DELETE")) == 3


@pytest.mark.asyncio
async def test_wait_for_job_propagates_errors(retry_client, fc_server):
    retry_client.retry_policy.rules[503].max_retries = 0
    _fail_once(fc_server, "/compute/cluster/jobs/1", "GET", 503)
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await retry_client.wait_for_job("cluster", "1")

    assert excinfo.value.responses[-1].status_code == 503


@pytest.mark.asyncio
async def test_retry_small_upload_keeps_body(retry_client, fc_server, tmp_path):
    content = b"hello from the retry test"
    local_file = tmp_path / "file.txt"
    local_file.write_bytes(content)

    def upload_handler(request: Request):
        assert request.files["file"].filename == "remote.txt"
        assert request.files["file"].read() == content
        return Response(status=204)

    _fail_once(fc_server, "/filesystem/cluster/ops/upload", "POST", 503)
    fc_server.expect_request(
        "/filesystem/cluster/ops/upload", method="POST"
    ).respond_with_handler(upload_handler)
    await retry_client.upload("cluster", local_file, "/home/user", "remote.txt")
    assert len(_hits(fc_server, "/filesystem/cluster/ops/upload", "POST")) == 2


# The transfer job returned by the `transfer/*` endpoints when an `ops/*`
# command times out and the client falls back to a job.
_TRANSFER_JOB = {
    "transferJob": {
        "jobId": 27,
        "system": "cluster",
        "workingDirectory": "/home/user/.f7t",
        "logs": {
            "outputLog": "/home/user/.f7t/.f7t_file_handling_job_27.log",
            "errorLog": "/home/user/.f7t/.f7t_file_handling_job_27_error.log",
        },
    }
}


def _expect_transfer(fc_server, path, method, status):
    fc_server.expect_oneshot_request(path, method=method).respond_with_json(
        _TRANSFER_JOB, status=status
    )


# 408 is the command timeout of API < 2.6.0, 504 the one of API >= 2.6.0
@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_status", [408, 504])
async def test_compress_falls_back_to_job_on_timeout(
    valid_client, fc_server, timeout_status
):
    _fail_once(fc_server, "/filesystem/cluster/ops/compress", "POST", timeout_status)
    _expect_transfer(fc_server, "/filesystem/cluster/transfer/compress", "POST", 201)
    await valid_client.compress(
        "cluster", "/home/user/dir", "/home/user/dir.tar.gz", blocking=False
    )
    assert len(_hits(fc_server, "/filesystem/cluster/ops/compress", "POST")) == 1
    assert len(_hits(fc_server, "/filesystem/cluster/transfer/compress", "POST")) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_status", [408, 504])
async def test_extract_falls_back_to_job_on_timeout(
    valid_client, fc_server, timeout_status
):
    _fail_once(fc_server, "/filesystem/cluster/ops/extract", "POST", timeout_status)
    _expect_transfer(fc_server, "/filesystem/cluster/transfer/extract", "POST", 201)
    await valid_client.extract(
        "cluster", "/home/user/dir.tar.gz", "/home/user/dir", blocking=False
    )
    assert len(_hits(fc_server, "/filesystem/cluster/ops/extract", "POST")) == 1
    assert len(_hits(fc_server, "/filesystem/cluster/transfer/extract", "POST")) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_status", [408, 504])
async def test_rm_falls_back_to_job_on_timeout(
    valid_client, fc_server, timeout_status
):
    _fail_once(fc_server, "/filesystem/cluster/ops/rm", "DELETE", timeout_status)
    _expect_transfer(fc_server, "/filesystem/cluster/transfer/rm", "DELETE", 200)
    resp = await valid_client.rm("cluster", "/home/user/file", blocking=False)
    assert resp == _TRANSFER_JOB
    assert len(_hits(fc_server, "/filesystem/cluster/ops/rm", "DELETE")) == 1
    assert len(_hits(fc_server, "/filesystem/cluster/transfer/rm", "DELETE")) == 1


@pytest.mark.asyncio
async def test_compress_other_error_is_raised(valid_client, fc_server):
    _fail_once(fc_server, "/filesystem/cluster/ops/compress", "POST", 403)
    with pytest.raises(UnexpectedStatusException) as excinfo:
        await valid_client.compress(
            "cluster", "/home/user/dir", "/home/user/dir.tar.gz", blocking=False
        )

    assert excinfo.value.responses[-1].status_code == 403
    assert len(_hits(fc_server, "/filesystem/cluster/transfer/compress", "POST")) == 0


# Timeouts of the external transfers (issue #226)
_STAGE_JOB = {"transferJob": {"jobId": 27, "system": "cluster"}}


def test_transfer_timeout_default_is_bounded(valid_client):
    timeout = valid_client.transfer_timeout
    assert isinstance(timeout, httpx.Timeout)
    assert timeout.connect is not None
    assert timeout.read is not None
    assert timeout.write is not None


@pytest.mark.asyncio
async def test_upload_to_stage_uses_transfer_timeout(
    valid_client, fc_server, tmp_path
):
    local_file = tmp_path / "local.bin"
    local_file.write_bytes(b"a" * 10)
    fc_server.expect_request("/s3/part", method="PUT").respond_with_data(
        "", headers={"ETag": "tag"}
    )
    fc_server.expect_request("/s3/complete", method="POST").respond_with_data("")

    seen = []
    session = valid_client._session
    for name in ("put", "post"):
        def spy(*args, _orig=getattr(session, name), _name=name, **kwargs):
            seen.append((_name, kwargs.get("timeout", "unset")))
            return _orig(*args, **kwargs)

        setattr(session, name, spy)

    valid_client.transfer_timeout = httpx.Timeout(7.0)
    upload = AsyncExternalUpload(
        valid_client,
        {
            **_STAGE_JOB,
            "partsUploadUrls": [
                fc_server.url_for("/s3/part"),
                fc_server.url_for("/s3/part"),
            ],
            "maxPartSize": 5,
            "completeMultipartUploadUrl": fc_server.url_for("/s3/complete"),
        },
        local_file
    )
    await upload.upload_file_to_stage()

    assert seen == [
        ("put", httpx.Timeout(7.0)),
        ("put", httpx.Timeout(7.0)),
        ("post", httpx.Timeout(7.0)),
    ]


@pytest.mark.asyncio
async def test_download_from_stage_times_out_when_stalled(
    valid_client, fc_server, tmp_path
):
    def stalled_handler(request: Request):
        time.sleep(1)
        return Response("data")

    fc_server.expect_request("/s3/download").respond_with_handler(
        stalled_handler
    )
    valid_client.transfer_timeout = 0.2
    download = AsyncExternalDownload(
        valid_client,
        {**_STAGE_JOB, "downloadUrl": fc_server.url_for("/s3/download")},
        tmp_path / "downloaded.bin"
    )
    with pytest.raises(httpx.ReadTimeout):
        await download.download_file_from_stage()


@pytest.mark.asyncio
async def test_wait_for_streamer_job_to_listen_timeout(
    valid_client, monkeypatch
):
    async def job_info(system_name, jobid):
        return [{"status": {"state": "PENDING"}}]

    monkeypatch.setattr(valid_client, "job_info", job_info)
    download = AsyncExternalDownload(valid_client, _STAGE_JOB, "unused")
    with pytest.raises(TransferJobTimeoutException):
        await download.wait_for_streamer_job_to_listen(timeout=1)


@pytest.mark.asyncio
async def test_wait_for_streamer_job_to_listen_running(
    valid_client, monkeypatch
):
    async def job_info(system_name, jobid):
        return [{"status": {"state": "RUNNING"}}]

    monkeypatch.setattr(valid_client, "job_info", job_info)
    download = AsyncExternalDownload(valid_client, _STAGE_JOB, "unused")
    await download.wait_for_streamer_job_to_listen(timeout=1)
