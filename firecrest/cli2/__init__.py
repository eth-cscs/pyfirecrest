#
#  Copyright (c) 2019-2023, ETH Zurich. All rights reserved.
#
#  Please, refer to the LICENSE file in the root directory.
#  SPDX-License-Identifier: BSD-3-Clause
#
import asyncio
import json
import logging
import os
import re
import typer
import yaml

import firecrest as fc

from firecrest import __app_name__, __version__
from typing import List, Optional, Union

from rich.console import Console
from rich.logging import RichHandler
from rich.theme import Theme


app = typer.Typer(
    # Disable printing locals to avoid printing the value of local
    # variables in order to hide secrets/password etc
    pretty_exceptions_show_locals=False,
)

custom_theme = {
    "repr.attrib_name": "none",
    "repr.attrib_value": "none",
    "repr.number": "none",
}
console = Console(theme=Theme(custom_theme))
client: fc.v2.AsyncFirecrest = None  # type: ignore
logger = logging.getLogger(__name__)


def json_out(obj):
    print(json.dumps(obj, indent=4))


def examine_exeption(e: Exception) -> None:
    msg = f"{__app_name__}: Operation failed"
    if isinstance(e, fc.ClientsCredentialsException):
        msg += ": could not fetch token"
    elif isinstance(e, fc.FirecrestException):
        msg += ": a Firecrest client error has occurred"
    # else:
        # in case of FirecrestException and ClientsCredentialsException
        # we don't need to log again the exception
    msg += f": {e}"

    console.print(f"[red]{msg}[/red]")


def version_callback(value: bool):
    if value:
        console.print(f"FirecREST CLI Version: {__version__}")
        raise typer.Exit()


def config_parent_load_callback(ctx: typer.Context, param: typer.CallbackParam, value: str):
    ctx.default_map = ctx.parent.default_map  # type: ignore


def config_callback(ctx: typer.Context, param: typer.CallbackParam, value: str):
    if value:
        try:
            with open(value, 'r') as f:
                config = yaml.safe_load(f)

            ctx.default_map = ctx.default_map or {}
            ctx.default_map.update(config)
        except Exception as ex:
            raise typer.BadParameter(str(ex))

    return value


@app.command(rich_help_panel="Status commands")
def server_version():
    """Provides the exact version of the FirecREST server, when available."""
    try:
        result = asyncio.run(client.server_version())
        if result is None:
            console.print("[yellow]Server version not available[/yellow]")
        else:
            console.print(result)

    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Status commands")
def systems(
    pager: Optional[bool] = typer.Option(
        False, help="Display the output in a pager application."
    ),
):
    """Provides information for the available systems in FirecREST"""
    try:
        result = asyncio.run(client.systems())
        if pager:
            with console.pager():
                console.print(json.dumps(result, indent=4))
        else:
            json_out(result)

    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Status commands")
def get_nodes(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    # nodes: Optional[List[str]] = typer.Argument(
    #     None, help="List of specific compute nodes to query."
    # ),
    pager: Optional[bool] = typer.Option(
        False, help="Display the output in a pager application."
    ),
):
    """Retrieves information about the compute nodes of the scheduler.
    """
    try:
        results = asyncio.run(client.nodes(system))
        # TODO filter by nodes (?)

        if pager:
            with console.pager():
                console.print(json.dumps(results, indent=4))

        json_out(results)
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Status commands")
def get_reservations(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    # reservations: Optional[List[str]] = typer.Argument(
    #     None, help="List of specific reservations to query."
    # ),
    pager: Optional[bool] = typer.Option(
        False, help="Display the output in a pager application."
    ),
):
    """Retrieves information about the scheduler reservations.
    """
    try:
        results = asyncio.run(client.reservations(system))
        # TODO filter by reservations (?)

        if pager:
            with console.pager():
                console.print(json.dumps(results, indent=4))

        else:
            json_out(results)
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Status commands")
def get_partitions(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    # partitions: Optional[List[str]] = typer.Argument(
    #     None, help="List of specific partitions to query."
    # ),
    pager: Optional[bool] = typer.Option(
        False, help="Display the output in a pager application."
    ),
):
    """Retrieves information about the scheduler partitions.
    """
    try:
        results = asyncio.run(client.partitions(system))
        # TODO filter by partitions (?)

        if pager:
            with console.pager():
                console.print(json.dumps(results, indent=4))
        else:
            json_out(results)

    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Status commands")
def id(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the `id` command will run.",
        envvar="FIRECREST_SYSTEM",
    ),
    raw: bool = typer.Option(False, "--json", help="Print the output in json format."),
):
    """Return the identity of the user in the remote system.
    """
    try:
        result = asyncio.run(client.userinfo(system))
        if raw:
            json_out(result)
        else:
            user = f"{result['user']['id']}({result['user']['name']})"
            groups = result["groups"]
            # API versions before 2.6.0 return the primary group in a
            # top-level `group` field; newer versions flag it in `groups`.
            group = result.get("group")
            if group is None:
                group = next(
                    (g for g in groups if g.get("default")),
                    groups[0] if groups else None,
                )
            group_str = f"{group['id']}({group['name']})" if group else ""
            all_groups = ",".join(f"{g['id']}({g['name']})" for g in groups)
            console.print(f"uid={user} gid={group_str} groups={all_groups}")
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def ls(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
    show_hidden: bool = typer.Option(
        False,
        "-a",
        "--show-hidden",
        help="Include directory entries whose names begin with a dot (‘.’).",
    ),
    recursive: bool = typer.Option(
        False,
        "-R",
        "--recursive",
        help="Recursively list directories encountered.",
    ),
    numeric_uid_gid: bool = typer.Option(
        False,
        "-n",
        "--numeric-uid-gid",
        help="Print numeric UID and GID instead of names.",
    ),
    dereference: bool = typer.Option(
        False,
        "-L",
        help="When showing file information for a symbolic link, show information for the file the link references rather than for the link itself.",
    ),
):
    """List directory contents"""
    try:
        result = asyncio.run(client.list_files(
            system,
            path,
            show_hidden,
            recursive,
            numeric_uid_gid,
            dereference
        ))
        json_out(result)


    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def mkdir(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
    p: bool = typer.Option(
        False,
        "-p",
        help="Create intermediate directories as required, equivalent to `-p` of the unix command.",
    ),
):
    """Create new directories"""
    try:
        asyncio.run(client.mkdir(system, path, p))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def mv(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    source: str = typer.Argument(..., help="The absolute source path."),
    destination: str = typer.Argument(..., help="The absolute destination path."),
    account: Optional[str] = typer.Option(None, help="The account to use for the operation."),
):
    """Rename/move files, directory, or symlink at the `source_path` to the `target_path` on `system`'s filesystem"""
    try:
        asyncio.run(client.mv(system, source, destination, account))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def chmod(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
    mode: str = typer.Argument(..., help="Same as numeric mode of linux chmod tool."),
):
    """Change the file mod bits of a given file according to the specified mode"""
    try:
        asyncio.run(client.chmod(system, path, mode))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def chown(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
    owner: str = typer.Option(None, help="Owner ID for target."),
    group: str = typer.Option(None, help="Group ID for target."),
):
    """Change the user and/or group ownership of a given file.

    If only owner or group information is passed, only that information will be updated.
    """
    try:
        asyncio.run(client.chown(system, path, owner, group))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def cp(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    source: str = typer.Argument(..., help="The absolute source path."),
    destination: str = typer.Argument(..., help="The absolute destination path."),
    dereference: bool = typer.Option(
        False,
        "-L",
        "--dereference",
        help="When copying a symbolic link, copy the file or directory the link points to rather than the link itself.",
    ),
    account: Optional[str] = typer.Option(None, help="The account to use for the operation."),
):
    """Copy files"""
    try:
        asyncio.run(
            client.cp(system, source, destination, dereference=dereference,
                      account=account)
        )
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def compress(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    source: str = typer.Argument(..., help="The absolute source path."),
    destination: str = typer.Argument(
        ...,
        help="The absolute destination path.",
        metavar="DESTINATION.tar.gz"
    ),
    dereference: bool = typer.Option(
        False,
        help="When compressing a symbolic link, compress the file or directory the link points to rather than the link itself.",
    ),
    regexp: str = typer.Option(
        None,
        help=("A regular expression to filter files to be compressed. Only "
              "files matching the expression will be compressed. Emacs "
              "Regular Expressions syntax is used."),
    ),
    account: Optional[str] = typer.Option(None, help="The account to use for the operation."),
):
    """Compress files using gzip compression.
    """
    try:
        asyncio.run(client.compress(
            system,
            source,
            destination,
            dereference=dereference,
            match_pattern=regexp,
            account=account,
            blocking=True
        ))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def extract(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    source: str = typer.Argument(..., help="The absolute source path."),
    destination: str = typer.Argument(..., help="The absolute destination path."),
    account: Optional[str] = typer.Option(None, help="The account to use for the operation."),
):
    """Extract files.
    """
    try:
        asyncio.run(client.extract(
            system,
            source,
            destination,
            account=account,
            blocking=True
        ))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def file(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
):
    """Determine file type"""
    try:
        console.print(
            asyncio.run(client.file_type(system, path))
        )
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def stat(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
    deref: bool = typer.Option(False, "-L", "--dereference", help="Follow links."),
):
    """Use the stat linux application to determine the status of a file on the system's filesystem"""
    try:
        result = asyncio.run(client.stat(system, path, deref))
        json_out(result)

    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def symlink(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    target: str = typer.Argument(..., help="The path of the original file."),
    link_name: str = typer.Argument(..., help="The name of the link to the TARGET."),
):
    """Create a symbolic link"""
    try:
        asyncio.run(client.symlink(system, target, link_name))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def rm(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
    account: Optional[str] = typer.Option(None, help="The account to use for the operation."),
    force: bool = typer.Option(
        ...,
        prompt="Are you sure you want to delete this entry?",
        help="Attempt to remove the files without prompting for confirmation, regardless of the file's permissions.",
    ),
    # TODO (?) add option to not display error to emulate `-f` from the rm command
):
    """Remove directory entries"""
    try:
        if force:
            asyncio.run(client.rm(system, path, account))
        else:
            console.print("Operation cancelled")
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def checksum(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
):
    """Calculate the SHA256 (256-bit) checksum"""
    try:
        result = asyncio.run(client.checksum(system, path))
        json_out(result)
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def head(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
    lines: str = typer.Option(
        None,
        "-n",
        "--lines",
        help="Print NUM lines of each of the specified files; with a leading '-', print all but the last NUM lines of each file",
        metavar="[-]NUM",
    ),
    bytes: str = typer.Option(
        None,
        "-c",
        "--bytes",
        help="Print NUM bytes of each of the specified files; with a leading '-', print all but the last NUM bytes of each file",
        metavar="[-]NUM",
    ),
    raw: bool = typer.Option(False, "--json", help="Print the output in json format."),
):
    """Display the beginning of a specified file.
    By default the first 10 lines will be returned.
    Bytes and lines cannot be specified simultaneously.
    """
    # TODO: add info about the max size of the file
    if lines and bytes:
        console.print(
            f"[red]{__app_name__} head: cannot specify both 'bytes' and 'lines'[/red]"
        )
        raise typer.Exit(code=1)

    try:
        lines_arg = int(lines) if lines is not None else None
        bytes_arg = int(bytes) if bytes is not None else None
        skip_ending = False
        if lines and lines.startswith("-"):
            lines_arg = abs(lines_arg)
            skip_ending = True
        elif bytes and bytes.startswith("-"):
            bytes_arg = abs(bytes_arg)
            skip_ending = True

        result = asyncio.run(client.head(
            system,
            path,
            bytes_arg,
            lines_arg,
            skip_ending
        ))
        if raw:
            json_out(result)
        else:
            console.print(result["content"], end='')
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Utilities commands")
def tail(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    path: str = typer.Argument(..., help="The absolute target path."),
    lines: str = typer.Option(
        None,
        "-n",
        "--lines",
        help="Output the last NUM lines; or use +NUM to output starting with line NUM",
        metavar="[+]NUM",
    ),
    bytes: str = typer.Option(
        None,
        "-c",
        "--bytes",
        help="Output the last NUM bytes; or use +NUM to output starting with byte NUM",
        metavar="[+]NUM",
    ),
    raw: bool = typer.Option(False, "--json", help="Print the output in json format."),
):
    """Display the end of a specified file.
    By default the last 10 lines will be returned.
    Bytes and lines cannot be specified simultaneously.
    """
    # TODO: add info about the max size of the file
    if lines and bytes:
        console.print(
            f"[red]{__app_name__} tail: cannot specify both 'bytes' and 'lines'[/red]"
        )
        raise typer.Exit(code=1)

    try:
        lines_arg = int(lines) if lines is not None else None
        bytes_arg = int(bytes) if bytes is not None else None
        skip_beginning = False
        if lines and lines.startswith("+"):
            lines_arg = abs(lines_arg)
            skip_beginning = True
        elif bytes and bytes.startswith("+"):
            bytes_arg = abs(bytes_arg)
            skip_beginning = True

        result = asyncio.run(client.tail(
            system,
            path,
            bytes_arg,
            lines_arg,
            skip_beginning
        ))

        if raw:
            json_out(result)
        else:
            console.print(
                result["content"],
                end='',
            )

    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Storage commands")
def download(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the source filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    source: str = typer.Argument(..., help="The absolute source path."),
    destination: str = typer.Argument(
        None,
        help="The destination path (can be relative).",
    ),
    account: Optional[str] = typer.Option(None, help="The account to use for the operation."),
):
    """Download a file
    """
    try:
        asyncio.run(client.download(
            system,
            source,
            destination,
            account=account,
            blocking=True
        ))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Storage commands")
def upload(
    system: str = typer.Option(
        ...,
        "-s",
        "--system",
        help="The name of the system where the source filesystem belongs to.",
        envvar="FIRECREST_SYSTEM",
    ),
    source: str = typer.Argument(..., help="The source path (can be relative)."),
    destination_directory: str = typer.Argument(
        ..., help="The absolute destination path."
    ),
    filename: str = typer.Argument(
        None,
        help="The name of the file in the system.",
    ),
    account: Optional[str] = typer.Option(None, help="The account to use for the operation."),
):
    """Upload a file
    """
    try:
        asyncio.run(client.upload(
            system,
            source,
            destination_directory,
            filename if filename is not None else os.path.basename(source),
            account=account,
            blocking=True
        ))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


def validate_env_var_format(value: List[str]):
    pattern = re.compile(r'\S+=\S+')
    for item in value:
        if not pattern.match(item):
            raise typer.BadParameter("Please use the format `VAR=VALUE`.")

    return value


@app.command(rich_help_panel="Compute commands")
def submit(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    working_dir: str = typer.Option(
        ..., help="Working directory of the job."
    ),
    job_script: str = typer.Argument(
        ...,
        help="The path of the job script. Treated as remote if it starts with 'remote://'.",
    ),
    env_vars: List[str] = typer.Option(
        [], "-e", "--env-var",
        metavar="VAR=VALUE",
        help="Environment variable to be exported in the environment where the job script will be submitted (format `VAR=VALUE`).",
        callback=validate_env_var_format
    ),
    account: Optional[str] = typer.Option(
        None,
        help="The account to use for the operation. If not specified, the default account will be used.",
    ),
    partition: Optional[str] = typer.Option(
        None,
        help="The partition to use for the job. If not specified, the default partition will be used.",
    ),
    reservation: Optional[str] = typer.Option(
        None,
        help="The reservation to use for the job. If not specified, no reservation will be used.",
    ),
    name: Optional[str] = typer.Option(
        None, help="The name of the job."
    ),
    standard_input: Optional[str] = typer.Option(
        None, help="Path of the file to use as standard input of the job."
    ),
    standard_output: Optional[str] = typer.Option(
        None, help="Path of the file for the standard output of the job."
    ),
    standard_error: Optional[str] = typer.Option(
        None, help="Path of the file for the standard error of the job."
    ),
    constraints: Optional[str] = typer.Option(
        None, help="Node constraints (e.g. features) for the job."
    ),
    nodes: Optional[int] = typer.Option(
        None, min=1, help="Number of nodes (API version >=2.6.2)."
    ),
    tasks_per_node: Optional[int] = typer.Option(
        None, min=1,
        help="Number of tasks per node (API version >=2.6.2). On PBS it requires `--nodes`.",
    ),
    cpus_per_task: Optional[int] = typer.Option(
        None, min=1,
        help="Number of CPUs per task (API version >=2.6.2). On PBS it requires `--nodes`.",
    ),
    memory_per_node: Optional[int] = typer.Option(
        None, min=1, metavar="MiB",
        help="Memory per node in MiB (API version >=2.6.2). On PBS it requires `--nodes`.",
    ),
    time_limit: Optional[int] = typer.Option(
        None, min=1, metavar="MINUTES",
        help="Wall time limit of the job in minutes (API version >=2.6.2).",
    ),
):
    """Submit a batch script to the workload manager of the target system."""

    def is_remote_script(p: str) -> bool:
        return p.startswith("remote://")

    envvars = {var.split("=", 1)[0]: var.split("=", 1)[1] for var in env_vars}

    job_options: dict = dict(
        system_name=system,
        working_dir=working_dir,
        env_vars=envvars,
        account=account,
        partition=partition,
        reservation=reservation,
        name=name,
        standard_input=standard_input,
        standard_output=standard_output,
        standard_error=standard_error,
        constraints=constraints,
        nodes=nodes,
        tasks_per_node=tasks_per_node,
        cpus_per_task=cpus_per_task,
        memory_per_node=memory_per_node,
        time_limit=time_limit,
    )
    if is_remote_script(job_script):
        job_options["script_remote_path"] = job_script.split("://", 1)[1]
    else:
        job_options["script_local_path"] = job_script

    try:
        result = asyncio.run(client.submit(**job_options))

        json_out(result)
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Compute commands")
def job_info(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    jobid: Optional[str] = typer.Argument(
         None, help="Job ID to display."
    ),
    allusers: bool = typer.Option(
        False, "--all-users", help="Retrieve information about all users' jobs."
    ),
    account: Optional[str] = typer.Option(
        None,
        help=("An account to filter the jobs by. It will only be taken into "
              "account when you are not specifying a jobid."),
    ),
    name: Optional[str] = typer.Option(
        None,
        help=("A job name to filter the jobs by. It will only be taken into "
              "account when you are not specifying a jobid."),
    ),
    time_window: Optional[str] = typer.Option(
        None,
        help=("How far back to look for historical (completed, failed, "
              "cancelled...) jobs. Accepted values: 1h, 8h, 24h, 3d, 7d. "
              "It will only be taken into account when "
              "you are not specifying a jobid."),
    ),
):
    """Retrieve information about submitted jobs.
    """
    try:
        result = asyncio.run(
            client.job_info(system, jobid, allusers, account, name, time_window)
        )
        json_out(result)
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Compute commands")
def wait_for_job(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    jobid: str = typer.Argument(
        ..., help="Job id of the job to wait for."
    ),
):
    """Wait for a job to complete. It will return the job information when the job is completed.
    """
    try:
        result = asyncio.run(client.wait_for_job(system, jobid))
        json_out(result)
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Compute commands")
def job_metadata(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    job: str = typer.Argument(
        ..., help="Job id."
    ),
):
    """Retrieve metadata for a current job.
    """
    try:
        result = asyncio.run(client.job_metadata(system, job))
        json_out(result)
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Compute commands")
def cancel(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    job: str = typer.Argument(..., help="The ID of the job that will be cancelled."),
):
    """Cancel job"""
    try:
        asyncio.run(client.cancel_job(system, job))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


@app.command(rich_help_panel="Compute commands")
def attach_to_job(
    system: str = typer.Option(
        ..., "-s", "--system", help="The name of the system.", envvar="FIRECREST_SYSTEM"
    ),
    job: str = typer.Argument(..., help="The ID of the job that will be cancelled."),
    command: str = typer.Argument(..., help="The command that will be executed in the context of the job."),
):
    """Attach a process to a job."""
    try:
        asyncio.run(client.attach_to_job(system, job, command))
    except Exception as e:
        examine_exeption(e)
        raise typer.Exit(code=1)


def _ensure_event_loop():
    # Make sure there's a current loop in the main thread.
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        # No running loop -> create and set one
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)


@app.callback()
def main(
    config: Optional[str] = typer.Option(
        None,
        envvar="FIRECREST_CONFIG",
        callback=config_callback,
        is_eager=True,
    ),
    version: Optional[bool] = typer.Option(
        None,
        "--version",
        callback=version_callback,
        is_eager=True,
        help="Show the application's version and exit.",
    ),
    firecrest_url: str = typer.Option(
        ..., help="FirecREST URL.", envvar="FIRECREST_URL"
    ),
    client_id: Optional[str] = typer.Option(
        None, help="Registered client ID.", envvar="FIRECREST_CLIENT_ID"
    ),
    client_secret: Optional[str] = typer.Option(
        None, help="Secret for the client.", envvar="FIRECREST_CLIENT_SECRET"
    ),
    token_url: Optional[str] = typer.Option(
        None,
        help="URL of the token request in the authorization server (e.g. https://auth.com/auth/.../openid-connect/token).",
        envvar="AUTH_TOKEN_URL",
    ),
    client_auth_method: str = typer.Option(
        "client_secret_post",
        help="Client credentials mode only. Client authentication method used to send the "
        "credentials to the token endpoint: 'client_secret_post' (default, credentials in the "
        "request body) or 'client_secret_basic' (credentials via HTTP Basic auth).",
        envvar="FIRECREST_CLIENT_AUTH_METHOD",
    ),
    token_command: Optional[str] = typer.Option(
        None,
        help="Shell command whose stdout is used as the bearer token. Mutually exclusive with --client-id/--client-secret/--token-url.",
        envvar="FIRECREST_TOKEN_COMMAND",
    ),
    api_key: Optional[str] = typer.Option(
        None,
        help="API key (e.g. for a service account). Sent in the header given by --api-key-header. Mutually exclusive with the other authentication modes.",
        envvar="FIRECREST_API_KEY",
    ),
    api_key_header: str = typer.Option(
        "X-API-Key",
        help="API key mode only. Name of the header carrying the API key.",
        envvar="FIRECREST_API_KEY_HEADER",
    ),
    api_version: str = typer.Option(
        None,
        help="Set the version of the api of firecrest. By default it will be assumed that you are using version 1.13.1 or "
        "compatible. The version is parsed by the `packaging` library.",
        envvar="FIRECREST_API_VERSION",
    ),
    verbose: Optional[bool] = typer.Option(
        None, "-v", "--verbose", help="Enable verbose mode."
    ),
    timeout: Optional[float] = typer.Option(
        None,
        help="How many seconds to wait for the FirecREST server to send data before giving up.",
    ),
    auth_timeout: Optional[float] = typer.Option(
        None,
        help="How many seconds to wait for the authorization server to send data before giving up.",
    ),
    debug: Optional[bool] = typer.Option(None, help="Enable debug mode."),
):
    """
    CLI for FirecREST

    Authentication — choose one mode:

    \b
    Client credentials (default):
      Set FIRECREST_CLIENT_ID, FIRECREST_CLIENT_SECRET, and AUTH_TOKEN_URL
      (or pass --client-id, --client-secret, --token-url).
      By default the credentials are sent in the request body
      (client_secret_post). Pass --client-auth-method client_secret_basic
      to send them via HTTP Basic auth instead.

    \b
    Token command:
      Set FIRECREST_TOKEN_COMMAND to a shell command whose stdout is the
      bearer token (or pass --token-command). The command is re-run on
      each request, so token refresh is handled automatically.
      Example: --token-command "my-org-cli auth token"

    \b
    API key (e.g. service accounts):
      Set FIRECREST_API_KEY (or pass --api-key). The key is sent in the
      X-API-Key header; override the header name with
      FIRECREST_API_KEY_HEADER / --api-key-header.
    """
    _ensure_event_loop()

    global client

    using_token_command = token_command is not None
    using_client_creds = any([client_id, client_secret, token_url])
    using_api_key = api_key is not None

    if sum([using_token_command, using_client_creds, using_api_key]) > 1:
        raise typer.BadParameter(
            "--token-command, --api-key, and --client-id/--client-secret/--token-url "
            "are mutually exclusive"
        )

    auth_obj: Union[fc.TokenCommandAuth, fc.ClientCredentialsAuth, fc.ApiKeyAuth]
    if using_api_key:
        assert api_key is not None
        auth_obj = fc.ApiKeyAuth(api_key, header_name=api_key_header)
    elif using_token_command:
        assert token_command is not None
        auth_obj = fc.TokenCommandAuth(token_command)
    elif using_client_creds:
        missing = [
            name for name, val in [
                ("--client-id", client_id),
                ("--client-secret", client_secret),
                ("--token-url", token_url),
            ] if val is None
        ]
        if missing:
            raise typer.BadParameter(
                f"Client credentials mode requires all of: --client-id, --client-secret, --token-url. "
                f"Missing: {', '.join(missing)}"
            )
        assert client_id is not None and client_secret is not None and token_url is not None
        cc_auth = fc.ClientCredentialsAuth(
            client_id,
            client_secret,
            token_url,
            client_auth_method=client_auth_method,
        )
        cc_auth.timeout = auth_timeout
        auth_obj = cc_auth
    else:
        raise typer.BadParameter(
            "No authentication method provided. Use --api-key, --token-command, "
            "or supply --client-id, --client-secret, and --token-url."
        )

    client = fc.v2.AsyncFirecrest(firecrest_url=firecrest_url, authorization=auth_obj)
    client.timeout = timeout
    if api_version:
        client.set_api_version(api_version)

    if debug:
        logging.basicConfig(
            level=logging.DEBUG,
            format="%(message)s",
            handlers=[RichHandler(console=console)],
        )
    elif verbose:
        logging.basicConfig(
            level=logging.INFO,
            format="%(message)s",
            handlers=[RichHandler(console=console)],
        )
    else:
        logging.basicConfig(
            level=logging.WARNING,
            format="%(message)s",
            handlers=[RichHandler(console=console)],
        )


typer_click_object = typer.main.get_command(app)
