"""Generic utilities."""

import os
import secrets
import string
import urllib.parse
from typing import Any, Callable, Optional, TypeVar, Union, cast

from sqlalchemy.engine import URL

F = TypeVar("F", bound=Callable[..., Any])


def object_exists(f: F) -> Union[bool, F]:
    """Require object to exist, return False otherwise."""

    def wrapper(self: Any, *args: tuple, **kwargs: dict) -> Union[bool, F]:
        if not self.exists:
            return False

        return f(self, *args, **kwargs)

    return cast(F, wrapper)


def object_not_exists(f: F) -> Union[bool, F]:
    """Require object to not exist, return False otherwise."""

    def wrapper(self: Any, *args: tuple, **kwargs: dict) -> Union[bool, F]:
        if self.exists:
            return False

        return f(self, *args, **kwargs)

    return cast(F, wrapper)


def get_host_is_socket(host: str) -> bool:
    """Check if host is socket."""
    return os.path.sep in host


def _generate_mariadb_dsn(
    *,
    username: str,
    host: str,
    password: Optional[str] = None,
    database_name: Optional[str] = None,
) -> str:
    """Generate MariaDB DSN.

    Uses SQLAlchemy's ``URL.create`` so every component is URL-encoded correctly.
    Encoding by hand is error-prone: e.g. an '@' in the password would otherwise
    be parsed as the userinfo/host separator, corrupting the host.
    """
    tcp_host: Optional[str] = None
    port: Optional[int] = None
    query: dict[str, str] = {}

    if get_host_is_socket(host):
        query["unix_socket"] = host
    else:
        split = urllib.parse.urlsplit("//" + host)
        tcp_host = split.hostname
        port = split.port

    return URL.create(
        "mysql+pymysql",
        username=username,
        password=password,
        host=tcp_host,
        port=port,
        database=database_name,
        query=query,
    ).render_as_string(hide_password=False)


def generate_random_string() -> str:
    """Generate random string."""
    length = 8

    return "".join(secrets.choice(string.ascii_lowercase) for _ in range(length))
