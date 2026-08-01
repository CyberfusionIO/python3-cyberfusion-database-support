from sqlalchemy.engine import make_url

from cyberfusion.DatabaseSupport.utilities import (
    _generate_mariadb_dsn,
    generate_random_string,
    get_host_is_socket,
)


def test_generate_mariadb_dsn_tcp_without_database_name() -> None:
    USERNAME = "root"
    HOST = "localhost"
    PASSWORD = generate_random_string()

    url = make_url(
        _generate_mariadb_dsn(
            username=USERNAME,
            host=HOST,
            password=PASSWORD,
            database_name=None,
        )
    )

    assert url.drivername == "mysql+pymysql"
    assert url.username == USERNAME
    assert url.password == PASSWORD
    assert url.host == HOST
    assert url.database is None


def test_generate_mariadb_dsn_socket_without_database_name() -> None:
    USERNAME = "root"
    HOST = "/run/mysqld/mysqld.sock"
    PASSWORD = generate_random_string()

    url = make_url(
        _generate_mariadb_dsn(
            username=USERNAME,
            host=HOST,
            password=PASSWORD,
            database_name=None,
        )
    )

    assert url.drivername == "mysql+pymysql"
    assert url.username == USERNAME
    assert url.password == PASSWORD
    assert url.host is None
    assert url.database is None
    assert url.query["unix_socket"] == HOST


def test_generate_mariadb_dsn_tcp_with_database_name() -> None:
    USERNAME = "root"
    HOST = "localhost"
    PASSWORD = generate_random_string()
    DATABASE_NAME = generate_random_string()

    url = make_url(
        _generate_mariadb_dsn(
            username=USERNAME,
            host=HOST,
            password=PASSWORD,
            database_name=DATABASE_NAME,
        )
    )

    assert url.drivername == "mysql+pymysql"
    assert url.username == USERNAME
    assert url.password == PASSWORD
    assert url.host == HOST
    assert url.database == DATABASE_NAME


def test_generate_mariadb_dsn_socket_with_database_name() -> None:
    USERNAME = "root"
    HOST = "/run/mysqld/mysqld.sock"
    PASSWORD = generate_random_string()
    DATABASE_NAME = generate_random_string()

    url = make_url(
        _generate_mariadb_dsn(
            username=USERNAME,
            host=HOST,
            password=PASSWORD,
            database_name=DATABASE_NAME,
        )
    )

    assert url.drivername == "mysql+pymysql"
    assert url.username == USERNAME
    assert url.password == PASSWORD
    assert url.host is None
    assert url.database == DATABASE_NAME
    assert url.query["unix_socket"] == HOST


def test_generate_mariadb_dsn_encodes_special_characters_in_userinfo() -> None:
    USERNAME = "user@name"
    HOST = "localhost"
    PASSWORD = "Ty@WCXhenuLF8yI4~KGpj41C"
    DATABASE_NAME = "db"

    url = make_url(
        _generate_mariadb_dsn(
            username=USERNAME,
            host=HOST,
            password=PASSWORD,
            database_name=DATABASE_NAME,
        )
    )

    # The '@' in username and password must not be mistaken for the
    # userinfo/host separator
    assert url.username == USERNAME
    assert url.password == PASSWORD
    assert url.host == HOST
    assert url.database == DATABASE_NAME


def test_get_host_is_socket_true() -> None:
    assert get_host_is_socket("/run/mysqld/mysqld.sock")


def test_get_host_is_socket_false() -> None:
    assert not get_host_is_socket("localhost")
