from pytest_mock import MockerFixture

from cyberfusion.DatabaseSupport.reports import InnodbReportGenerator


def test_InnodbReportGenerator_get_databases_innodb_data_lengths_tables_sorted_by_total_length_bytes(
    mocker: MockerFixture,
) -> None:
    mocker.patch(
        "cyberfusion.DatabaseSupport.reports.Query",
        return_value=mocker.Mock(
            result=[
                ("example_database", "small_table", 100, 50),
                ("example_database", "large_table", 1000, 500),
                ("example_database", "medium_table", 300, 200),
            ]
        ),
    )

    databases_innodb_data_lengths = InnodbReportGenerator(
        mocker.MagicMock()
    ).get_databases_innodb_data_lengths()

    assert len(databases_innodb_data_lengths) == 1

    database_innodb_data_lengths = databases_innodb_data_lengths[0]

    assert database_innodb_data_lengths.total_length_bytes == 2150

    assert [
        (table_data_lengths.name, table_data_lengths.total_length_bytes)
        for table_data_lengths in database_innodb_data_lengths.tables_data_lengths
    ] == [("large_table", 1500), ("medium_table", 500), ("small_table", 150)]
