def test_runner_import():
    import shopify_etl_runner.runner as runner  # noqa: WPS433 (runtime import for smoke test)

    assert isinstance(runner.DEFAULT_SEQUENCE, list)
    assert runner.DEFAULT_SEQUENCE, "DEFAULT_SEQUENCE should not be empty"


def test_create_date_kwargs():
    from shopify_etl_runner.runner import create_date_kwargs

    assert create_date_kwargs() == {}
    assert create_date_kwargs(start_date="2024-01-01") == {"start_date": "2024-01-01"}
    assert create_date_kwargs(end_date="2024-01-02") == {"end_date": "2024-01-02"}
    assert create_date_kwargs("2024-01-01", "2024-01-02") == {
        "start_date": "2024-01-01",
        "end_date": "2024-01-02",
    }
