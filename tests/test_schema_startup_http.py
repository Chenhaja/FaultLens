"""Migrated test deployments must pass the API's schema-version gate."""
from test_conversation_http import Harness, app


def test_migrated_schema_starts_api_without_model_calls(app: Harness) -> None:
    """Exercise migrations, pool startup, and an authenticated HTTP request."""
    app.start()
    response = app.client.get('/api/conversations')
    assert response.status_code == 200
    assert app.calls == []
