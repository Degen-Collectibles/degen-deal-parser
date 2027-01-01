"""The staff domain associates only with the production Ops app, without a login."""

from fastapi.testclient import TestClient


def test_credential_association_is_public_and_limited_to_ops(monkeypatch):
    from app import main

    def no_session_read(*args, **kwargs):
        raise AssertionError("Association must not depend on cookies or staff data")

    monkeypatch.setattr(main, "get_request_user", no_session_read)
    client = TestClient(main.app, base_url="https://ops.degencollectibles.com")
    path = "/.well-known/apple-app-site-association"
    response = client.get(path, follow_redirects=False)
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert "set-cookie" not in response.headers
    assert response.json() == {
        "webcredentials": {"apps": ["7689QG2HXQ.com.degencollectibles.ops"]}
    }
    head = client.head(path, follow_redirects=False)
    assert head.status_code == 200 and not head.content
    assert client.get("https://other.example" + path).status_code == 404
    assert client.post(path).status_code == 405
