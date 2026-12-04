import pytest
from fastapi.testclient import TestClient

from shardx.api.routes import create_app


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    # starting processes is slow, so all tests share one server
    with TestClient(create_app(tmp_path_factory.mktemp("api"))) as client:
        body = {"name": "main", "shards": 2, "replicas": False}
        assert client.post("/indexes", json=body).status_code == 201
        yield client


def test_documents(client):
    url = "/indexes/main/documents/1"
    body = {"text": "hello world", "metadata": {"lang": "en"}}
    assert client.put(url, json=body).status_code == 200
    assert client.get(url).json() == {"id": "1", **body}
    assert client.put(url, json={"text": "changed"}).status_code == 200
    assert client.get(url).json()["text"] == "changed"
    assert client.delete(url).json()["deleted"] is True
    assert client.delete(url).json()["deleted"] is False
    assert client.get(url).status_code == 404


def test_strange_document_ids(client):
    for doc_id in ["a%2Fb", "%3Fx%3D1", "%C3%A9%20%23"]:
        url = f"/indexes/main/documents/{doc_id}"
        assert client.put(url, json={"text": "strange"}).status_code == 200
        assert client.get(url).json()["text"] == "strange"
        assert client.delete(url).json()["deleted"] is True


def test_search(client):
    docs = [{"id": f"s{i}", "text": f"fruit apple{i}"} for i in range(5)]
    response = client.post("/indexes/main/documents", json={"documents": docs})
    assert response.json() == {"indexed": 5}

    data = client.post(
        "/indexes/main/search", json={"query": "fruit NOT apple3"}).json()
    assert {r["doc_id"] for r in data["results"]} == {"s0", "s1", "s2", "s4"}
    assert not data["partial"] and not data["cached"]
    assert data["took_ms"] > 0
    assert client.post("/indexes/main/search", json={
        "query": "fruit NOT apple3"}).json()["cached"]
    data = client.post(
        "/indexes/main/search", json={"query": "fruit", "k": 2}).json()
    assert len(data["results"]) == 2


@pytest.mark.parametrize("body, status", [
    ({"query": "(a"}, 400),
    ({"query": "a", "k": 0}, 422),
    ({"query": "a", "k": 100000}, 422),
    ({}, 422),
])
def test_bad_searches(client, body, status):
    response = client.post("/indexes/main/search", json=body)
    assert response.status_code == status


@pytest.mark.parametrize("name", ["", "..", "../x", "a/b", "UPPER", "a" * 51])
def test_bad_index_names(client, name):
    assert client.post("/indexes", json={"name": name}).status_code == 400


def test_other_errors(client):
    assert client.post("/indexes", json={"name": "main"}).status_code == 400
    body = {"name": "x", "shards": 0}
    assert client.post("/indexes", json=body).status_code == 422
    assert client.get("/indexes/nope/stats").status_code == 404
    assert client.post(
        "/indexes/nope/search", json={"query": "a"}).status_code == 404
    url = "/indexes/main/documents/%20"
    assert client.put(url, json={"text": "x"}).status_code == 400
    assert client.put(url, json={"text": 5}).status_code == 422


def test_information(client):
    client.put("/indexes/main/documents/info", json={"text": "one two"})
    assert client.get("/health").json()["status"] == "ok"
    assert client.get("/indexes").json() == {"indexes": ["main"]}
    stats = client.get("/indexes/main/stats").json()
    assert stats["doc_count"] >= 1
    assert list(stats["shards"]) == ["0", "1"]
    assert client.post("/indexes/main/commit").json() == {"saved": True}
    assert client.get("/metrics").json()["requests"]["index"]["count"] >= 1
    assert "ShardX" in client.get("/").text


def test_restart_and_failover(tmp_path):
    with TestClient(create_app(tmp_path)) as client:
        body = {"name": "books", "shards": 1}
        assert client.post("/indexes", json=body).status_code == 201
        client.put("/indexes/books/documents/1", json={"text": "cat"})
        response = client.post("/indexes/books/shards/0/promote")
        assert response.status_code == 200, response.text
        nodes = client.get("/indexes/books/shards").json()["shards"]
        assert [node["role"] for node in nodes] == ["replica", "primary"]
        assert all(node["running"] for node in nodes)
        response = client.put(
            "/indexes/books/documents/2", json={"text": "cat"})
        assert response.status_code == 200, response.text
        assert client.post("/indexes/books/repair").json() == {"started": []}
        assert client.post(
            "/indexes/books/shards/5/promote").status_code == 400

    # a broken index must not stop the others from opening
    (tmp_path / "index-bad").mkdir()
    (tmp_path / "index-bad" / "cluster.json").write_text("broken")
    with TestClient(create_app(tmp_path)) as client:
        data = client.post(
            "/indexes/books/search", json={"query": "cat"}).json()
        assert [r["doc_id"] for r in data["results"]] == ["1", "2"]
        assert client.get("/health").json()["status"] == "degraded"
        assert client.get("/indexes/bad/stats").status_code == 503


def test_failed_create_leaves_nothing(tmp_path, monkeypatch):
    def fail(self):
        raise RuntimeError("no processes today")

    monkeypatch.setattr(
        "shardx.api.manager.LocalCluster.start", fail)
    with TestClient(create_app(tmp_path),
                    raise_server_exceptions=False) as client:
        response = client.post("/indexes", json={"name": "a"})
        assert response.status_code == 500
        assert list(tmp_path.iterdir()) == []
