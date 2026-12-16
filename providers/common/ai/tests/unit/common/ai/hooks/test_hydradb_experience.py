# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import json
from contextlib import contextmanager
from unittest.mock import Mock

import pytest

from airflow.providers.common.ai.hooks.hydradb_experience import HydraDBExperienceHook


@pytest.fixture
def client(monkeypatch):
    sdk = Mock()
    sdk.context.ingest.return_value.data.model_dump.return_value = {"accepted": True}
    sdk.query.return_value.data.model_dump.return_value = {"chunks": [{"text": "prior experience"}]}

    @contextmanager
    def fake_client(self):
        yield sdk

    monkeypatch.setattr(HydraDBExperienceHook, "_client", fake_client)
    return sdk


@pytest.fixture
def hook():
    return HydraDBExperienceHook("hydra", "workflow-db", "sales")


@pytest.fixture
def experience():
    return {
        "event_id": "run-1",
        "kind": "episodic",
        "text": "Orders input arrived late.",
        "source": "sales.extract",
        "approved": True,
    }


def test_stable_document_upsert(hook, client, experience):
    first = hook.store_reviewed_experience(**experience)
    second = hook.store_reviewed_experience(**experience)
    assert first == second
    assert client.context.ingest.call_count == 2
    args = client.context.ingest.call_args.kwargs
    metadata = json.loads(args["document_metadata"])[0]
    assert metadata["id"] == first["source_id"]
    assert metadata["additional_metadata"]["reviewed"] is True
    assert args["upsert"] == "true"
    assert args["database"] == "workflow-db"
    assert args["collection"] == "sales"
    assert json.loads(args["documents"][0][1])["event_id"] == "run-1"


def test_unapproved_write_rejected(hook, client, experience):
    experience["approved"] = False
    with pytest.raises(ValueError, match="reviewed"):
        hook.store_reviewed_experience(**experience)
    client.context.ingest.assert_not_called()


def test_graph_query_scoped_to_reviewed_experiences(hook, client):
    result = hook.retrieve_context("orders input", limit=3, kind="episodic")
    assert result == {"chunks": [{"text": "prior experience"}]}
    args = client.query.call_args.kwargs
    assert args["collections"] == ["sales"]
    assert args["graph_context"] is True
    assert args["max_results"] == 3
    assert args["metadata_filters"] == {
        "additional_metadata": {"reviewed": True, "kind": "episodic"}
    }


@pytest.mark.parametrize("query,limit", [("", 3), ("orders", 0), ("orders", 21)])
def test_invalid_retrieval(hook, client, query, limit):
    with pytest.raises(ValueError):
        hook.retrieve_context(query, limit=limit)
    client.query.assert_not_called()


def test_large_context_rejected(hook, client):
    client.query.return_value.data.model_dump.return_value = {"text": "x" * 65000}
    with pytest.raises(ValueError, match="exceeds"):
        hook.retrieve_context("orders")


def test_namespace_is_required():
    with pytest.raises(ValueError, match="Explicit"):
        HydraDBExperienceHook("hydra", "workflow-db", "")
