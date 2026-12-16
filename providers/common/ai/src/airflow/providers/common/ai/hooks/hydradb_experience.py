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
"""Opt-in HydraDB v2 retrieval and approved experience persistence."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal

from airflow.providers.common.ai.utils.masking import mask_secrets
from airflow.providers.common.compat.sdk import BaseHook

if TYPE_CHECKING:
    from collections.abc import Iterator

    from hydra_db import HydraDB


class HydraDBExperienceHook(BaseHook):
    """Store reviewed learning evidence and retrieve graph-enriched context."""

    def __init__(self, conn_id: str, database: str, collection: str) -> None:
        super().__init__()
        if not database.strip() or not collection.strip():
            raise ValueError("Explicit database and collection are required.")
        self.conn_id = conn_id
        self.database = database
        self.collection = collection

    @contextmanager
    def _client(self) -> Iterator[HydraDB]:
        # Optional SDK; importing this module does not require it.
        import httpx
        from hydra_db import HydraDB

        connection = self.get_connection(self.conn_id)
        if not connection.password:
            raise ValueError("HydraDB connection password must contain an API token.")
        with httpx.Client(timeout=30, follow_redirects=False) as http:
            yield HydraDB(
                token=connection.password,
                api_version="2",
                timeout=30,
                follow_redirects=False,
                httpx_client=http,
            )

    def store_reviewed_experience(
        self,
        *,
        event_id: str,
        kind: Literal["semantic", "episodic", "procedural"],
        text: str,
        source: str,
        approved: bool,
    ) -> dict[str, Any]:
        """Upsert immutable reviewed evidence using a content-derived source ID."""
        if approved is not True:
            raise ValueError("Only reviewed experiences may be persisted.")
        if kind not in ("semantic", "episodic", "procedural"):
            raise ValueError("Unknown experience kind.")
        if not all(value.strip() for value in (event_id, source, text)):
            raise ValueError("Experience ID, source and text are required.")
        document = mask_secrets(
            {"event_id": event_id, "kind": kind, "source": source, "text": text}
        )
        payload = json.dumps(document, sort_keys=True, ensure_ascii=False)
        if len(payload.encode()) > 64_000:
            raise ValueError("Experience is too large.")
        digest = hashlib.sha256(
            json.dumps([self.database, self.collection, payload]).encode()
        ).hexdigest()
        metadata = [{
            "id": digest,
            "additional_metadata": {
                "kind": kind,
                "event_id": document["event_id"],
                "source": document["source"],
                "reviewed": True,
            },
        }]
        # Use the documented document-ID upsert contract; do not assume
        # that memory-text ingestion accepts the same ID semantics.
        with self._client() as client:
            response = client.context.ingest(
                database=self.database,
                collection=self.collection,
                type="knowledge",
                documents=[(f"{digest}.txt", payload.encode())],
                document_metadata=json.dumps(metadata),
                upsert="true",
                request_options={"timeout_in_seconds": 30, "max_retries": 0},
            )
        return {"source_id": digest, "ingestion": mask_secrets(response.data.model_dump(mode="json"))}

    def retrieve_context(
        self, query: str, *, limit: int = 5, kind: Literal["semantic", "episodic", "procedural"] | None = None
    ) -> dict[str, Any]:
        """Retrieve graph-enriched, reviewed knowledge in this collection only."""
        if not query.strip() or not 1 <= limit <= 20:
            raise ValueError("Provide a query and a limit from 1 to 20.")
        if kind is not None and kind not in ("semantic", "episodic", "procedural"):
            raise ValueError("Unknown experience kind.")
        metadata: dict[str, Any] = {"reviewed": True}
        if kind is not None:
            metadata["kind"] = kind
        with self._client() as client:
            response = client.query(
                database=self.database,
                collections=[self.collection],
                type="knowledge",
                query=mask_secrets(query),
                query_by="hybrid",
                graph_context=True,
                max_results=limit,
                num_related_chunks=2,
                metadata_filters={"additional_metadata": metadata},
                request_options={"timeout_in_seconds": 30, "max_retries": 0},
            )
        result = mask_secrets(response.data.model_dump(mode="json"))
        if len(json.dumps(result, ensure_ascii=False).encode()) > 64_000:
            raise ValueError("Retrieved context exceeds the configured size; narrow the query.")
        return result
