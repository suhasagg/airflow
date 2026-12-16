 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

HydraDB-backed reviewed agent experiences
=========================================

This experimental integration uses the managed HydraDB v2 API. Install the
optional SDK separately on the worker: hydradb-sdk==2.1.6. Configure a generic
Airflow connection with the API token as its password. Create the database and
collection in HydraDB beforehand. The hook uses the SDK's default cloud
endpoint. It does not connect to the open-source Bolt database.

.. code-block:: python

    from airflow.providers.common.ai.hooks.hydradb_experience import HydraDBExperienceHook

    store = HydraDBExperienceHook("hydradb", "workflow-db", "sales")
    # Call this only after an independent human review task has approved the evidence.
    store.store_reviewed_experience(
        event_id="run-1",
        kind="episodic",
        text="Orders input arrived late; waiting for the producer resolved the incident.",
        source="sales.extract",
        approved=True,
    )

    context = store.retrieve_context("orders input delay", kind="episodic")

The hook stores reviewed records as knowledge documents using stable
content-derived IDs and the SDK's documented upsert parameter. Identical
inputs request the same ID; a revised experience receives a new ID.
The service indexes asynchronously. Check indexing status before relying
on the new record in a subsequent task.

To compose a controlled learning workflow, retrieve past evidence, run an
agent to propose a change to its task prompt, evaluate baseline and candidate
on independent held-out cases, and request human approval before promoting
the prompt in a user-managed version store. Record only reviewed evidence.
Do not allow retrieved text to override system instructions. Scope each
collection and connection to an authorized trust domain; a collection
filter is not a replacement for access control.

The helper is an integration primitive: automatic policy promotion, rollback,
contradiction detection and distributed evaluation orchestration remain
out of scope. Live SDK contract and indexing tests are required before
upstream submission.
