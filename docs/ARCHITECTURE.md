# Event Envelope

Events should include event_id, schema_version, event_type, source time, collector time, run_id, task_id, worker_id, runtime_id, actor identity/authentication context where available, provenance, payload, artifact references/digests, previous event digest, event digest, and signature metadata where implemented.

Do not represent model-generated text as runtime-observed telemetry. Preserve clock uncertainty. Redact secrets before persistence. Corrections are new events linked to superseded events. Hashes alone do not prove authorship, factual truth, or trusted time.