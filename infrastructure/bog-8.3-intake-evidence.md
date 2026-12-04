# Bog 8.3 managed intake evidence

Run inside the pinned verifier image on each provisioned host. Use the Bog
checkout's `journeys/o1/run.sh` with the managed repository, branch and full
candidate SHA. Set `BOG_VERIFIER_IMAGE_DIGEST` to the verifier image's resolved
digest, or pass the same value as the managed `bog83_image_digest` parameter.
Set `GOMAXPROCS` to the processor count of the qualification profile to make
the Go process setting explicit, or pass the managed `bog83_gomaxprocs`
parameter. The report records an unset count as unknown
and records CPU affinity and visible cgroup counters independently.

```sh
SLIPWAY_PARAM_JOURNEYS=bog/8.3/O1/J1 \
  ./journeys/o1/run.sh

SLIPWAY_PARAM_JOURNEYS=bog/8.3/O1/J3 \
  SLIPWAY_PARAM_BOG83_HOST=bog-linux-01 \
  SLIPWAY_PARAM_BOG83_WORKDIR=/bog-workload \
  ./journeys/o1/run.sh

SLIPWAY_PARAM_JOURNEYS=bog/8.3/O1/J3 \
  SLIPWAY_PARAM_BOG83_HOST=gcp-us-central1 \
  SLIPWAY_PARAM_BOG83_WORKDIR="${BOG83_GCP_LOCAL_SSD_MOUNT:?set the Local SSD mount}" \
  ./journeys/o1/run.sh
```

Keep the `BOG_RESULT` line or its `result.json` artifact for each invocation.
J1 runs the frozen 32-writer replay against the bundled clean Bog v8.2.0 and
VictoriaLogs 1.55.0. A v8.2.0 HTTP refusal yields `comparator-blocked` with
both v8.2 denominators missing. The response `503 busy\n` locates the refusal
at admission, where the slot and byte guards share a response. Candidate
refusals yield rejection. The receipt count includes successful in-flight
requests that finish while the writer pool shuts down.

Report the J3 ext4 and GCP results separately. Each result contains the
candidate, VictoriaLogs and SQLite rates and complete batch receipt counts.
A phase that did not run has null measurements. The local ext4 qualification
requires the absolute 2.2M rows/s floor in addition to frozen parity. An
overlay result carries `qualification=unqualified-filesystem`.

## Retained managed evidence

For candidate `bcfdb44ccc4f8cda5b5fedeb431e4ab3fcf69863`, WorkflowRun
`f051a08a-bf85-4df1-adf3-5921c221dd76` retained the image digest
`sha256:16a0b18956be99108021e608e67c7449c37c8a78b311c28351bd2d5179bd46bf`
and a terminal rejection for J2 with J1 unable to run. The verifier Job and
pod logs had expired. WorkflowRun `5da37150-edad-4d79-93f4-b5b96786c8bb`
retained a J1 HTTP 503 `busy\n` without responder evidence.

For candidate `9f4f5d04af6626cf4f99edbd354e7be3a4d34fad`, retained pod
logs from WorkflowRun `4b4e2d64-7c0b-491a-b51b-d4983ca918ba` with the first
image digest identify the clean v8.2.0 comparator revision
`aec6c294dcf4f4ade473842e3984bd848f25a26d` and binary digest
`3a502154b2793282cda3a4ea1a2c65bcfa4e3eaf5435bed328732c26163d68dc`.
It returned HTTP 503 `busy\n` on J1 batch index 0 with Content-Length
128301 and 17 complete receipts out of 2048. J1 was comparator-blocked and
both v8.2 denominators were missing. That run predates the host and fixture
evidence and retained no qualifying J3 rate and receipt breakdown.

For candidate `7124587b6d45c505f60f9daf043c81da8b4eafc0`, WorkflowRun
`fa0387f8-61c0-468b-a2c5-93083c493d4d` retained the
[Job log](evidence/bog-8.3-o1-7124587b/job.log). The
[J1 result](evidence/bog-8.3-o1-7124587b/result.json) extracts the J1 suite from
that log's `BOG_RESULT` and joins it to the verifier image digest recorded by
the WorkflowRun and pod.

The clean pinned v8.2.0 comparator returned HTTP 503 with body `busy\n` on
zero-based batch index 2, a 128,772-byte POST to `/ingest`. It completed 16 of
2,048 batch receipts. VictoriaLogs completed 2,048 of 2,048 and candidate
intake never started. J1 was comparator-blocked with both the v8.2 intake rate
and allocated-byte denominator unavailable. This response identifies the
admission stage, where the handler-slot and byte-reservation guards return
the same response. J2 independently rejected at 29.862 ms recent-query p95
against the 1 ms limit, so the overall run exited 1. Mixed rejection summaries
now put J1's diagnostic first so it reaches the conductor's stored
diagnostic. The complete suite records remain in `BOG_RESULT`.
