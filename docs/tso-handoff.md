# Opt-in TSO provider handoff

This implementation transfers the default keyspace group's TSO between an
API-mode PD leader and an independent TSO primary. PD keeps its startup mode and
metadata leadership. Both RPC frontends can serve or forward requests after a
transfer.

## Compatibility

Without a handoff record, existing monolithic PD, fixed independent TSO and
`enable-tso-dynamic-switching` behavior remain in use. Regular PD continues to
construct its original allocator. API-mode PD and default-group TSO allocators
install a local synchronization gate and an election comparison so activation
cannot overtake an operation that started on the legacy path.

Activation requires protocol version 1 on every PD member and every registered
TSO node. The capability check contacts each node directly, including PD
followers. A missing endpoint, an unreachable node, an unsupported version or a
non-API-mode PD member rejects activation. Upgrade all candidates before
enabling the protocol. Keep the legacy path during a mixed-version rollout.

Version 1 supports only keyspace group 0, without split or merge. Activation
checks that restriction atomically with its etcd write. Once enabled, storage
transactions reject non-default group creation and split or merge metadata.
Existing election keys, timestamp keys and their encodings, and RPC messages
remain unchanged.

The protocol record is persistent. There is no online disable or downgrade
operation in this revision. Do not delete the record, start regular-mode PD, or
admit an older PD/TSO binary after activation. An older binary cannot enforce a
protocol it does not understand; the deployment controller must prevent its
admission.

## Operations

The PD leader accepts a single desired-provider operation:

```sh
curl -X POST "$PD/pd/api/v2/ms/tso/handoff" \
  -H 'Content-Type: application/json' \
  -d '{"target":"tso"}'
```

The response is HTTP 202 with the persisted state. It acknowledges intent,
not completion. The endpoint bounds admission checks to five seconds.

For an API-mode cluster currently using embedded TSO, the request can be made
before deploying independent TSO. PD keeps serving while no target is prepared.
Once a supported TSO node has loaded group 0, the coordinator transfers service
automatically. If the cluster already uses independent TSO, activation adopts
the live primary without resetting its clock.

To return to embedded TSO:

```sh
curl -X POST "$PD/pd/api/v2/ms/tso/handoff" \
  -H 'Content-Type: application/json' \
  -d '{"target":"pd"}'
```

This also sets the desired provider to PD, so a still-running TSO process does
not immediately trigger another transfer. A later request for `tso` reverses
that preference. Repeating the same request is allowed; a competing request
during a transfer is rejected.

Read local support and progress with:

```sh
curl "$PD/pd/api/v2/ms/tso/handoff"
curl "$TSO/tso/api/v1/handoff"
```

The response contains `state.owner`, `state.desired`, `state.phase`, `epoch`
and the observed etcd revision. Planned scale-down automation should request
`pd`, wait for `phase=active` and `owner=pd`, then stop the TSO processes.
The coordinator handles intermediate stages without parameter changes.
Once activated, changing `enable-tso-dynamic-switching` is rejected; use this
operation to change the provider.

## Ordering and recovery

The coordinator first verifies target preparation and protocol observation on
all known candidates. Each node's first acknowledgement waits for operations
that entered before activation.

The durable transition is:

```text
active(source)
  -> draining(source, target)
  -> initializing(target, final source bound)
  -> active(target)
```

During draining, the source withdraws allocation permission and waits for local
allocations, administrative timestamp resets and window updates to finish. It
then acknowledges the final persisted upper bound using its exact election
value and lease ID.

The target computes its starting time above the persisted bound and reserves a
new window in one transaction guarded by the handoff revision, window revision
and captured election term. A conflicting window update requires a fresh read
and recomputation. Readiness is published only after initialization and the
local serving gate succeed.

Registration loss and discovery errors do not prove that an issuer stopped.
If the source cannot acknowledge, takeover requires positive evidence that its
lease expired, plus a full source lease TTL measured locally after observing
its loss. A new coordinator starts that local wait again. TSO primary election
continues within independent mode while registered replicas remain.

After an actual independent-service loss, PD can take over while retaining
`desired=tso`. A new prepared TSO deployment then restores independent
service automatically. Read failures never activate the legacy fallback.

## Request behavior and limits

Both TSO streaming protocols wait for an active provider and forward old
endpoints to the recorded owner. Upstream streams are reused until the owner
term changes. Each server accepts at most 1024 pending batches; each batch
waits at most three seconds, or its caller's shorter deadline. Overflow and
timeout return errors.

Those values bound local waiting, not cluster downtime. A crash, lease
expiration, etcd unavailability, client discovery or client cancellation can
outlast that budget. Existing PD streams reconnect once when the protocol is
first activated. Client service-mode refresh can also cancel outstanding
requests. This revision does not guarantee zero failed SQL or a fixed
end-to-end interruption.

Tests cover both transfer directions with persistent RPC streams, a source
allocation paused across draining, a paused target initialization, timestamp
ordering, ordinary TSO primary replacement, existing independent-service
adoption, registration loss, fault fallback and restoration. Production
interruption and client-visible failures still require workload measurements.
