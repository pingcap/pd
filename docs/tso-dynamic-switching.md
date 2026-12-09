# Automatic TSO provider switching

API-mode PD can provide the default keyspace group's TSO when no independent
TSO server is registered. Enable the existing configuration option:

```toml
[micro-service]
enable-tso-dynamic-switching = true
```

The API-mode PD leader and independent TSO replicas use the same default-group
primary election key. The embedded allocator participates only while its PD
leadership is live, dynamic switching is enabled, and no independent TSO server
is registered. A new primary initializes above the existing persisted timestamp
window before serving. Window writes compare the exact election value and lease
ID, so an old write cannot cross a replacement term with the same participant.

Starting an independent TSO deployment makes embedded PD withdraw and resign
its primary. After that deployment stops, PD can acquire the primary again.
Losing a registry entry alone cannot authorize simultaneous issuers: a live
independent primary still holds the shared election key. Crashes recover through
normal lease expiration and primary election, without a separate handoff state
machine or recovery operation. Embedded election also runs before RaftCluster
bootstrap, so its availability does not depend on the service-check job.

There is no manual provider-selection API or persistent handoff record. Setting
dynamic switching to false retains fixed independent TSO mode. Regular PD keeps
its original allocator and PD leader election.

Clients use existing service discovery, mode refresh and reconnection. Old
independent-service streams can fail when PD takes over; there is no new
cross-provider queue or guarantee of uninterrupted requests. Lease expiration,
primary initialization and client refresh determine interruption duration.

Upgrade all PD members before enabling dynamic switching. An older PD binary
does not acquire the shared TSO primary lease. Automatic mode has no mixed-version
activation barrier or supported downgrade protocol. The embedded fallback serves
the default group; non-default groups must be merged before returning their
workloads to embedded PD.
