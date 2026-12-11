# SMF active-backup integration draft

This branch ports the active-backup HA changes onto `wuyodi/smf` main
`4566f9183a1cae7c23e6860c494acb52d0c9c76e`. The source is the HA-only delta
from `ki225/smf` baseline `44cfacf` through `2642706` (PRs #1–6, #8–14).
It does not merge the source repository's unrelated upstream history.

The integration includes MongoDB snapshots, ownership CAS, interrupted takeover
reconciliation, PFCP report recovery, SSET Lease election, an externally fenced
N4 VIP, a shared NRF identity, optional eager recovery and generation IEs on
session writes. Existing charging APIs stay in place. Storage/cleanup retries
run separately rather than importing the upstream charging rewrite.

## Deployment contract

- Deploy the paired UPF integration and the Final-PJ deployment draft.
- Both SMFs share a MongoDB database, SMF Set FQDN, enterprise ID and N4 VIP.
- The external controller must fence the old active before assigning the VIP,
  and publish only the ready active member in the SBI EndpointSlice.
- Snapshot schema **2** represents this target baseline. Use a dedicated
  database for this integration; schema 1 records are rejected, not migrated
  or deleted. Do not mix this build with other snapshot writers.
- Recovery is limited to eligible established IPv4 sessions on one surviving
  UPF with the same Recovery Time Stamp. Active dual connectivity, in-flight
  procedures, cross-UPF recovery and durable CHF accounting are outside scope.

The single-VM recovery/charging-journal Draft remains separate and unchanged.
No AMF/N2 relay or NRF discovery implementation is added here.

## Validation and remaining acceptance

Linux Go 1.26.2 compilation and the MongoDB-backed ownership/recovery tests
were exercised. Race tests cover context, PFCP, processor and service; the
HA retry-worker test checks both a successful retry and cancellation.

Keep this PR Draft until the final paired images pass real process-crash,
worker-failure, frozen-process, API-partition and stale-owner-return tests.
Check original context references, UE IP/UP F-SEID retention, Update/Release,
Session Reports and rejected stale-generation writes. This PR does not claim
zero interruption or provide UPF/MongoDB/controller redundancy.
