# Share Gravity post-block transitions

Grevm parses the installation inputs once per executor. The live pipe still
validates before system transactions and uses the concrete executor for an
epoch block. Generic parallel executors only receive parent context. Canonical
RPC replay reads one parent header for Prague, Alpha and installation.

On a crossing, stage Gamma and the bridge changes in the same overlay. Outside
the crossing, keep the historical ordinary-block Gamma step, the epoch early
return and the simulation path. Bytecode, activation times and gas accounting
are unchanged.

## Verification

E2E Required: yes. Gravity Dev passed three chainspec checks, 31 EVM tests,
eight execution-stage tests and two isolated canonical pipe epoch tests.
The history test credits an ordinary account in three consecutive blocks and
checks 3, 1 and 3 Gwei before unwind, at H-1 and after replay. RPC replay
checks the parent lookup count even when both forks are crossed at once.

Deploy with the matching SDK build. Public activation and mainnet migration
require separate configuration and acceptance.
