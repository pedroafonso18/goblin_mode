# Goblin Mode v1 architecture guidelines

Use these guidelines when implementing or reviewing Goblin Mode v1. See the [Implementation Plan](IMPLEMENTATION_PLAN.md) for the release scope, build sequence, and acceptance checks.

## Component boundaries

Keep one Rust crate. Use these module responsibilities as the initial structure and revisit shared abstractions when the bounded memory spike provides a second fault implementation.

| Module | Responsibility |
| --- | --- |
| `cli` | Parse commands, display results, and request cancellation on Ctrl+C during an attached run. |
| `control` | Carry experiment commands and status over a permission-restricted local Unix socket. |
| `experiment` | Validate settings, own the active experiment state and deadline, and coordinate completion and cancellation. |
| `proxy` | Forward HTTP requests to the configured upstream, add the active delay before forwarding, and enforce request-level resource bounds. |

## Process and experiment lifetimes

- `proxy serve` is long-lived. It owns the upstream configuration, control socket, and experiment state. The HTTP listener defaults to loopback. In the Compose demo, clients reach it over the private Compose network without publishing the port to the host.
- `run network-latency` selects a proxy through its Unix socket. The upstream is fixed when the proxy starts. An attached run reports its experiment status and sends a cancellation request on Ctrl+C. If the CLI disappears before sending cancellation, the proxy still enforces the deadline.
- Allow one active experiment per proxy. Give each experiment an ID and a monotonic deadline. Match cancellation requests to the active ID so a stale request cannot stop a newer experiment.
- Use the same state transition to end an experiment on timeout, cancellation, or proxy shutdown. Release requests still waiting on the injected delay when the experiment ends. Forward released requests while the proxy is serving. Requests already forwarded remain subject to the normal upstream timeout.

## Safety limits

- Validate delay and duration in the proxy before activation. Have `--dry-run` report the configured upstream and effective limits without activating an experiment.
- Count requests waiting on the injected delay against the proxy's concurrency cap. Bound waits on the upstream so a stalled service cannot hold capacity indefinitely.
- Restrict access to the local control socket. Use Compose CPU and memory limits as a second layer for the proxy process.

## Verification

- Use a controllable clock for lifecycle tests. Cover expiry, explicit cancellation, rejection of overlapping starts, and cancellation with a stale ID. Verify `--dry-run` leaves experiment state untouched.
- Exercise the full HTTP path in the Compose smoke test. Compare baseline, delayed, and recovered requests through the same listener. Verify recovery after both automatic expiry and Ctrl+C, using a timing tolerance for the injected delay.
