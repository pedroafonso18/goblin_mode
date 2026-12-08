# Goblin Mode v1 implementation plan

Use this plan to sequence implementation. See [Architecture Guidelines](ARCHITECTURE_GUIDELINES.md) for component boundaries, lifecycle rules, and test strategy.

## Scope

Goblin Mode is an open-source Rust CLI for injecting temporary faults into local Docker workloads on Linux. The first fault adds a fixed delay before forwarding HTTP requests. The operator chooses the delay and duration and decides how to assess application behavior. Goblin Mode reports the experiment lifecycle.

The v1 demo uses a proxy, an HTTP target, and a client in Docker Compose. The client uses the same proxy endpoint before, during, and after the experiment. The bounded memory spike is the next milestone. Arbitrary process targeting is outside v1 scope.

## Build sequence

1. **Build the baseline proxy.** Add `goblin-mode proxy serve` with an explicit HTTP upstream and a loopback HTTP listener by default. Verify that it forwards requests and relays upstream responses with no injected delay.
2. **Add the latency experiment.** Add `goblin-mode run network-latency` with delay and duration options. Select the proxy through its local Unix socket. Apply the fixed delay before forwarding each request that enters while the experiment is active. Report activation and completion. Verify that the deadline and Ctrl+C both end the experiment while the proxy keeps serving.
3. **Enforce safety limits.** Validate the delay and duration before activation, cap concurrent requests, bound upstream waits, and reject overlapping experiments. Implement `--dry-run` to show the upstream and effective settings and limits without changing proxy state. Choose concrete limits and defaults during implementation and record them in the CLI help.
4. **Ship the Compose demo.** Run the proxy, a small HTTP service, and a demo client on a private Compose network. Set CPU and memory limits on the proxy container. Run the experiment CLI inside the proxy container so it can access the local control socket. Demonstrate baseline, added delay, and recovery through the same endpoint.
5. **Prepare the release.** Add a README quickstart, choose an open-source license, and wire formatting, linting, tests, and the Compose smoke test into CI. Document both automatic expiry and manual cancellation.

## Release acceptance

- From a fresh checkout, a contributor can start the Compose demo and send a baseline request through the proxy.
- With a configured `250ms` delay, comparable requests take roughly 250 ms longer while the experiment is active. The smoke test allows for runtime timing variation.
- Requests return to baseline through the same endpoint after the duration expires and after a separate run is interrupted with Ctrl+C.
- Out-of-bounds values and overlapping experiments are rejected before they can change request handling.
- `--dry-run` reports the effective configuration and leaves experiment state untouched.
