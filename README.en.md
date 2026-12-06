# RDMA — flow replication between nodes for Bobi.Studio

*[Version française](README.md)*

Copies an MXL flow from one node to another over RDMA. Service of [bobi.studio](https://github.com/bob-integration/bobistudio), mounted at `services/rdma/`, set up in Settings → RDMA.

## What it does

The MXL bus is local to a node. When the Cables page connects a source on one node to a processor on another, the service sets up a **replication link**: the flow is copied grain by grain into the MXL domain of the destination node, under the same identifier. The consumer sees no difference from a local flow.

The copy goes through `libmxl-fabrics` (libfabric): RoCEv2 or InfiniBand on RDMA hardware, TCP as a software fallback.

## Two transports

- **Containers** (default): two containers per link, a sender and a receiver.
- **Daemon**: one `bobi-rdmad` process per RDMA interface and per node, carrying all links. Connection operations go through a paced queue: some cards cope badly with bursts of connects and disconnects.

## Audio bundles

In daemon mode, the audio flows between a pair of nodes can travel in a few wide flows of 32 to 256 channels. The destination node splits them back into the original flows. Replication costs are per flow, not per channel: a 32-channel bundle costs what an 8-channel flow does.

## Path selection and cap

A node can have several RDMA interfaces. Each link takes the least loaded path, under a cap of 85 % of its bandwidth (adjustable). If no path fits, the link is refused, with the figures.

## Monitoring

RDMA throughput per node, port errors with an alert above a threshold, state of each link. An RDMA interface sharing its card with an ST 2110 interface is flagged: without quality of service on the switch, RDMA loses packets there.

## Requirements

- An interface with the `rdma` role on each node involved; the service installs the RDMA stack on it.
- The `bobi-compute` image, which carries `libmxl-fabrics` and the `bobi-rdmad` daemon. Its sources are in the core repository (`plugins/_compute_runtime/rdmad/`).
- The transport rules of record: `docs/reference/RDMA.md` in the core repository.

## License

GNU GPL v3 or later — see `LICENSE`.
