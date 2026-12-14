# Relay's CLIO plugin

The CLIO agent marketplace owns relay's CLIO plugin. Its manifest
(`plugin.json`), launch (`mcp.json`), README, skills and the locked `server/`
project live there as `plugins/clio-relay/`, and only there. When relay
releases, the marketplace re-pins `server/` to the new wheel.

This folder keeps only what relay owns, `ai.iowarp.clio/`: the A2UI catalog
the Compute page draws with (`a2ui/clio-relay-compute/`). The marketplace
copies it from here at each re-pin.
