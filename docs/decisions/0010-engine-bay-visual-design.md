# 0010. Engine bay visual design

Use the Project Meteor mark as the source for the dashboard palette. The README, browser tab, and workspace navigation share the original PNG. The workspace uses light surfaces, blue controls, and teal healthy states. Status labels carry the meaning alongside color.

The overview places recent event rates above the event topology and gives PostgreSQL a control plane card. Delivery and aggregation stay visible when their probes are missing, with a reported state when the API supplies one. The topology uses a purpose-built responsive layout. A graph library would add flexibility for arbitrary tenant topologies, but the overview shows the fixed service topology of the single-host release.

The dashboard reads the existing health snapshot and SSE feed. Configuration keeps the existing hash route, in-memory credentials, and tenant-scoped API calls. The redesign adds no telemetry fields, external assets, or runtime dependencies.
