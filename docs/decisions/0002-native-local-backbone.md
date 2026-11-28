# 0002. Native services for the local backbone

Use an Apache Kafka binary distribution, a dedicated PostgreSQL development cluster, separate Go entry points, and a React dashboard served by Vite on the loopback interface. Native startup satisfies the current development constraint and exercises actual Kafka and PostgreSQL semantics. In-memory substitutes are useful for specific unit tests, but they cannot verify the broker acknowledgment or replay acceptance gate.

Phase 1 uses a single tenant bound to a local bearer credential. The embedded JSON Schema registers one fixture event type and version. Admin-published configuration, RBAC, production credentials, and TLS require the control-plane and operations milestones. The PostgreSQL probe is independent of admission to avoid coupling event receipt to an unused control-plane dependency.

React keeps the current health snapshot in component state. Fetch polls the same-origin API through Vite's loopback proxy. A client query library or SSE would introduce more machinery for a single, bounded health snapshot. The richer telemetry milestone can revisit this decision when there are live rates and multiple views.
