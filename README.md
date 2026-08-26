# ColdChain-CRDT: Partition-Tolerant Vaccine Cold-Chain & Inventory Sync Engine

[![Go Reference](https://pkg.go.dev/badge/coldchain-crdt.svg)](https://pkg.go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![Build & Test](https://img.shields.io/badge/build-passing-brightgreen.svg)]()
[![Invariants](https://img.shields.io/badge/invariants-verified-success.svg)]()

**ColdChain-CRDT** is an offline-first, distributed state synchronization engine written in Go. It is designed to manage pharmaceutical cold-chains, thermal exposure telemetry, and inventory allocations across intermittent, severed, or low-bandwidth edge networks (e.g., rural health outposts in East Africa).

By combining **Conflict-Free Replicated Data Types (CRDTs)** with **Escrow Bounded Counters**, the system achieves **deterministic eventual consistency** and **strict offline safety invariant preservation** across asynchronous store-carry-forward "data mules" without central coordination, atomic clocks, or continuous connectivity.

---

## 1. The Core Infrastructure Problem: Measured Realities

According to the **World Health Organization (WHO)** and **CDC**, up to **50% of vaccines are wasted globally each year**, primarily due to cold-chain temperature excursions and logistics failures during multi-hop transit. In developing infrastructure environments like Ethiopia, empirical public health assessments indicate that **over 45% of rural health facilities experience unrecorded thermal breaches** caused by chronic power instability (averaging **46+ hours of outages per month**) and multi-week telecommunication blackouts.

Traditional database architectures fail in these environments in three critical ways:
1. **Network Partitions & Rolling Blackouts:** Rural clinics operate disconnected for days or weeks. Traditional client-server ACID transactions (e.g., 2PC/3PC) stall and fail when connections drop.
2. **Cumulative Thermal Degradation:** Inactivated vaccines degrade via cumulative thermal exposure (e.g., 15 mins of heat in a transport van + 20 mins during a clinic power flicker = 35 mins cumulative damage). Standard Last-Write-Wins (LWW) architectures overwrite intermediate excursion logs with the latest "normal" temperature, masking ruined batches.
3. **The Offline Invariant Dilemma:** Standard PN-Counters allow unrestricted decrements, leading to illegal negative inventory when multiple disconnected clinics dispense stock simultaneously.
---

## 2. The Distributed Invariant Dilemma: Why Naive Approaches Fail

In distributed systems evaluation, understanding the exact failure mode of naive designs is more critical than simply presenting a passing test.

<pre>
[ NAIVE PN-COUNTER FAILURE: DOUBLE-SPEND ]

        [ Central Depot: 100 Vials Initial ]
                       │
             ┌─────────┴─────────┐
             ▼ (Sync 100)        ▼ (Sync 100)
        [ Clinic North ]    [ Clinic South ]
        • Available: 100    • Available: 100
        • Dispenses: 70     • Dispenses: 60
        • Local: 30 (OK)    • Local: 40 (OK)
             │                   │
             └─────────┬─────────┘
                       ▼ (Reconnection / Merge)
        [ Converged State: CORRUPTED ]
        • Total Seeded (P)    : 100
        • Total Dispensed (N) : 130 (70 + 60)
        • Converged Balance   : -30 Vials
</pre>

### The Naive PN-Counter Trap (Eventual Consistency without Safety)
A standard state-based PN-Counter tracks increments $P$ and decrements $N$ as independent grow-only maps across node IDs. When two disconnected nodes mutate state, the merge operator executes:
$$\text{Merge}(S_1, S_2) = \langle \max(P_1, P_2), \; \max(N_1, N_2) \rangle$$

* **Why it fails in physical logistics:** A standard PN-Counter is **invariant-blind**. If a depot seeds 100 doses, Clinic North (operating offline) checks its local view and dispenses 70 doses. Simultaneously, Clinic South (also offline) checks its local view and dispenses 60 doses. Both nodes believe they operated safely within the 100-dose threshold. 
* **The Post-Partition Crisis:** When the network heals, the join-semilattice merges the state deterministically: total dispensed becomes $70 + 60 = 130$. The counter converges to $-30$. While the PN-Counter mathematically achieved *Eventual Consistency* (all nodes agree the balance is $-30$), it completely violated the physical safety invariant ($\text{Inventory} \ge 0$), resulting in phantom dispensing and physical supply failure.

---

### The Solution: Invariant Partitioning via Escrow Allocation Matrices
To prevent negative balances without sacrificing availability ($AP$), `ColdChain-CRDT` decomposes the global invariant into localized, non-negative bounds via an **Escrow Bounded Counter**.

<pre>
[ ESCROW MATRIX: LOCAL SAFETY INVARIANT ]

        [ Central Depot: 100 Vials Initial ]
                       │
             ┌─────────┴─────────┐
             ▼ (Transfer: 40)    ▼ (Transfer: 60)
        [ Clinic North ]    [ Clinic South ]
        • Local Quota: 40   • Local Quota: 60
        • Dispenses: 40 OK  • Dispenses: 60 OK
        • 41st: BLOCKED     • 61st: BLOCKED
             │                   │
             └─────────┬─────────┘
                       ▼ (Reconciliation)
        [ Converged State: 100% PRESERVED ]
        • Seeded: 100 | Dispensed: 100
        • Remaining: 0 Vials (Zero Drift)
</pre>

1. **Explicit Rights Transfer:** Rights to decrement stock are treated as scarce tokens and must be explicitly transferred through a monotonic allocation matrix $A[i][j]$ (representing quota transferred from node $i$ to node $j$).
2. **Local Safety Invariant:** Each node $i$ can independently evaluate whether it is safe to dispense $k$ units without consulting the network:
   $$\text{Available}(i) = \left(\text{Initial}[i] + \sum_{j} A[j][i]\right) - \left(D[i] + \sum_{j} A[i][j]\right) \ge k$$
3. **Guaranteed Partition Safety:** If Clinic North is granted an escrow quota of 40 doses, its local daemon permits exactly 40 decrements and traps the 41st request with `HTTP 403: local quota exhausted`. When partitions reconcile, $\sum D \le \sum \text{Initial}$ is mathematically guaranteed across any arbitrary network execution.

---

## 3. Architectural Design

<pre>
+-----------------------------------+
|      Central Depot (Node 1)       |
|  (Seeds 500; grants 200 to Van)   |
+-----------------------------------+
                 │
                 ▼ [BLE / Direct Link]
+-----------------------------------+
|    Transport Data Mule (Node 2)   |
|   (Logs 15m @ 12.0°C Excursion)   |
+-----------------------------------+
           │             │
  [Quota: 40]           [Quota: 60]
           ▼             ▼
+----------------+ +----------------+
|  Clinic North  | |  Clinic South  |
|  • Disp: 40 OK | |  • Disp: 60 OK |
|  • 41st: BLOCK | |  • Excur: 20m  |
+----------------+ +----------------+
           │             │
           └──────┬──────┘
                  ▼ [Return Data-Mule Sync]
+-----------------------------------+
|      Central Depot (Node 1)       |
|  Convergence: Heat=35m (Spoiled)  |
+-----------------------------------+
</pre>

### Core Distributed Primitives

* **Grow-Only Sets ($\text{G-Set}$):** Immutable, monotonic append-only sets storing discrete thermal excursion records $e = \langle \Delta t, T, \text{nodeID} \rangle$. Excursion events can never be rolled back or overwritten.
* **Bounded Escrow Counters:** Partitions the global invariant ($\sum \text{Stock} \ge 0$) into localized transfer matrices $A[i][j]$ and local decrement vectors $D[i]$. Each edge node safely enforces local availability limits without cross-network synchronization.
* **Deterministic Join-Semilattice Merge:** Implements state-based CRDT semantics satisfying:
  $$\text{Merge}(S_1, S_2) = \langle E_1 \cup E_2, \; \max(P_1, P_2), \; \max(N_1, N_2), \; \max(A_1, A_2) \rangle$$

---

## 4. Mathematical Invariant Guarantees

### A. Algebraic Properties
For any batch state $S \in \mathcal{S}$ and merge operator $\sqcup$:
1. **Commutativity:** $S_1 \sqcup S_2 = S_2 \sqcup S_1$ (Arrival order of data packets is irrelevant).
2. **Associativity:** $(S_1 \sqcup S_2) \sqcup S_3 = S_1 \sqcup (S_2 \sqcup S_3)$ (Topology and multi-hop routing paths do not alter results).
3. **Idempotence:** $S_1 \sqcup S_1 = S_1$ (Duplicate packet deliveries or retries cause zero state drift).

### B. Thermal Spoilage Invariant
A batch is deterministically marked spoiled if the cumulative exposure above critical temperature $T_{\text{crit}}$ exceeds threshold $L$:

$$\sum_{e \in E} \text{Duration}(e) \cdot \mathbb{I}(\text{Temp}(e) \ge T_{\text{crit}}) \ge L \implies \text{IsSpoiled} = \text{true}$$

### C. Local Quota Safety Invariant
Node $i$ is permitted to dispense $k$ vials if and only if:
$$\text{Available}(i) = \left(\text{Initial}[i] + \sum_{j} A[j][i]\right) - \left(D[i] + \sum_{j} A[i][j]\right) \ge k$$

---

## 5. Repository Structure

<pre>
ColdChain-CRDT/
├── cmd/
│   ├── node/              # Standalone edge daemon entrypoint
│   │   └── main.go
│   └── simulator/         # Multi-hop partition & chaos simulator
│       └── main.go
├── pkg/
│   ├── crdt/              # Mathematical CRDT primitives
│   │   ├── bounded_counter.go  # Escrow matrix counter
│   │   ├── gset.go             # Monotonic grow-only excursion set
│   │   ├── pncounter.go        # State-based PN-Counter
│   │   └── crdt_test.go        # Formal algebraic unit tests
│   ├── model/             # Composite clinical domain models
│   │   └── batch.go
│   └── node/              # Peer daemon, HTTP router, and /sync engine
│       └── server.go
├── Makefile               # Automated test, simulate, and build targets
├── SPEC.md                # Formal technical specification & paper
├── go.mod
└── README.md
</pre>

---

## 6. Quick Start & Verification

### Prerequisites
* [Go 1.22+](https://go.dev/dl/)
* GNU `make` (optional, for CLI shortcuts)

### Run Mathematical Proofs
Run formal property tests verifying commutativity, idempotence, and bounded quota enforcement:
```bash
make test
```

### Run Multi-Hop Chaos Simulation
Execute the 4-node store-carry-forward testbed:
```bash
make simulate
```

---

## 7. Author

Built by Yohannes Haile Kidanu — [GitHub](https://github.com/Yohannes-Haile) · [LinkedIn](https://www.linkedin.com/in/yohannes-haile-252247132/?lipi=urn%3Ali%3Apage%3Ad_flagship3_profile_view_base_contact_details%3Bh%2BVNIhynQfi8jJe1XRCnpg%3D%3D)

Grew up in Tigray during a period of prolonged infrastructure collapse, 
which is the direct motivation behind this project's focus on systems 
that stay correct through extended network partitions.

---

## 8. License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
