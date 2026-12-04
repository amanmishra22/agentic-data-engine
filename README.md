# Agentic Data Engine (`agentic-data-engine`)

[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![LangGraph](https://img.shields.io/badge/Orchestration-LangGraph-orange.svg)](https://github.com/langchain-ai/langgraph)
[![JSON Schema 2020-12](https://img.shields.io/badge/Schema-Draft%202020--12-green.svg)](https://json-schema.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

An enterprise reference architecture for **Autonomous Data Ingestion, JSON Schema Draft 2020-12 Normalization, and 8-Domain LangGraph Reasoning Pipelines**.

This repository demonstrates how heterogeneous web, TLS/DNS security, EU accessibility, sovereign sanctions/KYB, healthcare exclusion, contractor licensing, public procurement, real-estate regulatory, and financial PDF streams are validated against formal JSON Schema contracts and routed through deterministic **LangGraph** state machines into downstream ERP, AML, Healthcare Credentialing, SecOps, and Legal queues.

---

## System Architecture

```mermaid
flowchart TD
    subgraph INGESTION["1. 8-Domain Signal Ingestion"]
        WEB_SRC["Web Security, TLS/DNS & EU EAA Signals"]
        FIN_DOC["Financial PDFs & Invoices"]
        KYB_REG["GLEIF LEI, OFAC Sanctions & Healthcare Exclusions"]
        STATE_REG["State Licensing, Procurement & RERA Portals"]
        PARSER["Async HTTP/2 & Deterministic Parsers"]

        WEB_SRC --> PARSER
        FIN_DOC --> PARSER
        KYB_REG --> PARSER
        STATE_REG --> PARSER
    end

    subgraph NORMALIZATION["2. Draft 2020-12 Contract Layer"]
        STREAM["Normalized JSON Event Stream"]
        VALIDATOR["Deterministic Schema Gate"]
        REGISTRY["Schema Registry (/schemas/*.schema.json)"]

        PARSER --> STREAM
        STREAM --> VALIDATOR
        REGISTRY -.-> VALIDATOR
    end

    subgraph REASONING["3. LangGraph 8-Domain State Machine"]
        START((Start)) --> NODE_VAL["Node 1: Domain Detection & Anomaly Quarantine"]
        NODE_VAL --> NODE_RISK["Node 2: Cross-Domain Risk & Urgency Scoring"]
        NODE_RISK --> NODE_DISPATCH["Node 3: Action & Remediation Generator"]
        NODE_DISPATCH --> FINISH(((End)))
    end

    subgraph OUTPUT["4. Enterprise Dispatch Buses"]
        SECOPS["SecOps, WCAG & EAA Queues"]
        AP_HOLD["Accounts Payable Ledger Hold"]
        AML_HLTH["AML Sanctions & Healthcare Credentialing"]
        KYB_BID["Contractor KYB, Bid Desk & Legal"]

        FINISH --> SECOPS
        FINISH --> AP_HOLD
        FINISH --> AML_HLTH
        FINISH --> KYB_BID
    end

    VALIDATOR -->|"Verified Typed Records"| START
```

---

## Repository Structure

```text
agentic-data-engine/
├── README.md                                        # Architecture & operational guide
├── requirements.txt                                 # Minimal runtime dependencies
├── schemas/                                         # 8 Strict JSON Schema Draft 2020-12 contracts
│   ├── b2b_compliance.schema.json                   # Web WCAG 2.2, TLS/SSL, DNS SPF/DMARC & GDPR
│   ├── financial_reconciliation.schema.json         # Multi-page PDF table & row-sum reconciliation
│   ├── us_contractor_license.schema.json            # Multi-state contractor KYB, bond & insurance
│   ├── public_procurement_tender.schema.json        # Public procurement tenders & urgency triage
│   ├── real_estate_rera_compliance.schema.json      # Real estate regulatory filings & delay risk
│   ├── global_kyb_sanctions.schema.json             # GLEIF LEI, 50% parent rule & OFAC sanctions
│   ├── eu_accessibility_eaa.schema.json             # Multi-page EU EAA / EN 301 549 exposure
│   └── healthcare_provider_exclusion.schema.json    # NPI, federal OIG LEIE & state Medicaid exclusions
└── agents/                                          # Autonomous LangGraph reasoning workflows
    ├── __init__.py
    ├── state.py                                     # TypedDict multi-domain pipeline state
    └── audit_agent.py                               # 8-domain validation, triage & dispatch graph
```

---

## Draft 2020-12 Data Contracts (8 Enterprise Domains)

| # | Domain | Schema Contract | Key Verified Signals | Downstream Dispatch Target |
|:-:| :--- | :--- | :--- | :--- |
| 1 | **B2B Web Compliance & Security** | [`schemas/b2b_compliance.schema.json`](schemas/b2b_compliance.schema.json) | Live TLS/SSL expiry, DNS SPF/DMARC/MX, HSTS/CSP, WCAG 2.2, GDPR | `SECOPS_AND_WCAG_QUEUE` |
| 2 | **Financial Reconciliation** | [`schemas/financial_reconciliation.schema.json`](schemas/financial_reconciliation.schema.json) | Declared vs. calculated line-item totals, vendor, due date, math delta | `AP_LEDGER_HOLD_QUEUE` |
| 3 | **Contractor KYB Licensing** | [`schemas/us_contractor_license.schema.json`](schemas/us_contractor_license.schema.json) | 6-state license standing, surety bond, liability insurance, registry URL | `VENDOR_KYB_UNDERWRITING` |
| 4 | **Public Procurement** | [`schemas/public_procurement_tender.schema.json`](schemas/public_procurement_tender.schema.json) | Active tenders, corrigendums, sector classification, closing urgency | `B2G_BID_DESK_DISPATCH` |
| 5 | **Real Estate RERA Diligence** | [`schemas/real_estate_rera_compliance.schema.json`](schemas/real_estate_rera_compliance.schema.json) | Official RERA registration, promoter entity, GPS lat/lng, extensions | `LEGAL_COLLATERAL_DILIGENCE` |
| 6 | **Global KYB & Sanctions** | [`schemas/global_kyb_sanctions.schema.json`](schemas/global_kyb_sanctions.schema.json) | GLEIF LEI, Level-2 parent 50% ownership check, OFAC SDN & Non-SDN | `AML_SANCTIONS_ESCALATION_BUS` |
| 7 | **EU Accessibility Act (EAA)** | [`schemas/eu_accessibility_eaa.schema.json`](schemas/eu_accessibility_eaa.schema.json) | 18 EN 301 549 / WCAG 2.2 AA rules, 8-language Annex V statement | `EAA_ACCESSIBILITY_REMEDIATION_QUEUE` |
| 8 | **Healthcare Provider Exclusions** | [`schemas/healthcare_provider_exclusion.schema.json`](schemas/healthcare_provider_exclusion.schema.json) | CMS NPPES NPI, HHS OIG LEIE, Authorized Official SSA 1128(b)(8), NY OMIG | `HEALTHCARE_CREDENTIALING_HOLD_QUEUE` |

---

## Autonomous LangGraph State Transitions

```mermaid
stateDiagram-v2
    [*] --> IngestAndValidate
    IngestAndValidate --> PrioritizeCrossDomainRisk : Schema Valid
    IngestAndValidate --> AnomalyQuarantine : Bounds / Contract Violation
    PrioritizeCrossDomainRisk --> GenerateRemediationPayloads : Actionable Risk / Deadline
    GenerateRemediationPayloads --> [*]
```

### Quickstart

```bash
# 1. Clone repository
git clone https://github.com/amanmishra22/agentic-data-engine.git
cd agentic-data-engine

# 2. Install dependencies
pip install -r requirements.txt

# 3. Execute the 8-domain triage state machine
python -m agents.audit_agent
```

---

## Engineering Principles

- **Zero-Trust Ingestion:** Malformed payloads and out-of-bounds scores are quarantined before reaching reasoning nodes.
- **Deterministic Guardrails:** Sanctions hits, 50% ownership links, healthcare exclusions, invoice arithmetic deltas, license expirations, and regulatory extensions are evaluated deterministically rather than delegated to probabilistic generation.
- **Idempotent Graph Nodes:** Each node operates purely on `PipelineState` transitions with tamper-evident SHA-256 `evidenceHash` propagation for reproducible audit trails.

---

## License

Released under the MIT License.
