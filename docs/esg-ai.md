# ESG Risk Signal Pipeline — AI-Enhanced Workflow

## Problem Statement

ESG scoring requires weighing quantitative signals (emissions data, safety violations) against unstructured qualitative claims (10-K risk disclosures, sustainability narratives). No deterministic formula can do this — it requires interpretation, contradiction detection, and judgment. This pipeline makes AI a load-bearing component of the transformation logic, not just a narrator.

This is the workflow that demonstrates the true value of AI-enhanced context-carrying pipelines in the index building / ESG data provider domain.

## Free Data Sources

### Environmental (E)

**EPA GHGRP (Greenhouse Gas Reporting Program)**
- Facility-level greenhouse gas emissions by company, year-over-year
- REST API: `https://data.epa.gov/efservice/` — no auth, JSON/CSV responses
- Key tables: `PUB_DIM_FACILITY`, `PUB_FACTS_SECTOR_GHG_EMISSION`
- Covers ~8,000 facilities reporting >25,000 metric tons CO2e/year
- Gives hard numbers: total emissions, emissions intensity, trend direction

### Social (S)

**OSHA Workplace Safety Violations**
- Inspection results, violation severity, penalties per establishment
- Download: `https://enforcedata.dol.gov/views/data_summary.php`
- Key fields: establishment name, SIC code, violation type (serious/willful/repeat), penalty amount, inspection date
- Linkage to public companies requires entity resolution (employer name → ticker)

### Governance (G)

**SEC DEF 14A Proxy Statements**
- Board composition, director independence, diversity disclosures, executive compensation ratios
- Source: EDGAR full-text API, free
- Semi-structured: requires parsing of proxy tables for board demographics and comp data
- CEO pay ratio (required disclosure since 2018) is a key governance signal

### Cross-Pillar (E/S/G)

**SEC 10-K Risk Factor Sections**
- Unstructured text disclosures covering climate risk, human capital, cybersecurity, supply chain, governance
- Source: EDGAR full-text search API (`https://efts.sec.gov/LATEST/search-index`)
- This is where AI adds the most value — same text can be E, S, or G depending on context
- Quality of disclosure varies wildly between companies (some boilerplate, some substantive)

## Pipeline Architecture

### Step 1: Capture Sources

Fetch all four data sources for a given universe of companies (e.g., S&P 500 constituents or a custom universe). Store as immutable landing artifacts.

**AI context value:** Documents data freshness, coverage gaps (which companies have EPA data vs. not), and source-specific caveats (OSHA data lags by ~6 months).

### Step 2: Load to Raw

Bulk-insert into typed raw tables. Entity resolution is critical here — EPA facilities must be linked to parent companies, OSHA establishments to tickers.

**AI context value:** Documents entity resolution match rates and confidence levels. "Matched 4,212 of 4,500 EPA facilities to public company tickers. 288 unmatched facilities are either private companies or subsidiaries not in the SEC universe."

### Step 3: Extract & Classify (AI inference step)

**This is the key differentiator.** AI reads raw 10-K risk factor text and performs:

1. **Topic classification** — Each risk factor paragraph is classified into ESG sub-categories:
   - E: climate transition risk, physical risk, emissions/pollution, resource scarcity, biodiversity
   - S: human capital, supply chain labor, product safety, data privacy, community impact
   - G: board independence, executive compensation, shareholder rights, business ethics, anti-corruption

2. **Disclosure quality scoring** — AI rates each disclosure as:
   - `substantive` — contains specific commitments, metrics, or targets
   - `boilerplate` — generic risk language with no company-specific detail
   - `forward_looking` — contains measurable forward commitments (net zero targets, diversity goals)

3. **Sentiment extraction** — For each classified disclosure, extract the directional signal:
   - `positive` (company taking action), `negative` (acknowledging risk without mitigation), `neutral`

**AI context value:** Explains WHY each classification was made. "Classified Apple's supply chain disclosure as 'substantive/positive' because it references specific audit counts (1,200 supplier audits in 2025) and measurable targets (100% renewable energy in supply chain by 2030), not just generic risk language."

### Step 4: Score (AI inference step)

AI weighs all signals to produce E, S, G pillar scores (0-100) with confidence levels:

**Environmental score inputs:**
- EPA GHGRP emissions trend (quantitative: YoY change, absolute level vs. sector median)
- 10-K climate disclosure quality and sentiment (qualitative: from Step 3)
- Presence/absence of specific commitments (net zero target, science-based targets)

**Social score inputs:**
- OSHA violation frequency and severity (quantitative: violations per employee, serious/willful ratio)
- 10-K human capital disclosure quality (qualitative: from Step 3)
- Specific metrics disclosed (turnover rate, diversity stats, safety incident rate)

**Governance score inputs:**
- Board independence ratio (quantitative: from DEF 14A parsing)
- CEO pay ratio (quantitative: from DEF 14A)
- 10-K governance disclosure quality (qualitative: from Step 3)
- Board diversity metrics (from DEF 14A)

Each pillar score includes:
- `score`: 0-100 numeric
- `confidence`: low/medium/high based on data coverage
- `reasoning`: 2-3 sentence explanation of the key drivers
- `controversy_flags`: list of identified contradictions or red flags

**AI context value:** Full scoring rationale per company. "Scored ExxonMobil E=32 (low confidence) because EPA emissions increased 8% YoY while the 10-K contains a net-zero-by-2050 commitment rated as 'forward_looking' but with no interim targets. The gap between stated ambition and measured performance is flagged as a controversy."

### Step 5: Reconcile (AI inference step)

AI cross-references signals to identify contradictions:

| Pattern | Example |
|---------|---------|
| **Greenwashing signal** | Company claims carbon neutrality in 10-K but EPA emissions rising |
| **Disclosure gap** | Company has significant EPA-reported emissions but no climate disclosure in 10-K |
| **Governance mismatch** | High executive comp ratio + low board independence + no shareholder proposal responsiveness |
| **Social disconnect** | Company touts "great workplace" in 10-K but has elevated OSHA serious violations |

Each controversy gets:
- `controversy_code`: machine-readable identifier
- `severity`: low/medium/high
- `description`: human-readable explanation
- `sources`: which data sources are in conflict
- `suggested_action`: what the analyst should investigate

**AI context value:** This is where the context chain is most critical. The reconciliation step references specific findings from the extract and score steps: "Flagging controversy for Company X: the extract step classified their climate disclosure as 'boilerplate' (no specific targets), while the EPA data shows 45,000 MT CO2e/year from their manufacturing facilities. This combination suggests insufficient climate governance for a material emitter."

### Step 6: Review

Analyst sees per-company score cards with:
- E/S/G pillar scores with confidence levels
- AI reasoning for each score
- Controversy flags with full provenance
- Side-by-side quantitative data (EPA, OSHA) vs. qualitative claims (10-K text)
- Suggested score adjustments where AI confidence is low

The review workbench allows:
- Accept AI score
- Override with analyst's own score + reason
- Flag for further research
- Dismiss controversy with reason

### Step 7: Export

Produces a Parquet bundle per run:
- `esg_scores.parquet` — final E/S/G scores per company with confidence
- `esg_controversies.parquet` — all identified contradictions with provenance
- `esg_disclosures.parquet` — classified 10-K risk factors with topic/quality/sentiment
- `pipeline_context.parquet` — full AI reasoning chain across all steps
- `manifest.json` — checksums, row counts, source lineage

## Why This Pipeline Needs AI Context

| Aspect | SEC Holdings Pipeline | ESG Risk Signal Pipeline |
|--------|----------------------|------------------------|
| Data interpretation | Deterministic (parse XML/JSON) | AI classifies unstructured text |
| Scoring logic | SQL formulas (free_float = ...) | AI weighs conflicting signals |
| Quality checks | Threshold-based (shares > 0) | Contradiction detection across sources |
| Context chain value | Nice-to-have narration | Essential — explains every scoring decision |
| Reviewer needs | Fix bad numbers | Understand and validate AI reasoning |
| Export consumers | Load numbers into index | Need explainable scores for regulatory compliance |

## Entity Resolution Challenge

The hardest infrastructure problem: linking EPA facilities and OSHA establishments to SEC-listed companies. Options:

1. **GLEIF LEI data** (free) — Legal Entity Identifiers map subsidiaries to parent companies
2. **SEC EDGAR CIK-to-company mapping** (already have this) — match by normalized company name
3. **AI-assisted fuzzy matching** — for cases where name normalization fails, use AI to resolve "ExxonMobil Baytown Olefins Plant" → parent CIK 34088

This is another place where AI in the pipeline is load-bearing, not decorative.

## Implementation Notes

- Universe: start with S&P 500 constituents (free list from Wikipedia/SEC) — small enough to keep API costs low
- Frequency: monthly (ESG signals don't change daily)
- AI model: Claude Sonnet for classification/scoring (balance of quality and cost); Haiku for entity resolution
- Cost estimate: ~500 companies × 4 AI calls per company × $0.01 per call = ~$20/month
- The `ai_context` config block in `config.json` already supports per-workflow model selection
