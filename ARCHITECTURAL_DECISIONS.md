# Architectural Decision Records

## SSE Consumer Microservice

### Decision 1: Single ReactiveFilter Interface (NOT Specialized Interfaces)

**Date**: 2026-01-20

**Decision**: Use SINGLE `ReactiveFilter<T>` interface for ALL filter types. Do NOT create specialized interfaces like `DeduplicationFilter<T>`, `ValidationFilter<T>`, etc.

**Rationale**:
- All filters have identical method signature: `apply(T): Mono<T>`
- Interface Segregation Principle (ISP) does NOT apply when methods are identical
- Specialized interfaces with same signature = semantic markers only, no functional benefit
- Proven pattern: Spring WebFlux uses single `WebFilter` interface with 100+ implementations
- Scalability: 50 filters = 1 interface + 50 implementations (NOT 51 interfaces!)

**Consequences**:
- ✅ Simple, scalable interface design
- ✅ Easy to add new filters (just implement ReactiveFilter)
- ✅ No interface bloat (N filters = 1 interface, not N+1)
- ❌ No compile-time distinction between filter types (acceptable trade-off)

**Rejected Alternatives**:
- ❌ Specialized interface hierarchy - Creates N+1 interfaces for N filters with no benefit
- ❌ Multiple method signatures - Violates single responsibility, confusing pipeline

---

### Decision 2: Single apply() Method (NOT Split Operations)

**Date**: 2026-01-20

**Decision**: Each filter has ONE method `apply(T): Mono<T>` that encapsulates ALL filter logic. Do NOT split into multiple operations like `isNotProcessed()` and `markProcessed()`.

**Rationale**:
- **Encapsulation**: Filter internals (Redis check+mark, validation logic) hidden from pipeline
- **Pipe and Filter**: Each filter is self-contained, composable unit with single entry point
- **Reactive Streams**: flatMap handles async operations, filters return Mono
- **Deduplication**: Redis SET NX is atomic operation - combines check + mark in single command
- Pipeline calls `.flatMap(filter::apply)` ONCE per filter, not twice

**Consequences**:
- ✅ Filters are black boxes - pipeline doesn't know implementation details
- ✅ Encapsulation maintained - Redis, validation logic hidden
- ✅ Easier to test and refactor
- ✅ Atomic operations (Redis SET NX)
- ❌ Can't reuse internal methods from pipeline (this is correct behavior)

**Rejected Alternatives**:
- ❌ Split operations (filterWhen + flatMap) - Violates encapsulation, exposes Redis to pipeline
- ❌ Multiple methods on interface - Makes filter stateful in confusing way

---

### Decision 3: Framework-Independent Naming and Architecture

**Date**: 2026-01-20

**Decision**: Use domain-driven, pattern-based naming. Do NOT use framework-specific naming (like Spring Service, Component, etc.) in domain and architecture layers.

**Examples**:
- ✅ DeduplicationFilter (pattern name)
- ❌ IdempotencyService (Spring convention)
- ✅ EventSource interface (domain contract)
- ❌ AlpacaSseClientComponent (framework-specific)

**Rationale**:
- Clean Architecture: Domain never depends on framework
- Framework independence: Could swap Spring for Micronaut/Quarkus without renaming
- Pattern clarity: Names reflect architectural patterns, not framework conventions

**Consequences**:
- ✅ Clear separation of concerns
- ✅ Framework-agnostic domain layer
- ✅ Pattern-based naming improves readability
- ❌ Developers need to understand patterns, not just framework

---

### Decision 4: No Code in Architecture Plans

**Date**: 2026-01-20

**Decision**: Architecture plans should describe WHAT and WHY, not HOW. No code examples in plan documents.

**Rationale**:
- Plans should be concise and scannable
- Code examples make plans verbose and harder to maintain
- Implementation details belong in code, not plans
- Clean architecture documentation focuses on decisions and trade-offs

**Consequences**:
- ✅ Concise, maintainable plans
- ✅ Focus on architecture decisions, not implementation
- ✅ Easier to update when implementation details change
- ❌ May require reading code to understand full implementation

---

### Decision 5: 10+ Filters is a Design Smell (NOT a Problem to Solve with Workarounds)

**Date**: 2026-01-20

**Decision**: If a pipeline requires 10+ filters, this indicates a design problem. Do NOT use framework tricks (@Configuration beans, @Order, List injection) to hide the problem. Let ArchUnit tests CATCH this and force a redesign.

**Rationale**:
- ArchUnit test enforces max 5 constructor dependencies
- 10+ filters in one pipeline violates Single Responsibility Principle
- Framework workarounds (@Configuration, @Order) violate Clean Architecture
- Pipelines are application logic, NOT configuration

**Real Solutions**:
1. Break down into sub-pipelines
2. Rethink filter granularity (maybe filters are too fine-grained)
3. Use composition at higher level
4. Question if all filters are necessary

**Rejected "Solutions" (These are WORKAROUNDS)**:
- ❌ @Configuration bean for filter chain - Violates Clean Architecture (pipeline is logic, not config)
- ❌ List injection with @Order - Framework-dependent, hides design smell
- ❌ Builder pattern to inject list - Still framework-dependent

**Consequences**:
- ✅ Forces honest architecture - can't hide design smells
- ✅ ArchUnit catches violations automatically
- ✅ Maintains Clean Architecture principles
- ❌ Requires rethinking design when pipelines grow complex (this is GOOD)

---

### Decision 6: Deduplication Uses Event ID Only (NOT Content Hash)

**Date**: 2026-01-20

**Decision**: Deduplication uses event ID (ULID) from Alpaca API as Redis key. Do NOT hash event content.

**Rationale**:
- Alpaca documentation: Duplicate events have SAME event ID
- Event ID is ULID - unique identifier
- Content hashing would fail because event ID itself varies (makes content different even if logically duplicate)

**Consequences**:
- ✅ Simple, efficient deduplication
- ✅ Atomic Redis SET NX operation with event ID as key
- ✅ Matches Alpaca API contract
- ❌ Relies on Alpaca providing correct event IDs (acceptable - trust external API contract)

---

### Decision 7: MapStruct at Adapter Boundaries (NOT in Separate Filter)

**Date**: 2026-01-20

**Decision**: Use MapStruct for mapping at adapter boundaries (sources and sinks). Filters work with pure domain objects only.

**Rationale**:
- Clean Architecture: Mapping happens at system boundaries
- Filters should work with pure domain models (framework-independent)
- Source adapters: External DTO → Domain
- Sink adapters: Domain → External DTO
- No mapping filter layer

**Consequences**:
- ✅ Clear separation of concerns
- ✅ Filters remain pure domain logic
- ✅ Adapters handle boundary translation
- ❌ Mappers in multiple places (source + sink) - acceptable, follows Clean Architecture

---

### Decision 8: Input/Output DTOs (NOT Just Domain Models)

**Date**: 2026-01-20

**Decision**: Use explicit Input DTOs (AlpacaAccountStatusDto, AlpacaTradeDto) and Output DTOs (SnsMessageDto) separate from domain models.

**Rationale**:
- Explicit boundary contracts between external systems and domain
- Domain models isolated from external changes
- Input DTOs mirror Alpaca's JSON structure
- Output DTOs mirror SNS message format
- Domain models are pure business objects

**Consequences**:
- ✅ Domain protected from external API changes
- ✅ Clear boundary contracts
- ✅ Type-safe transformations with MapStruct
- ❌ More classes (3 models per event type instead of 1) - acceptable trade-off

---

### Decision 9: How to Handle Pipeline with 10+ Filter Dependencies

**Date**: 2026-01-20

**Context**: ArchUnit enforces max 5 constructor dependencies per pipeline class. When pipeline grows beyond this limit, we need a systematic approach.

**Decision**: Follow this escalation strategy:
1. **6-10 filters**: Group filters, check granularity
2. **11-15 filters**: Create composite filters and sub-pipelines
3. **16-20 filters**: Split into pipeline stages with intermediate storage
4. **20+ filters**: Indicates architectural problem - schedule review

**Detailed Strategy**:

#### Level 1: 6-10 Filter Dependencies (Warning Zone)

**Action 1 - Identify Cross-Cutting Concerns**:
- Review each filter: Is it transforming data or observing?
- Move non-transformational operations to operators
- Metrics collection → doOnNext(metricsService::record)
- Logging → doOnNext(logger::info)
- Auditing → doOnNext(auditService::log)

**Action 2 - Check Filter Granularity**:
- Are filters too fine-grained?
- Combine related validations into single cohesive filter
- Example transformation:
  - BEFORE: NullCheckFilter, RangeCheckFilter, FormatCheckFilter (3 filters)
  - AFTER: InputValidationFilter with 3 internal validation methods (1 filter)

**Expected Result**: Reduce to 5 or fewer dependencies

**When to Use**: Pipeline has 6-8 filters, minor overage

---

#### Level 2: 11-15 Filter Dependencies (Critical - Must Refactor)

**Step 1 - Group Filters by Responsibility**:
- Security: authentication, authorization, audit
- Validation: schema validation, business rules, data quality
- Enrichment: data lookup, calculation, metadata addition
- Transformation: format conversion, normalization, mapping

**Step 2 - Create Composite Filters**:
- Composite implements ReactiveFilter<T>
- Internally chains related filters
- Example: DataQualityComposite wraps 5 data quality filters
- Inject composite instead of 5 individual filters

**Step 3 - Create Sub-Pipeline Classes**:
- ValidationPipeline (max 5 filter dependencies)
- EnrichmentPipeline (max 5 filter dependencies)
- Main pipeline injects sub-pipelines

**Example**:
- AccountStatusStreamConsumer (main pipeline):
  - Constructor dependencies: EventSource, ValidationPipeline, EnrichmentPipeline, EventSink, StateManager (5 total)
- ValidationPipeline (sub-pipeline):
  - Constructor dependencies: SchemaValidator, BusinessRulesValidator, DataQualityValidator, MetadataValidator (4 total)
- EnrichmentPipeline (sub-pipeline):
  - Constructor dependencies: AccountLookup, BalanceCalculator, RiskScorer, MetadataEnricher (4 total)

**Folder Structure for 11-15 Filters**:
```
src/main/java/com/example/sseconsumerdemo/
├── filter/
│   ├── composite/
│   │   ├── DataQualityComposite.java       (wraps 5 data quality filters)
│   │   ├── SecurityComposite.java          (wraps auth + authz + audit)
│   │   └── EnrichmentComposite.java        (wraps lookup + calc + metadata)
│   ├── validation/
│   │   ├── SchemaValidationFilter.java
│   │   ├── BusinessRulesFilter.java
│   │   └── DataQualityFilter.java
│   ├── enrichment/
│   │   ├── AccountLookupFilter.java
│   │   ├── BalanceCalculatorFilter.java
│   │   └── RiskScorerFilter.java
│   └── security/
│       ├── AuthenticationFilter.java
│       ├── AuthorizationFilter.java
│       └── AuditFilter.java
│
├── pipeline/
│   ├── subpipeline/
│   │   ├── ValidationPipeline.java         (injects 4-5 validation filters)
│   │   ├── EnrichmentPipeline.java         (injects 4-5 enrichment filters)
│   │   └── SecurityPipeline.java           (injects 3 security filters)
│   ├── AccountStatusStreamConsumer.java    (injects 2-3 sub-pipelines + source + sink)
│   └── TradeStreamConsumer.java
```

**When to Use**: Pipeline has 11-15 filters, needs refactoring

---

#### Level 3: 16-20 Filter Dependencies (Architectural Problem)

**This indicates the pipeline has too many responsibilities and needs to be split into stages.**

**Step 1 - Split into Pipeline Stages**:
- Stage 1 (Ingestion): Fetch from source, deduplicate, store raw events
- Stage 2 (Processing): Validate, enrich, transform, store processed events
- Stage 3 (Distribution): Route, deliver to sinks

**Step 2 - Use Intermediate Event Store**:
- Stage 1 → Redis Stream "raw-events"
- Stage 2 reads from "raw-events" → Redis Stream "processed-events"
- Stage 3 reads from "processed-events" → SNS

**Step 3 - Create Independent Pipeline Classes**:
- Each stage is separate class with own lifecycle
- Each has max 5 dependencies
- Stages communicate via Redis Streams

**Example Folder Structure for Large Project (16-20+ Filters)**:
```
src/main/java/com/example/complexproject/
├── adapter/
│   ├── ReactiveFilter.java
│   ├── EventSource.java
│   └── EventSink.java
│
├── model/
│   ├── domain/
│   │   ├── RawAccountEvent.java
│   │   ├── ProcessedAccountEvent.java
│   │   └── EnrichedAccountEvent.java
│   └── dto/...
│
├── filter/
│   ├── composite/
│   │   ├── SecurityComposite.java
│   │   ├── ValidationComposite.java
│   │   ├── EnrichmentComposite.java
│   │   └── TransformationComposite.java
│   ├── security/
│   │   ├── AuthenticationFilter.java
│   │   ├── AuthorizationFilter.java
│   │   ├── RateLimitFilter.java
│   │   └── AuditFilter.java
│   ├── validation/
│   │   ├── SchemaValidationFilter.java
│   │   ├── BusinessRulesFilter.java
│   │   ├── DataQualityFilter.java
│   │   ├── FraudDetectionFilter.java
│   │   └── ComplianceFilter.java
│   ├── enrichment/
│   │   ├── AccountLookupFilter.java
│   │   ├── BalanceCalculatorFilter.java
│   │   ├── RiskScorerFilter.java
│   │   ├── CreditCheckFilter.java
│   │   └── MetadataEnricherFilter.java
│   └── transformation/
│       ├── NormalizationFilter.java
│       ├── FormatConversionFilter.java
│       └── DataMappingFilter.java
│
├── pipeline/
│   ├── ingestion/
│   │   ├── AccountIngestionPipeline.java           (source + dedup + raw sink)
│   │   └── TradeIngestionPipeline.java
│   ├── processing/
│   │   ├── subpipeline/
│   │   │   ├── SecurityPipeline.java               (3 security filters)
│   │   │   ├── ValidationPipeline.java             (5 validation filters)
│   │   │   ├── EnrichmentPipeline.java             (5 enrichment filters)
│   │   │   └── TransformationPipeline.java         (3 transformation filters)
│   │   ├── AccountProcessingPipeline.java          (4 sub-pipelines + intermediate sinks)
│   │   └── TradeProcessingPipeline.java
│   └── distribution/
│       ├── AccountDistributionPipeline.java        (routing + delivery)
│       └── TradeDistributionPipeline.java
│
├── source/
│   ├── sse/
│   │   ├── AccountStatusSseSource.java
│   │   └── TradeSseSource.java
│   └── stream/
│       ├── RawEventStreamSource.java
│       └── ProcessedEventStreamSource.java
│
└── sink/
    ├── stream/
    │   ├── RawEventStreamSink.java
    │   └── ProcessedEventStreamSink.java
    └── sns/
        └── SnsSink.java
```

**Component Breakdown**:

**Ingestion Pipeline** (5 dependencies):
- EventSource (SSE client)
- DeduplicationFilter
- RawEventStreamSink
- StateManager
- HealthIndicator

**Processing Pipeline** (5 dependencies):
- RawEventStreamSource
- SecurityPipeline (sub-pipeline wrapping 3 filters)
- ValidationPipeline (sub-pipeline wrapping 5 filters)
- EnrichmentPipeline (sub-pipeline wrapping 5 filters)
- ProcessedEventStreamSink

**Distribution Pipeline** (4 dependencies):
- ProcessedEventStreamSource
- RoutingFilter
- SnsSink
- HealthIndicator

**Sub-Pipelines** (each has 3-5 dependencies):
- SecurityPipeline: AuthFilter, AuthzFilter, AuditFilter
- ValidationPipeline: SchemaValidator, BusinessRules, DataQuality, FraudDetection, Compliance
- EnrichmentPipeline: AccountLookup, BalanceCalc, RiskScore, CreditCheck, Metadata

**When to Use**: Pipeline has 16-20 filters, requires staged architecture

---

#### Level 4: 20+ Filter Dependencies (Critical Design Flaw)

**This indicates fundamental architectural problem. DO NOT fix with workarounds.**

**Problem**: Pipeline violating Single Responsibility Principle
- Doing too many things
- May need separate microservices
- May need to question business requirements

**NOT ALLOWED**:
- ❌ @Configuration to hide dependencies
- ❌ @Order with List injection
- ❌ Framework tricks to bypass limit
- ❌ Increasing ArchUnit dependency limit

**REQUIRED**:
- ✅ Schedule architecture review meeting
- ✅ Review business requirements
- ✅ Consider microservices split
- ✅ Use message broker between services
- ✅ Redesign domain model

**When to Use**: Pipeline has 20+ filters - indicates need for architectural redesign

---

**Rationale**:
- ArchUnit max 5 dependencies is a FEATURE, not a limitation
- Forces honest architecture
- Prevents complexity hiding
- Encourages proper decomposition
- Aligns with SOLID principles

**Consequences**:
- ✅ Maintains clean architecture
- ✅ Forces thinking about responsibilities
- ✅ Prevents technical debt
- ✅ Scales properly
- ❌ Requires more upfront design (this is GOOD)

**Key Principle**:
If you can't fit pipeline in 5 dependencies using sub-pipelines and composites, the problem is NOT the dependency limit - it's the pipeline design. This is a signal to rethink architecture, not bypass the constraint.

---
