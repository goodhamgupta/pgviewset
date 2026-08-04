module PgViewKit {
  // This is a finite refinement model of pgviewkit v1. PostgreSQL has two
  // source tables and DBSP maintains one joined aggregate. Small carriers keep
  // deterministic tests and random simulation tractable without weakening the
  // ordering, replay, snapshot, lifecycle, or backpressure properties.
  pure val CLIENTS = Set(0, 1)
  pure val CUSTOMER_IDS = Set(0, 1)
  pure val ORDER_IDS = Set(0, 1)
  pure val GROUPS = Set(0, 1)
  pure val SUBSCRIBERS = Set(0, 1)
  pure val AMOUNTS = Set(1, 5, 10, 15, 20)
  pure val PHYSICAL_PIPELINE_IDS = Set(0, 1)
  pure val KEYED_IDENTITIES = Set(0, 1, 2, 3)
  // UUIDs are interned as positive integers in the finite durable-v3 model.
  // Zero is the absence sentinel and can never authorize recovery.
  pure val DURABLE_OPERATION_IDS = Set(1, 2)
  // Concrete Feldera-generated canonical UUIDv7 strings and core versions are
  // interned as small positive integers. Zero means "no trusted identity". A
  // core version is monotonic for one immutable UUID; changing the UUID models
  // delete/recreate.
  pure val FELDERA_PIPELINE_UUIDS = Set(0, 1, 2, 3)
  pure val FELDERA_CORE_VERSIONS = Set(0, 1, 2, 3, 4, 5, 6)
  // The pinned Feldera 0.324 RuntimeConfig schema is normalized locally.
  // Identity one is the exact desired full root; identity two represents any
  // extra, missing, or changed default leaf.
  pure val NORMALIZED_RUNTIME_CONFIG_IDENTITIES = Set(0, 1, 2)
  pure val PINNED_NORMALIZED_RUNTIME_CONFIG = 1
  pure val MAX_SHARED_READ_LEASES = 2
  // Zero means an unbounded upstream observation; one is the finite explicit
  // max_batches case exercised by the model.
  pure val UPSTREAM_BATCH_LIMITS = Set(0, 1)

  pure val NO_TABLE = -1
  pure val CUSTOMERS = 0
  pure val ORDERS = 1
  pure val TABLES = Set(CUSTOMERS, ORDERS)
  pure val TABLE_OR_CONTROL = Set(NO_TABLE, CUSTOMERS, ORDERS)

  pure val POSITIONS = Set(-1, 0, 1, 2, 3, 4, 5, 6)
  pure val SEQUENCES =
    Set(-1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)
  pure val MAX_POSITION = 6
  pure val MAX_SEQUENCE = 16
  pure val MAX_TX_CHANGES = 3
  pure val MAX_SOURCE_QUEUE = 4
  pure val MAX_SUBSCRIBER_QUEUE = 2
  pure val GENERATIONS = Set(0, 1, 2, 3)
  pure val MANIFEST_IDENTITIES = Set(0, 1, 2, 3)
  // These finite values intern domain-separated keyed identities. Raw compiler
  // and manifest hashes never cross the modeled durable/backend boundary.
  pure val PROGRAM_IDENTITIES = Set(0, 1, 2, 3)
  pure val QUERY_AFTER_KEYS = Set(-1, 0, 1)

  // Values are the exact normalized strings exposed by the Python lifecycle
  // API. The SDK may add backend-specific raw status detail separately.
  type RuntimeStatus =
    | NotFound
    | Stopped
    | Provisioning
    | Unavailable
    | Standby
    | AwaitingApproval
    | Initializing
    | Bootstrapping
    | ConcurrentBootstrapping
    | Synchronizing
    | Replaying
    | Paused
    | Running
    | Suspended
    | Stopping
    | Failed
    | Unknown

  type DeliveryMode =
    | Reliable
    | Lossy

  type DeliverySurface =
    | InternalService
    | HttpSse
    | HttpWebSocket

  type StreamKind =
    | Data
    | Overflow
    | ResyncRequired
    | Heartbeat
    | End

  type UpstreamTerminationCause =
    | CleanEof
    | RequestsTimeout
    | TruncatedChunk
    | SenderEviction

  // The implemented 0.4.0a1 async refinement is kept orthogonal to the relation
  // model. It makes public-mode purity, database/worker placement, resource
  // ownership, cancellation, service drain, and FastAPI lifespan ordering
  // executable without changing the PostgreSQL -> Feldera/DBSP data plane.
  type ApiExecutionMode =
    | ApiModeUnset
    | ApiSync
    | ApiAsync

  type AsyncConnectableOwnership =
    | OwnedAsyncEngine
    | BorrowedAsyncEngine
    | BorrowedAsyncConnection

  type AsyncOperationPhase =
    | AsyncIdle
    | AsyncWaitingForLock
    | AsyncFencedPreflight
    | AsyncFelderaDispatched
    | AsyncPostVerify
    | AsyncLedgerFinalize
    | AsyncUnlockCleanup
    | AsyncCompleted
    | AsyncCancellationSurfaced

  type AsyncServiceLifecycle =
    | ServiceOpen
    | ServiceDraining
    | ServiceClosed

  type AsyncSubscriptionBoundary =
    | SubscriptionAtPermit
    | SubscriptionAtProbe
    | SubscriptionAtPostNext
    | SubscriptionAtYield
    | SubscriptionConsumerSuspendedYield

  type FastApiLifespanPhase =
    | LifespanNotEntered
    | LifespanServing
    | LifespanClosing
    | LifespanExited

  type AsyncExecutionPoolOwnership =
    | ExecutionPoolNotSupplied
    | ExecutionPoolApplicationOwned

  type AsyncExecutionPoolLifecycle =
    | ExecutionPoolOpen
    | ExecutionPoolDraining
    | ExecutionPoolClosed

  // The durable-v3 abstraction deliberately separates a mutable serving head
  // from its operation row. Concrete APPLYING/RESETTING/DECOMMISSIONING head
  // spellings all refine HeadPoisoned because none can authorize a read.
  type DurableHeadState =
    | HeadAbsent
    | HeadServing
    | HeadPoisoned
    | HeadTombstoned

  type DurableOperationKind =
    | DurableNoOperation
    | DurableApply
    | DurableResnapshot
    | DurableDecommission

  type DurableOperationPhase =
    | DurableNoPhase
    | DurableApplying
    | DurableResetting
    | DurableDecommissioning
    | DurableOperationPoisoned

  type DurableCheckpoint =
    | DurableNoCheckpoint
    | DurableIntentRecorded
    | DurableResetVerified
    | DurableBackendVerified

  type DurableCompletionResult =
    | DurableNoCompletion
    | DurableServingCompletion
    | DurableTombstoneCompletion

  type StructuralCatalogReadiness =
    | StructuralUnknown
    | StructuralReady

  type SourceContinuity =
    | NoLossDetected
    | ResnapshotRequired

  type EndToEndFreshness =
    | FreshnessUnknown

  type DurableControlV3 = {
    // Parallel lists model one append-only relation. Finalization may append;
    // no action can replace or remove an earlier index.
    revisionGenerations: List[int],
    revisionManifestIdentities: List[int],
    headState: DurableHeadState,
    headGeneration: int,
    headManifestIdentity: int,
    currentSourceIds: Set[int],
    targetGeneration: int,
    targetManifestIdentity: int,
    targetSourceIds: Set[int],
    operationPresent: bool,
    operationId: int,
    operationKind: DurableOperationKind,
    operationPhase: DurableOperationPhase,
    operationCheckpoint: DurableCheckpoint,
    ownerEpoch: int,
    stateEpoch: int,
    operationSourceGeneration: int,
    operationSourceManifestIdentity: int,
    operationSourceIds: Set[int],
    completionPresent: int -> bool,
    completionKind: int -> DurableOperationKind,
    completionSourceGeneration: int -> int,
    completionSourceManifestIdentity: int -> int,
    completionSourceIds: int -> Set[int],
    completionTargetGeneration: int -> int,
    completionTargetManifestIdentity: int -> int,
    completionTargetIds: int -> Set[int],
    completionResult: int -> DurableCompletionResult,
    completionRetryMatched: bool,
    completionConflictRejected: bool,
    recoveryInspectionPresent: bool,
    recoveryOperationId: int,
    recoveryOwnerEpoch: int,
    recoveryStateEpoch: int,
    formerWorkerTerminationEstablished: bool,
    staleRecoveryAuthorityRejected: bool,
    sourceLocksHeld: bool,
    sourceLockOrder: List[int],
    readAttempted: bool,
    readAdmitted: bool,
    structuralReadiness: StructuralCatalogReadiness,
    structuralEvidenceCurrent: bool,
    structuralCatalogMatches: bool,
    structuralEvidenceGeneration: int,
    structuralEvidenceManifestIdentity: int,
    sourceContinuity: SourceContinuity,
    authenticatedSourceFrontier: bool,
    freshnessReadiness: EndToEndFreshness,
  }

  type AsyncSystem = {
    apiMode: ApiExecutionMode,
    mixedModeRejected: bool,
    connectableOwnership: AsyncConnectableOwnership,
    connectableAdmitted: bool,
    callerTransactionPresent: bool,
    callerTransactionRejected: bool,
    connectableClosedByWrapper: bool,
    nativeAsyncDbAwaited: bool,
    databaseWorkerThreads: int,
    felderaWorkers: int,
    maxFelderaWorkers: int,
    sameConnectable: bool,
    poolCapacity: int,
    controlCheckouts: int,
    secondCheckoutRejected: bool,
    poolDeadlocked: bool,
    controlSession: int,
    lockSession: int,
    ledgerSession: int,
    schemaSession: int,
    preflightSession: int,
    stateReadSession: int,
    implicitTransactionOpen: bool,
    implicitTransactionCleaned: bool,
    advisoryLockHeld: bool,
    phase: AsyncOperationPhase,
    cancellationRequested: bool,
    cancellationAfterAcquire: bool,
    felderaWorkerDispatched: bool,
    felderaWorkerCompleted: bool,
    postVerificationCompleted: bool,
    ledgerFinalized: bool,
    unlockCompleted: bool,
    cancellationSurfaced: bool,
    externalMutationUncertain: bool,
    reconciliationCompleted: bool,
    felderaMutationDispatches: int,
    serviceLifecycle: AsyncServiceLifecycle,
    serviceCloseRequested: bool,
    unaryActive: int,
    maxUnary: int,
    subscriptionsActive: int,
    maxSubscriptions: int,
    newAdmissionRejected: bool,
    subscriptionStopSignalled: bool,
    subscriptionBoundary: AsyncSubscriptionBoundary,
    subscriptionWorkerActive: bool,
    drainTimedOut: bool,
    fastApiAsyncProviderAwaited: bool,
    fastApiProviderWorkerUsed: bool,
    lifespanPhase: FastApiLifespanPhase,
    lifespanPrimaryError: bool,
    lifespanCloseError: bool,
    lifespanPrimaryErrorPreserved: bool,
    executionPoolOwnership: AsyncExecutionPoolOwnership,
    executionPoolLifecycle: AsyncExecutionPoolLifecycle,
    executionPoolLeases: int,
    executionPoolMissingRejected: bool,
    preparedFacadeClosedPool: bool,
    observationWorkerActive: bool,
    observationPermitHeld: bool,
    observationDeadlineExpired: bool,
    observationCallerReturned: bool,
    observationWorkerCompleted: bool,
  }

  // Feldera's public egress does not identify the last snapshot record. V1
  // therefore refuses to invent a true/false snapshot boundary marker.
  type SnapshotMarker =
    | SnapshotUnknown

  type ErrorCode =
    | NoError
    | UnsupportedFeature
    | DuplicateViewKey
    | NativeCdcUnknown
    | NativeCdcAuthFailed
    | NativeCdcUnsupported
    | RuntimeCapabilityMissing
    | RuntimeIdentityMismatch
    | PostgresPhysicalIdentityMismatch
    | SessionIdentityMismatch
    | ReplicaIdentityNotFull
    | PublicationNotDedicated
    | PreflightEvidenceMissing
    | PreflightRevalidationFailed
    | StateStoreUnknown
    | StateStoreMissing
    | StateStoreDdlDenied
    | GenerationConflict
    | ResnapshotAcknowledgementRequired
    | DeploymentContractRejected
    | ControllerDrift
    | LedgerUpdateFailed
    | TruncateForbidden
    | TruncateGuardMissing
    | DestructiveDatabaseRefused
    | AlphaGateClosed
    | ConstraintViolation
    | SchemaMismatch
    | QueueFull
    | BackendUnavailable
    | WalUnavailable
    | CursorUncertain
    | RuntimeOverrideRejected
    | HttpTimeoutInvalid
    | UpstreamSenderConflict

  type NativeCdcCapability =
    | CdcVerified
    | CdcAuthFailed
    | CdcUnsupported
    | CdcUnknown

  // Endpoint-generation is only a probe. Deployment admission additionally
  // requires an exact runtime identity in the active qualification registry.
  // These variants mirror the stable structured reason codes exposed by the
  // concrete package; QualificationQualified is the sole admitting result.
  type RuntimeQualificationReason =
    | QualificationQualified
    | QualificationKnownBroken
    | QualificationUnqualifiedRuntime
    | QualificationUnknownRuntime
    | QualificationProbeFailed
    | QualificationIdentityMismatch

  // The alpha registry is deliberately empty. The second variant exists only
  // so the finite model can continue checking post-qualification lifecycle
  // behavior against one hypothetical future official runtime.
  type RuntimeQualificationRegistry =
    | AlphaEmptyQualificationRegistry
    | FutureQualifiedFixtureRegistry

  type PreflightFact =
    | FactVerified
    | FactFailed
    | FactUnknown

  // The concrete evidence carries unsigned PostgreSQL-width integers. This
  // finite model keeps two positive tuples so equality/drift is executable
  // without exposing real cluster or object identifiers.
  type PostgresObservedIdentity = {
    systemIdentifier: int,
    timelineId: int,
    databaseOid: int,
    tableOid: int,
    publicationOid: int,
  }

  type ConnectorStateStore =
    | StoreReady
    | StoreSchemaPrepared
    | StoreMissing
    | StoreUnknown

  type DdlPrivilege =
    | DdlGranted
    | DdlDenied
    | DdlUnknown

  type AlphaReleaseGate =
    | AlphaAccepted
    | AlphaClosed

  type InspectionDisposition =
    | InspectionNotRun
    | InspectionApply
    | InspectionNoop
    | InspectionBlocked
    | InspectionDrift
    | InspectionStale
    | InspectionConflict

  // The concrete report retains the full stable reason-code tuple. This finite
  // abstraction records the primary reason class needed to check reconciliation.
  type InspectionReason =
    | InspectionNoReason
    | InspectionApplyAbsent
    | InspectionExactDeployment
    | InspectionRuntimeBlocked
    | InspectionSchemaBlocked
    | InspectionPreflightBlocked
    | InspectionBackendDrift
    | InspectionCdcOwnershipDrift
    | InspectionGenerationStale
    | InspectionGenerationConflict

  type SourceContractCompatibility =
    | ContractIdentical
    | ContractRecompile
    | ContractRebuildResnapshot

  type PhysicalOwner =
    | PhysicalUnowned
    | PhysicalOwnedByCurrent
    | PhysicalOwnedByForeign

  // Exact stopped backend identities needed by first-create and transition
  // recovery. Target means the backend changed but the ledger may still be
  // prior; Unrelated is never admissible.
  type ControlBackendIdentity =
    | ControlBackendMissing
    | ControlBackendPrior
    | ControlBackendTarget
    | ControlBackendUnrelated

  // Validation is an observational, non-deploying phase. Blocked variants are
  // explicit so callers never mistake UNKNOWN for a transient success.
  type ProgramValidation =
    | ValidationNotRun
    | ValidationPassed
    | ValidationBlockedResnapshotAcknowledgement
    | ValidationBlockedCdcUnknown
    | ValidationBlockedCdcAuthFailed
    | ValidationBlockedCdcUnsupported
    | ValidationBlockedRuntimeQualification
    | ValidationBlockedRuntimeIdentity
    | ValidationBlockedPostgresPhysicalIdentity
    | ValidationBlockedDeploymentContract
    | ValidationBlockedSessionIdentity
    | ValidationBlockedReplicaIdentity
    | ValidationBlockedPublication
    | ValidationBlockedTruncateGuard
    | ValidationBlockedPreflightEvidence
    | ValidationBlockedStoreUnknown
    | ValidationBlockedStoreMissing
    | ValidationBlockedDdl
    | ValidationBlockedAlpha
    | ValidationBlockedRuntimeOverride

  // Strings are interned as finite integers in the executable abstraction.
  // Version, revision, build ID, and platform are mandatory. The expected
  // digest is optional and participates only when the expectation supplies it.
  type RuntimeIdentity = {
    version: int,
    revision: int,
    buildId: int,
    platform: int,
    imageDigestPresent: bool,
    imageDigest: int,
  }

  type CustomerRow = { id: int, country: int }
  type OrderRow = { id: int, customerId: int, amount: int }

  // Updates are normalized at the adapter boundary to a keyed replacement.
  // DBSP's differential implementation may use retractions and insertions;
  // this state model records their integrated relation.
  type Change =
    | PutCustomer(CustomerRow)
    | RemoveCustomer(int)
    | PutOrder(OrderRow)
    | RemoveOrder(int)

  type Database = {
    customerPresent: int -> bool,
    customerCountry: int -> int,
    orderPresent: int -> bool,
    orderCustomer: int -> int,
    orderAmount: int -> int,
  }

  // position is an opaque per-connector resume position. txid only correlates
  // batches split from the same PostgreSQL commit; it is not a global apply
  // cursor and it does not make the two connector deliveries atomic.
  type SourceBatch = {
    table: int,
    position: int,
    txid: int,
    changes: List[Change],
  }

  type StreamEnvelope = {
    sequence: int,
    kind: StreamKind,
    sourceTable: int,
    sourcePosition: int,
    snapshot: SnapshotMarker,
    totals: int -> int,
  }

  pure val ZERO_TOTALS = GROUPS.mapBy(_ => 0)

  // 79 interns the shared 79b56b76... upstream revision; 64 interns
  // linux/arm64. Build IDs 324000, 665201, and 665202 distinguish the official
  // stock executable, historical classifier-v1 overlay, and atomic-completion-
  // v2 overlay. The future identity is a formal fixture only: it lets the model
  // check lifecycle behavior after an official runtime eventually qualifies
  // without claiming that one exists in the alpha registry. The extra stock
  // observation models a control plane that reports a digest when the manifest
  // did not require one.
  pure val STOCK_RUNTIME: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 324000,
    platform: 64,
    imageDigestPresent: false,
    imageDigest: 0,
  }

  pure val CDC_RUNTIME: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 665201,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 324001,
  }

  pure val ATOMIC_CDC_RUNTIME: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 665202,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 324004,
  }

  pure val QUALIFIED_RUNTIME: RuntimeIdentity = {
    version: 325,
    revision: 80,
    buildId: 325001,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 325001,
  }

  pure val UNATTESTED_RUNTIME: RuntimeIdentity = {
    version: 326,
    revision: 81,
    buildId: 326001,
    platform: 64,
    imageDigestPresent: false,
    imageDigest: 0,
  }

  pure val CDC_RUNTIME_WRONG_DIGEST_EXPECTATION: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 665201,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 324003,
  }

  pure val STOCK_RUNTIME_WITH_OBSERVED_DIGEST: RuntimeIdentity = {
    version: 324,
    revision: 79,
    buildId: 324000,
    platform: 64,
    imageDigestPresent: true,
    imageDigest: 324002,
  }

  pure val RUNTIME_IDENTITIES =
    Set(
      STOCK_RUNTIME,
      STOCK_RUNTIME_WITH_OBSERVED_DIGEST,
      CDC_RUNTIME,
      ATOMIC_CDC_RUNTIME,
      CDC_RUNTIME_WRONG_DIGEST_EXPECTATION,
      QUALIFIED_RUNTIME,
      UNATTESTED_RUNTIME
    )

  // No runtime identity is qualified for native CDC in 0.4.0a1. Stock 0.324.0
  // plus the classifier-only PR-6652 and atomic-completion-v2 overlays are
  // explicitly known broken. The non-empty fixture registry is unreachable
  // until a test-only policy action selects it; production alpha has no
  // corresponding transition.
  pure val ALPHA_QUALIFIED_RUNTIME_IDENTITIES:
    Set[RuntimeIdentity] = Set()

  pure val FUTURE_QUALIFIED_RUNTIME_IDENTITIES =
    Set(QUALIFIED_RUNTIME)

  pure val KNOWN_BROKEN_RUNTIME_IDENTITIES =
    Set(
      STOCK_RUNTIME_WITH_OBSERVED_DIGEST,
      CDC_RUNTIME,
      ATOMIC_CDC_RUNTIME
    )

  pure val POSTGRES_IDENTITY_A: PostgresObservedIdentity = {
    systemIdentifier: 1,
    timelineId: 1,
    databaseOid: 1,
    tableOid: 1,
    publicationOid: 1,
  }

  pure val POSTGRES_IDENTITY_B: PostgresObservedIdentity = {
    systemIdentifier: 2,
    timelineId: 2,
    databaseOid: 2,
    tableOid: 2,
    publicationOid: 2,
  }

  pure val INITIAL_POSTGRES_IDENTITIES =
    TABLES.mapBy(_ => POSTGRES_IDENTITY_A)

  pure val EMPTY_DATABASE: Database = {
    customerPresent: CUSTOMER_IDS.mapBy(_ => false),
    customerCountry: CUSTOMER_IDS.mapBy(_ => 0),
    orderPresent: ORDER_IDS.mapBy(_ => false),
    orderCustomer: ORDER_IDS.mapBy(_ => 0),
    orderAmount: ORDER_IDS.mapBy(_ => 0),
  }

  pure val EMPTY_SOURCE_BATCH: SourceBatch = {
    table: CUSTOMERS,
    position: -1,
    txid: -1,
    changes: List(),
  }

  pure def applyChange(db, change) =
    match change {
      | PutCustomer(row) => {
          customerPresent: db.customerPresent.set(row.id, true),
          customerCountry: db.customerCountry.set(row.id, row.country),
          ...db
        }
      | RemoveCustomer(id) => {
          customerPresent: db.customerPresent.set(id, false),
          ...db
        }
      | PutOrder(row) => {
          orderPresent: db.orderPresent.set(row.id, true),
          orderCustomer: db.orderCustomer.set(row.id, row.customerId),
          orderAmount: db.orderAmount.set(row.id, row.amount),
          ...db
        }
      | RemoveOrder(id) => {
          orderPresent: db.orderPresent.set(id, false),
          ...db
        }
    }

  pure def applyBatch(db, changes) =
    changes.foldl(db, (integrated, change) =>
      applyChange(integrated, change)
    )

  pure def changeTable(change) =
    match change {
      | PutCustomer(_) => CUSTOMERS
      | RemoveCustomer(_) => CUSTOMERS
      | PutOrder(_) => ORDERS
      | RemoveOrder(_) => ORDERS
    }

  pure def changesForTable(
    changes: List[Change],
    table: int
  ): List[Change] =
    changes.foldl(List(), (selected, change) =>
      if (changeTable(change) == table)
        selected.append(change)
      else
        selected
    )

  pure def hasChangesForTable(
    changes: List[Change],
    table: int
  ): bool =
    changesForTable(changes, table).length() > 0

  // A table snapshot replaces only that connector's relation. The other table
  // deliberately remains at its independently observed prefix.
  pure def replaceTable(target, image, table) =
    if (table == CUSTOMERS)
      {
        customerPresent: image.customerPresent,
        customerCountry: image.customerCountry,
        ...target
      }
    else
      {
        orderPresent: image.orderPresent,
        orderCustomer: image.orderCustomer,
        orderAmount: image.orderAmount,
        ...target
      }

  // From-scratch oracle for:
  //
  //   SELECT c.country, SUM(o.amount)
  //   FROM customer c JOIN orders o ON o.customer_id = c.id
  //   GROUP BY c.country
  //
  // It is evaluated over the connector-observed engine prefix. It is not
  // required to equal a fresh PostgreSQL query while connectors are split.
  pure def evaluateView(db) =
    GROUPS.mapBy(group =>
      ORDER_IDS
        .filter(orderId =>
          db.orderPresent.get(orderId)
            and db.customerPresent.get(db.orderCustomer.get(orderId))
            and db.customerCountry.get(db.orderCustomer.get(orderId)) == group
        )
        .fold(0, (total, orderId) =>
          total + db.orderAmount.get(orderId)
        )
    )

  pure def databaseShapeOK(db) = and {
    db.customerPresent.keys() == CUSTOMER_IDS,
    db.customerCountry.keys() == CUSTOMER_IDS,
    db.orderPresent.keys() == ORDER_IDS,
    db.orderCustomer.keys() == ORDER_IDS,
    db.orderAmount.keys() == ORDER_IDS,
  }

  // Partial connector prefixes can temporarily contain an order whose customer
  // table change has not arrived. Domain validity is safe at every prefix;
  // referential integrity is required only in committed PostgreSQL and at
  // quiescence.
  pure def databaseDomainOK(db) = and {
    databaseShapeOK(db),
    CUSTOMER_IDS.forall(customerId =>
      not(db.customerPresent.get(customerId))
        or db.customerCountry.get(customerId).in(GROUPS)
    ),
    ORDER_IDS.forall(orderId =>
      not(db.orderPresent.get(orderId))
        or and {
          db.orderCustomer.get(orderId).in(CUSTOMER_IDS),
          db.orderAmount.get(orderId).in(AMOUNTS),
        }
    ),
  }

  pure def postgresConstraintsOK(db) = and {
    databaseDomainOK(db),
    ORDER_IDS.forall(orderId =>
      not(db.orderPresent.get(orderId))
        or db.customerPresent.get(db.orderCustomer.get(orderId))
    ),
  }

  pure def changeShapeOK(change) =
    match change {
      | PutCustomer(row) =>
          row.id.in(CUSTOMER_IDS) and row.country.in(GROUPS)
      | RemoveCustomer(id) => id.in(CUSTOMER_IDS)
      | PutOrder(row) =>
          row.id.in(ORDER_IDS)
            and row.customerId.in(CUSTOMER_IDS)
            and row.amount.in(AMOUNTS)
      | RemoveOrder(id) => id.in(ORDER_IDS)
    }

  pure def sourceBatchOK(batch) = and {
    batch.table.in(TABLES),
    batch.position.in(POSITIONS),
    batch.txid.in(POSITIONS),
    batch.position == batch.txid,
    batch.changes.length() > 0,
    batch.changes.length() <= MAX_TX_CHANGES,
    batch.changes.indices().forall(index => and {
      changeShapeOK(batch.changes.nth(index)),
      changeTable(batch.changes.nth(index)) == batch.table,
    }),
  }

  pure def sourcePositionsStrictlyIncrease(queue) =
    queue.indices().forall(index =>
      index == 0
        or queue.nth(index - 1).position
          < queue.nth(index).position
    )

  pure def batchesAfter(
    queue: List[SourceBatch],
    boundary: int
  ): List[SourceBatch] =
    queue.foldl(List(), (retained, batch) =>
      if (batch.position > boundary)
        retained.append(batch)
      else
        retained
    )

  pure def envelopeOK(envelope) = and {
    envelope.sequence.in(SEQUENCES),
    envelope.sourceTable.in(TABLE_OR_CONTROL),
    envelope.sourcePosition.in(POSITIONS),
    envelope.totals.keys() == GROUPS,
    GROUPS.forall(group => envelope.totals.get(group) >= 0),
    (envelope.kind == Data)
      .implies(envelope.sourceTable.in(TABLES)),
    (envelope.kind != Data)
      .implies(envelope.sourceTable == NO_TABLE),
  }

  pure def envelopeSequencesStrictlyIncrease(queue) =
    queue.indices().forall(index =>
      index == 0
        or queue.nth(index - 1).sequence
          < queue.nth(index).sequence
    )

  // The modeled materialized relation is keyed by GROUPS. A page contains at
  // most one key to make exact keyset behavior observable in small traces.
  // -1 is the first-page sentinel; there is deliberately no offset carrier.
  pure def keysetPage(afterKey) =
    if (afterKey == -1)
      List(0)
    else if (afterKey == 0)
      List(1)
    else
      List()

  pure def keysetPageOK(afterKey, pageKeys) = and {
    afterKey.in(QUERY_AFTER_KEYS),
    pageKeys == keysetPage(afterKey),
    pageKeys.indices().forall(index => and {
      pageKeys.nth(index).in(GROUPS),
      pageKeys.nth(index) > afterKey,
      index == 0
        or pageKeys.nth(index - 1)
          < pageKeys.nth(index),
    }),
  }

  // A snapshot fetches one row beyond the public page. The lookahead is part
  // of key validation even though it is not returned to the caller. This
  // makes a duplicate ViewKey split across the page boundary observable.
  pure def keysetLookahead(afterKey) =
    if (afterKey == -1)
      List(1)
    else
      List()

  pure def viewKeysUnique(viewKeyWindow) =
    viewKeyWindow.indices().forall(left =>
      viewKeyWindow.indices().forall(right =>
        left == right
          or viewKeyWindow.nth(left)
            != viewKeyWindow.nth(right)
      )
    )

  pure def keysetPageAndLookaheadOK(
    afterKey,
    pageKeys,
    lookaheadKeys
  ) = {
    val validationWindow = pageKeys.concat(lookaheadKeys)
    and {
      keysetPageOK(afterKey, pageKeys),
      lookaheadKeys == keysetLookahead(afterKey),
      validationWindow.length() <= 2,
      validationWindow.indices().forall(index =>
        validationWindow.nth(index).in(GROUPS)
      ),
      viewKeysUnique(validationWindow),
    }
  }

  pure val INITIAL_DURABLE_CONTROL_V3: DurableControlV3 = {
    revisionGenerations: List(),
    revisionManifestIdentities: List(),
    headState: HeadAbsent,
    headGeneration: 0,
    headManifestIdentity: 0,
    currentSourceIds: Set(),
    targetGeneration: 1,
    targetManifestIdentity: 1,
    targetSourceIds: Set(0),
    operationPresent: false,
    operationId: 0,
    operationKind: DurableNoOperation,
    operationPhase: DurableNoPhase,
    operationCheckpoint: DurableNoCheckpoint,
    ownerEpoch: 0,
    stateEpoch: 0,
    operationSourceGeneration: 0,
    operationSourceManifestIdentity: 0,
    operationSourceIds: Set(),
    completionPresent:
      DURABLE_OPERATION_IDS.mapBy(_ => false),
    completionKind:
      DURABLE_OPERATION_IDS.mapBy(_ => DurableNoOperation),
    completionSourceGeneration:
      DURABLE_OPERATION_IDS.mapBy(_ => 0),
    completionSourceManifestIdentity:
      DURABLE_OPERATION_IDS.mapBy(_ => 0),
    completionSourceIds:
      DURABLE_OPERATION_IDS.mapBy(_ => Set()),
    completionTargetGeneration:
      DURABLE_OPERATION_IDS.mapBy(_ => 0),
    completionTargetManifestIdentity:
      DURABLE_OPERATION_IDS.mapBy(_ => 0),
    completionTargetIds:
      DURABLE_OPERATION_IDS.mapBy(_ => Set()),
    completionResult:
      DURABLE_OPERATION_IDS.mapBy(_ => DurableNoCompletion),
    completionRetryMatched: false,
    completionConflictRejected: false,
    recoveryInspectionPresent: false,
    recoveryOperationId: 0,
    recoveryOwnerEpoch: 0,
    recoveryStateEpoch: 0,
    formerWorkerTerminationEstablished: false,
    staleRecoveryAuthorityRejected: false,
    sourceLocksHeld: false,
    sourceLockOrder: List(),
    readAttempted: false,
    readAdmitted: false,
    structuralReadiness: StructuralUnknown,
    structuralEvidenceCurrent: false,
    structuralCatalogMatches: false,
    structuralEvidenceGeneration: 0,
    structuralEvidenceManifestIdentity: 0,
    sourceContinuity: NoLossDetected,
    authenticatedSourceFrontier: false,
    freshnessReadiness: FreshnessUnknown,
  }

  pure val INITIAL_ASYNC_SYSTEM: AsyncSystem = {
    apiMode: ApiModeUnset,
    mixedModeRejected: false,
    connectableOwnership: BorrowedAsyncEngine,
    connectableAdmitted: false,
    callerTransactionPresent: false,
    callerTransactionRejected: false,
    connectableClosedByWrapper: false,
    nativeAsyncDbAwaited: false,
    databaseWorkerThreads: 0,
    felderaWorkers: 0,
    maxFelderaWorkers: 2,
    sameConnectable: true,
    poolCapacity: 1,
    controlCheckouts: 0,
    secondCheckoutRejected: false,
    poolDeadlocked: false,
    controlSession: 1,
    lockSession: 0,
    ledgerSession: 0,
    schemaSession: 0,
    preflightSession: 0,
    stateReadSession: 0,
    implicitTransactionOpen: false,
    implicitTransactionCleaned: true,
    advisoryLockHeld: false,
    phase: AsyncIdle,
    cancellationRequested: false,
    cancellationAfterAcquire: false,
    felderaWorkerDispatched: false,
    felderaWorkerCompleted: false,
    postVerificationCompleted: false,
    ledgerFinalized: false,
    unlockCompleted: false,
    cancellationSurfaced: false,
    externalMutationUncertain: false,
    reconciliationCompleted: false,
    felderaMutationDispatches: 0,
    serviceLifecycle: ServiceOpen,
    serviceCloseRequested: false,
    unaryActive: 0,
    maxUnary: 2,
    subscriptionsActive: 0,
    maxSubscriptions: 1,
    newAdmissionRejected: false,
    subscriptionStopSignalled: false,
    subscriptionBoundary: SubscriptionAtPermit,
    subscriptionWorkerActive: false,
    drainTimedOut: false,
    fastApiAsyncProviderAwaited: false,
    fastApiProviderWorkerUsed: false,
    lifespanPhase: LifespanNotEntered,
    lifespanPrimaryError: false,
    lifespanCloseError: false,
    lifespanPrimaryErrorPreserved: true,
    executionPoolOwnership: ExecutionPoolNotSupplied,
    executionPoolLifecycle: ExecutionPoolOpen,
    executionPoolLeases: 0,
    executionPoolMissingRejected: false,
    preparedFacadeClosedPool: false,
    observationWorkerActive: false,
    observationPermitHeld: false,
    observationDeadlineExpired: false,
    observationCallerReturned: false,
    observationWorkerCompleted: false,
  }

  type System = {
    asyncSystem: AsyncSystem,
    durableV3: DurableControlV3,
    status: RuntimeStatus,
    deployed: bool,
    deploymentEnabled: bool,
    initialized: bool,
    deleted: bool,
    sourceSchemaVersion: int,
    compiledSchemaVersion: int,
    desiredCompiledSchemaVersion: int,
    sourceContractCompatibility: SourceContractCompatibility,
    sourceContractChangePending: bool,
    sourceContractGenerationFloor: int,
    destructiveResnapshotOutstanding: bool,
    structuredRelationProvenance: bool,
    exactSourceConnectorContract: bool,

    runtimeIdentityBound: bool,
    runtimeIdentity: RuntimeIdentity,
    observedRuntimeIdentity: RuntimeIdentity,
    nativeCdcCapability: NativeCdcCapability,
    runtimeQualificationRegistry: RuntimeQualificationRegistry,
    runtimeQualificationReason: RuntimeQualificationReason,
    connectorStateStore: ConnectorStateStore,
    connectorDdlPrivilege: DdlPrivilege,
    preflightEvidenceBound: bool,
    preflightRevalidated: bool,
    alphaReleaseGate: AlphaReleaseGate,
    programValidation: ProgramValidation,
    validatedRuntimeIdentity: RuntimeIdentity,
    validatedSchemaVersion: int,
    desiredGeneration: int,
    desiredManifestIdentity: int,
    desiredProgramIdentity: int,
    desiredNormalizedRuntimeConfigIdentity: int,
    submittedNormalizedRuntimeConfigIdentity: int,
    runtimeConfigDerivedLocally: bool,
    runtimeConfigSubmittedExplicitly: bool,
    generationResnapshotRequired: bool,
    generationResnapshotAcknowledged: bool,
    startResnapshotAcknowledged: bool,
    validatedGeneration: int,
    validatedManifestIdentity: int,
    ledgerGeneration: int,
    ledgerManifestIdentity: int,
    ledgerRuntimeIdentity: RuntimeIdentity,
    desiredPostgresPhysicalIds: List[int],
    ledgerPostgresPhysicalIds: List[int],
    ledgerOwnershipRowsConsistent: bool,
    ledgerLockHeld: bool,
    pendingLedgerGeneration: int,
    pendingLedgerManifestIdentity: int,
    pendingProgramIdentity: int,
    pendingBackendPipelineUuid: int,
    pendingBackendCoreVersion: int,
    pendingBackendResponseCausal: bool,
    backendApplySucceeded: bool,
    deployedGeneration: int,
    deployedManifestIdentity: int,
    deployedProgramIdentity: int,
    // The identity tag above is replayable metadata. These fields abstract one
    // selector=all observation of SQL, Rust UDF, UDF TOML, program config, and
    // runtime config.
    deployedExecutableContentIdentity: int,
    deployedExecutableObservationAtomic: bool,
    deployedNormalizedRuntimeConfigIdentity: int,
    deployedBackendPipelineUuid: int,
    deployedBackendCoreVersion: int,
    deployedRuntimeIdentity: RuntimeIdentity,
    ledgerBackendPipelineUuid: int,
    ledgerBackendCoreVersion: int,
    ledgerBackendIdentityTrusted: bool,
    runtimeVersionOverridePresent: bool,
    platformCompilerOverridePresent: bool,

    // vNext controller refinement: all identities below are domain-separated
    // HMAC values, never the raw compiled-program or manifest hashes.
    deploymentIdentityKeyShared: bool,
    keyedIdentitiesAuthenticated: bool,
    rawCompilerHashPersisted: bool,
    controlDurableGeneration: int,
    controlDurableManifestIdentity: int,
    controlPriorProgramIdentity: int,
    controlDurableBackendPipelineUuid: int,
    controlDurableBackendCoreVersion: int,
    controlDurableBackendIdentityTrusted: bool,
    controlTargetGeneration: int,
    controlTargetManifestIdentity: int,
    controlTargetProgramIdentity: int,
    controlBackendIdentity: ControlBackendIdentity,
    controlBackendExecutableContentIdentity: int,
    controlBackendExecutableObservationAtomic: bool,
    controlBackendNormalizedRuntimeConfigIdentity: int,
    controlBackendPipelineUuid: int,
    controlBackendCoreVersion: int,
    controlCausalPipelineUuid: int,
    controlCausalCoreVersion: int,
    controlDeployResponseCausal: bool,
    controlDesiredBodyCausallyReasserted: bool,
    controlBackendRunning: bool,
    controlBackendPaused: bool,
    controlStartPausedRequested: bool,
    controlStartMutationIssued: bool,
    controlStartResponseUncertain: bool,
    controlStartRetryRecovered: bool,
    physicalOwner: int -> PhysicalOwner,
    controlPriorPhysicalIds: Set[int],
    controlTargetPhysicalIds: Set[int],
    connectorSlotsPresent: int -> bool,
    connectorRowsPresent: int -> bool,
    resetDestructiveAcknowledged: bool,
    controlStartAcknowledged: bool,
    decommissionDestructiveAcknowledged: bool,
    verifiedResetCompleted: bool,
    resetMayBePartial: bool,
    resnapshotTokenPresent: bool,
    resnapshotTokenAuthenticationValid: bool,
    tokenPriorProgramRevalidated: bool,
    tokenPriorGeneration: int,
    tokenPriorManifestIdentity: int,
    tokenPriorProgramIdentity: int,
    tokenPriorCompiledProgramIdentity: int,
    tokenPriorPhysicalIds: Set[int],
    tokenTargetGeneration: int,
    tokenTargetManifestIdentity: int,
    tokenTargetProgramIdentity: int,
    tokenTargetPhysicalIds: Set[int],
    pipelineNameTombstoned: bool,
    sharedReadLeases: int,
    exclusiveMutationLease: bool,
    controlLiveValidationRevision: int,
    lastPreparedReadGeneration: int,
    lastPreparedReadAdmitted: bool,
    sharedLockLedgerSameConnectable: bool,
    lastPreparedReadUsedLockSession: bool,
    httpReadTimeoutFinitePositive: bool,
    httpConnectTimeoutFinitePositive: bool,
    subscriptionReadInFlight: bool,
    subscriptionReadOwnsSharedLease: bool,
    subscriptionReadExpectedGeneration: int,
    subscriptionReadPreProbeExact: bool,
    subscriptionReadBatchBuffered: bool,
    subscriptionReadPostProbeExact: bool,
    subscriptionReadBatchDelivered: bool,
    subscriptionReadBatchDiscarded: bool,
    preparedDataCallbackExpectedGeneration: int,
    preparedDataCallbackResultBuffered: bool,
    preparedDataCallbackPostProbeExact: bool,
    preparedDataCallbackResultDelivered: bool,
    preparedDataCallbackResultDiscarded: bool,
    pendingTargetBackendObservedBeforeReassert: bool,
    decommissionCommitOutcomeUncertain: bool,
    decommissionRetryObservedCommittedTombstone: bool,

    controlObservationRevision: int,
    ledgerOwnershipTableId: int,
    inspectionReaderOwnershipTableId: int,
    planCompleted: bool,
    planObservedRevision: int,
    planMutationFree: bool,
    planExecutedSetupDdl: bool,
    planResnapshotBlocked: bool,
    inspectionCompleted: bool,
    inspectionDisposition: InspectionDisposition,
    inspectionReason: InspectionReason,
    inspectionObservedRevision: int,
    inspectionMutationFree: bool,
    inspectionAuthoritative: bool,
    applyRevalidationObservedRevision: int,
    observerFailureObserved: bool,
    observerChangedOperationOutcome: bool,
    controllerBodyErrorActive: bool,
    controllerCleanupErrorObserved: bool,
    controllerPrimaryBodyErrorPreserved: bool,
    controllerLifecycleErrorDetached: bool,
    controllerDriverDetailExposed: bool,
    controllerAdvisoryStateUncertain: bool,
    controllerConnectionInvalidated: bool,
    controllerKnownLockContention: bool,

    sessionIdentity: PreflightFact,
    postgresIdentityObservable: int -> bool,
    manifestPostgresIdentity: int -> PostgresObservedIdentity,
    observedPostgresIdentity: int -> PostgresObservedIdentity,
    replicaIdentityFull: int -> PreflightFact,
    dedicatedPublication: int -> PreflightFact,
    truncateGuardInstalled: int -> bool,
    sourceTruncateApplied: bool,
    lastTruncateAttemptGuarded: bool,
    e2eDatabaseResetAckAccepted: bool,
    e2eDatabaseSentinelPreexisting: bool,
    e2eDatabaseSentinelMatches: bool,
    e2eRunLeaseHeld: bool,
    e2eDatabaseResetAdmitted: bool,

    pg: Database,
    txOpen: int -> bool,
    txFailed: int -> bool,
    txStaged: int -> List[Change],
    committedTxid: int,
    sourcePosition: int -> int,

    sourceQueues: int -> List[SourceBatch],
    connectorCursor: int -> int,
    connectorWalAvailable: int -> bool,
    snapshotRequired: int -> bool,
    snapshotInProgress: int -> bool,
    snapshotCaptured: int -> bool,
    snapshotBoundary: int -> int,
    snapshotImage: int -> Database,

    engine: Database,
    hasLastApplied: int -> bool,
    lastApplied: int -> SourceBatch,
    viewTotals: int -> int,

    outputSequence: int,
    subscriberActive: int -> bool,
    subscriberEnding: int -> bool,
    subscriberMode: int -> DeliveryMode,
    subscriberSurface: int -> DeliverySurface,
    subscriberNeedsResync: int -> bool,
    subscriberCursor: int -> int,
    subscriberQueues: int -> List[StreamEnvelope],
    // One modeled pipeline/view has exactly one upstream HTTP sender.
    // Public subscriber fan-out remains separate from this global lease.
    upstreamSenderActive: bool,
    upstreamSenderOwner: int,
    upstreamSenderMaxBatches: int,
    upstreamSenderBatches: int,
    upstreamTerminalEmitted: bool,
    upstreamTerminalKind: StreamKind,
    upstreamTerminalLossless: bool,
    upstreamTerminationCause: UpstreamTerminationCause,
    upstreamCompletedByLimit: bool,
    upstreamConcurrentSenderRejected: bool,

    queryOK: int -> bool,
    queryCustomerCursor: int -> int,
    queryOrderCursor: int -> int,
    queryTotals: int -> (int -> int),
    queryAfterKey: int -> int,
    queryKeys: int -> List[int],
    queryLookaheadKeys: int -> List[int],
    queryDuplicateViewKeyObserved: int -> bool,
    queryDuplicateViewKeyRejected: int -> bool,
    lastError: ErrorCode,
  }

  pure val EMPTY_SOURCE_QUEUES =
    TABLES.mapBy(_ => List())

  pure val EMPTY_SUBSCRIBER_QUEUES =
    SUBSCRIBERS.mapBy(_ => List())

  pure val NO_ACTIVE_SUBSCRIBERS =
    SUBSCRIBERS.mapBy(_ => false)

  pure val INITIAL_SYSTEM: System = {
    asyncSystem: INITIAL_ASYNC_SYSTEM,
    durableV3: INITIAL_DURABLE_CONTROL_V3,
    status: NotFound,
    deployed: false,
    deploymentEnabled: false,
    initialized: false,
    deleted: false,
    sourceSchemaVersion: 0,
    compiledSchemaVersion: 0,
    desiredCompiledSchemaVersion: 0,
    sourceContractCompatibility: ContractIdentical,
    sourceContractChangePending: false,
    sourceContractGenerationFloor: 0,
    destructiveResnapshotOutstanding: false,
    structuredRelationProvenance: true,
    exactSourceConnectorContract: true,

    runtimeIdentityBound: false,
    runtimeIdentity: STOCK_RUNTIME,
    observedRuntimeIdentity: STOCK_RUNTIME,
    nativeCdcCapability: CdcUnknown,
    runtimeQualificationRegistry:
      AlphaEmptyQualificationRegistry,
    runtimeQualificationReason: QualificationUnknownRuntime,
    connectorStateStore: StoreUnknown,
    connectorDdlPrivilege: DdlUnknown,
    preflightEvidenceBound: false,
    preflightRevalidated: false,
    alphaReleaseGate: AlphaClosed,
    programValidation: ValidationNotRun,
    validatedRuntimeIdentity: STOCK_RUNTIME,
    validatedSchemaVersion: -1,
    desiredGeneration: 1,
    desiredManifestIdentity: 1,
    desiredProgramIdentity: 1,
    desiredNormalizedRuntimeConfigIdentity:
      PINNED_NORMALIZED_RUNTIME_CONFIG,
    submittedNormalizedRuntimeConfigIdentity:
      PINNED_NORMALIZED_RUNTIME_CONFIG,
    runtimeConfigDerivedLocally: true,
    runtimeConfigSubmittedExplicitly: true,
    generationResnapshotRequired: false,
    generationResnapshotAcknowledged: false,
    startResnapshotAcknowledged: false,
    validatedGeneration: 0,
    validatedManifestIdentity: 0,
    ledgerGeneration: 0,
    ledgerManifestIdentity: 0,
    ledgerRuntimeIdentity: STOCK_RUNTIME,
    desiredPostgresPhysicalIds: List(0),
    ledgerPostgresPhysicalIds: List(),
    ledgerOwnershipRowsConsistent: true,
    ledgerLockHeld: false,
    pendingLedgerGeneration: 0,
    pendingLedgerManifestIdentity: 0,
    pendingProgramIdentity: 0,
    pendingBackendPipelineUuid: 0,
    pendingBackendCoreVersion: 0,
    pendingBackendResponseCausal: false,
    backendApplySucceeded: false,
    deployedGeneration: 0,
    deployedManifestIdentity: 0,
    deployedProgramIdentity: 0,
    deployedExecutableContentIdentity: 0,
    deployedExecutableObservationAtomic: false,
    deployedNormalizedRuntimeConfigIdentity: 0,
    deployedBackendPipelineUuid: 0,
    deployedBackendCoreVersion: 0,
    deployedRuntimeIdentity: STOCK_RUNTIME,
    ledgerBackendPipelineUuid: 0,
    ledgerBackendCoreVersion: 0,
    ledgerBackendIdentityTrusted: false,
    runtimeVersionOverridePresent: false,
    platformCompilerOverridePresent: false,

    deploymentIdentityKeyShared: true,
    keyedIdentitiesAuthenticated: true,
    rawCompilerHashPersisted: false,
    controlDurableGeneration: 0,
    controlDurableManifestIdentity: 0,
    controlPriorProgramIdentity: 0,
    controlDurableBackendPipelineUuid: 0,
    controlDurableBackendCoreVersion: 0,
    controlDurableBackendIdentityTrusted: false,
    controlTargetGeneration: 1,
    controlTargetManifestIdentity: 1,
    controlTargetProgramIdentity: 1,
    controlBackendIdentity: ControlBackendMissing,
    controlBackendExecutableContentIdentity: 0,
    controlBackendExecutableObservationAtomic: false,
    controlBackendNormalizedRuntimeConfigIdentity: 0,
    controlBackendPipelineUuid: 0,
    controlBackendCoreVersion: 0,
    controlCausalPipelineUuid: 0,
    controlCausalCoreVersion: 0,
    controlDeployResponseCausal: false,
    controlDesiredBodyCausallyReasserted: false,
    controlBackendRunning: false,
    controlBackendPaused: false,
    controlStartPausedRequested: false,
    controlStartMutationIssued: false,
    controlStartResponseUncertain: false,
    controlStartRetryRecovered: false,
    physicalOwner:
      PHYSICAL_PIPELINE_IDS.mapBy(_ => PhysicalUnowned),
    controlPriorPhysicalIds: Set(),
    controlTargetPhysicalIds: Set(0),
    connectorSlotsPresent:
      PHYSICAL_PIPELINE_IDS.mapBy(_ => false),
    connectorRowsPresent:
      PHYSICAL_PIPELINE_IDS.mapBy(_ => false),
    resetDestructiveAcknowledged: false,
    controlStartAcknowledged: false,
    decommissionDestructiveAcknowledged: false,
    verifiedResetCompleted: false,
    resetMayBePartial: false,
    resnapshotTokenPresent: false,
    resnapshotTokenAuthenticationValid: false,
    tokenPriorProgramRevalidated: false,
    tokenPriorGeneration: 0,
    tokenPriorManifestIdentity: 0,
    tokenPriorProgramIdentity: 0,
    tokenPriorCompiledProgramIdentity: 0,
    tokenPriorPhysicalIds: Set(),
    tokenTargetGeneration: 0,
    tokenTargetManifestIdentity: 0,
    tokenTargetProgramIdentity: 0,
    tokenTargetPhysicalIds: Set(),
    pipelineNameTombstoned: false,
    sharedReadLeases: 0,
    exclusiveMutationLease: false,
    controlLiveValidationRevision: -1,
    lastPreparedReadGeneration: 0,
    lastPreparedReadAdmitted: false,
    sharedLockLedgerSameConnectable: true,
    lastPreparedReadUsedLockSession: false,
    httpReadTimeoutFinitePositive: true,
    httpConnectTimeoutFinitePositive: true,
    subscriptionReadInFlight: false,
    subscriptionReadOwnsSharedLease: false,
    subscriptionReadExpectedGeneration: 0,
    subscriptionReadPreProbeExact: false,
    subscriptionReadBatchBuffered: false,
    subscriptionReadPostProbeExact: false,
    subscriptionReadBatchDelivered: false,
    subscriptionReadBatchDiscarded: false,
    preparedDataCallbackExpectedGeneration: 0,
    preparedDataCallbackResultBuffered: false,
    preparedDataCallbackPostProbeExact: false,
    preparedDataCallbackResultDelivered: false,
    preparedDataCallbackResultDiscarded: false,
    pendingTargetBackendObservedBeforeReassert: false,
    decommissionCommitOutcomeUncertain: false,
    decommissionRetryObservedCommittedTombstone: false,

    controlObservationRevision: 0,
    ledgerOwnershipTableId: 0,
    inspectionReaderOwnershipTableId: 0,
    planCompleted: false,
    planObservedRevision: -1,
    planMutationFree: true,
    planExecutedSetupDdl: false,
    planResnapshotBlocked: false,
    inspectionCompleted: false,
    inspectionDisposition: InspectionNotRun,
    inspectionReason: InspectionNoReason,
    inspectionObservedRevision: -1,
    inspectionMutationFree: true,
    inspectionAuthoritative: false,
    applyRevalidationObservedRevision: -1,
    observerFailureObserved: false,
    observerChangedOperationOutcome: false,
    controllerBodyErrorActive: false,
    controllerCleanupErrorObserved: false,
    controllerPrimaryBodyErrorPreserved: true,
    controllerLifecycleErrorDetached: true,
    controllerDriverDetailExposed: false,
    controllerAdvisoryStateUncertain: false,
    controllerConnectionInvalidated: false,
    controllerKnownLockContention: false,

    sessionIdentity: FactUnknown,
    postgresIdentityObservable: TABLES.mapBy(_ => true),
    manifestPostgresIdentity: INITIAL_POSTGRES_IDENTITIES,
    observedPostgresIdentity: INITIAL_POSTGRES_IDENTITIES,
    replicaIdentityFull: TABLES.mapBy(_ => FactUnknown),
    dedicatedPublication: TABLES.mapBy(_ => FactUnknown),
    truncateGuardInstalled: TABLES.mapBy(_ => false),
    sourceTruncateApplied: false,
    lastTruncateAttemptGuarded: false,
    e2eDatabaseResetAckAccepted: false,
    e2eDatabaseSentinelPreexisting: false,
    e2eDatabaseSentinelMatches: false,
    e2eRunLeaseHeld: false,
    e2eDatabaseResetAdmitted: false,

    pg: EMPTY_DATABASE,
    txOpen: CLIENTS.mapBy(_ => false),
    txFailed: CLIENTS.mapBy(_ => false),
    txStaged: CLIENTS.mapBy(_ => List()),
    committedTxid: 0,
    sourcePosition: TABLES.mapBy(_ => 0),

    sourceQueues: EMPTY_SOURCE_QUEUES,
    connectorCursor: TABLES.mapBy(_ => -1),
    connectorWalAvailable: TABLES.mapBy(_ => false),
    snapshotRequired: TABLES.mapBy(_ => true),
    snapshotInProgress: TABLES.mapBy(_ => false),
    snapshotCaptured: TABLES.mapBy(_ => false),
    snapshotBoundary: TABLES.mapBy(_ => -1),
    snapshotImage: TABLES.mapBy(_ => EMPTY_DATABASE),

    engine: EMPTY_DATABASE,
    hasLastApplied: TABLES.mapBy(_ => false),
    lastApplied: TABLES.mapBy(_ => EMPTY_SOURCE_BATCH),
    viewTotals: ZERO_TOTALS,

    outputSequence: 0,
    subscriberActive: NO_ACTIVE_SUBSCRIBERS,
    subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
    subscriberMode: SUBSCRIBERS.mapBy(_ => Reliable),
    subscriberSurface:
      SUBSCRIBERS.mapBy(_ => InternalService),
    subscriberNeedsResync: SUBSCRIBERS.mapBy(_ => false),
    subscriberCursor: SUBSCRIBERS.mapBy(_ => -1),
    subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
    upstreamSenderActive: false,
    upstreamSenderOwner: -1,
    upstreamSenderMaxBatches: 0,
    upstreamSenderBatches: 0,
    upstreamTerminalEmitted: false,
    upstreamTerminalKind: End,
    upstreamTerminalLossless: false,
    upstreamTerminationCause: CleanEof,
    upstreamCompletedByLimit: false,
    upstreamConcurrentSenderRejected: false,

    queryOK: CLIENTS.mapBy(_ => false),
    queryCustomerCursor: CLIENTS.mapBy(_ => -1),
    queryOrderCursor: CLIENTS.mapBy(_ => -1),
    queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
    queryAfterKey: CLIENTS.mapBy(_ => -1),
    queryKeys: CLIENTS.mapBy(_ => List()),
    queryLookaheadKeys: CLIENTS.mapBy(_ => List()),
    queryDuplicateViewKeyObserved:
      CLIENTS.mapBy(_ => false),
    queryDuplicateViewKeyRejected:
      CLIENTS.mapBy(_ => false),
    lastError: NoError,
  }

  var state: System

  pure def runtimeIdentityOK(identity) =
    identity.in(RUNTIME_IDENTITIES)
      and identity.version > 0
      and identity.revision >= 0
      and identity.buildId > 0
      and identity.platform > 0
      and (
        identity.imageDigestPresent
          or identity.imageDigest == 0
      )

  // Required fields always compare exactly. Digest comparison is conditional
  // on the manifest expectation, not on whether the runtime observed one.
  pure def runtimeIdentityMatchesExpected(expected, observed) = and {
    expected.version == observed.version,
    expected.revision == observed.revision,
    expected.buildId == observed.buildId,
    expected.platform == observed.platform,
    not(expected.imageDigestPresent)
      or and {
        observed.imageDigestPresent,
        expected.imageDigest == observed.imageDigest,
      },
  }

  // Probe consistency is intentionally weaker than deployment qualification.
  // The diagnostic overlay and the hypothetical future runtime may both
  // compile the endpoint-generation probe; only the latter can appear in a
  // non-empty future qualification fixture.
  pure def pinnedCapabilityObservationOK(identity, capability) =
    (capability == CdcVerified)
      .implies(identity.in(Set(
        CDC_RUNTIME,
        ATOMIC_CDC_RUNTIME,
        QUALIFIED_RUNTIME,
        UNATTESTED_RUNTIME
      )))

  pure def runtimeInActiveQualificationRegistry(s, identity) =
    match s.runtimeQualificationRegistry {
      | AlphaEmptyQualificationRegistry =>
          identity.in(ALPHA_QUALIFIED_RUNTIME_IDENTITIES)
      | FutureQualifiedFixtureRegistry =>
          identity.in(FUTURE_QUALIFIED_RUNTIME_IDENTITIES)
    }

  // Qualification is computed independently from probe compilation. The
  // expected manifest may omit its digest, but qualification still looks up
  // the complete observed identity (including its digest) in the exact
  // registry. Known-broken identity always wins over registry membership, so
  // a bad digest can never be accidentally admitted by adding it to a
  // registry.
  pure def expectedRuntimeQualification(s) =
    if (not(s.runtimeIdentityBound))
      QualificationUnknownRuntime
    else if (not(runtimeIdentityMatchesExpected(
      s.runtimeIdentity,
      s.observedRuntimeIdentity
    )))
      QualificationIdentityMismatch
    else if (
      s.observedRuntimeIdentity
        .in(KNOWN_BROKEN_RUNTIME_IDENTITIES)
    )
      QualificationKnownBroken
    else if (s.nativeCdcCapability != CdcVerified)
      QualificationProbeFailed
    else if (not(s.observedRuntimeIdentity.imageDigestPresent))
      QualificationUnknownRuntime
    else if (
      runtimeInActiveQualificationRegistry(
        s,
        s.observedRuntimeIdentity
      )
    )
      QualificationQualified
    else
      QualificationUnqualifiedRuntime

  pure def runtimeQualificationAdmits(s) = and {
    expectedRuntimeQualification(s)
      == QualificationQualified,
    runtimeInActiveQualificationRegistry(
      s,
      s.observedRuntimeIdentity
    ),
    not(
      s.observedRuntimeIdentity
        .in(KNOWN_BROKEN_RUNTIME_IDENTITIES)
    ),
    runtimeIdentityMatchesExpected(
      s.runtimeIdentity,
      s.observedRuntimeIdentity
    ),
  }

  pure def deploymentEnvironmentOverridesAbsent(s) = and {
    not(s.runtimeVersionOverridePresent),
    not(s.platformCompilerOverridePresent),
  }

  pure def felderaHttpTimeoutsAdmissible(s) = and {
    s.httpReadTimeoutFinitePositive,
    s.httpConnectTimeoutFinitePositive,
  }

  pure def stateStoreAdmissible(s) = and {
    or {
      s.connectorStateStore == StoreReady,
      s.connectorStateStore == StoreSchemaPrepared,
      s.connectorStateStore == StoreMissing,
    },
    s.connectorDdlPrivilege == DdlGranted,
  }

  pure def deploymentIdentitiesAdmissible(s) = and {
    s.deploymentIdentityKeyShared,
    s.keyedIdentitiesAuthenticated,
    not(s.rawCompilerHashPersisted),
    deploymentEnvironmentOverridesAbsent(s),
    pinnedRuntimeConfigurationExact(s),
    s.controlTargetManifestIdentity.in(KEYED_IDENTITIES),
    s.controlTargetManifestIdentity > 0,
    s.controlTargetProgramIdentity.in(KEYED_IDENTITIES),
    s.controlTargetProgramIdentity > 0,
  }

  // PgViewKit derives the complete pinned 0.324 RuntimeConfig object locally,
  // submits that object explicitly, and compares the observed root by exact
  // equality. There is no server-default wildcard: an extra, missing, or
  // changed default is a different identity.
  pure def pinnedRuntimeConfigurationExact(s) = and {
    s.runtimeConfigDerivedLocally,
    s.runtimeConfigSubmittedExplicitly,
    s.desiredNormalizedRuntimeConfigIdentity
      == PINNED_NORMALIZED_RUNTIME_CONFIG,
    s.submittedNormalizedRuntimeConfigIdentity
      == s.desiredNormalizedRuntimeConfigIdentity,
  }

  pure def deployedRuntimeConfigurationExact(s) = and {
    pinnedRuntimeConfigurationExact(s),
    s.deployedNormalizedRuntimeConfigIdentity
      == s.desiredNormalizedRuntimeConfigIdentity,
  }

  pure def durableBackendIdentityPresent(s) = and {
    s.ledgerBackendIdentityTrusted,
    s.ledgerBackendPipelineUuid > 0,
    s.ledgerBackendCoreVersion > 0,
  }

  pure def deployedBackendIdentityMatchesLedger(s) = and {
    durableBackendIdentityPresent(s),
    s.deployedBackendPipelineUuid
      == s.ledgerBackendPipelineUuid,
    s.deployedBackendCoreVersion
      == s.ledgerBackendCoreVersion,
  }

  // A pre-amendment row has no identity authority. It cannot be upgraded in
  // place by asking for a higher generation; only an explicit out-of-band
  // maintenance migration/reset can establish a fresh trusted admission.
  pure def durableLedgerBackendIdentityAdmissible(s) =
    s.ledgerGeneration == 0
      or durableBackendIdentityPresent(s)

  pure def controlDurableBackendIdentityPresent(s) = and {
    s.controlDurableBackendIdentityTrusted,
    s.controlDurableBackendPipelineUuid > 0,
    s.controlDurableBackendCoreVersion > 0,
  }

  pure def controlBackendIdentityMatchesDurable(s) = and {
    controlDurableBackendIdentityPresent(s),
    s.controlBackendPipelineUuid
      == s.controlDurableBackendPipelineUuid,
    s.controlBackendCoreVersion
      == s.controlDurableBackendCoreVersion,
  }

  pure def controlBackendIdentityMatchesCausalTarget(s) = and {
    s.controlDeployResponseCausal,
    s.controlDesiredBodyCausallyReasserted,
    s.controlCausalPipelineUuid > 0,
    s.controlCausalCoreVersion > 0,
    s.controlBackendPipelineUuid == s.controlCausalPipelineUuid,
    s.controlBackendCoreVersion == s.controlCausalCoreVersion,
  }

  pure def controlBackendAtRequestedStartState(s) =
    if (s.controlStartPausedRequested)
      s.controlBackendPaused
    else
      s.controlBackendRunning

  pure def controlBackendContentMatchesClassifiedIdentity(s) =
    match s.controlBackendIdentity {
      | ControlBackendMissing =>
          and {
            s.controlBackendExecutableContentIdentity == 0,
            not(s.controlBackendExecutableObservationAtomic),
            s.controlBackendNormalizedRuntimeConfigIdentity == 0,
            s.controlBackendPipelineUuid == 0,
            s.controlBackendCoreVersion == 0,
          }
      | ControlBackendPrior =>
          and {
            s.controlBackendExecutableObservationAtomic,
            s.controlBackendExecutableContentIdentity
              == s.controlPriorProgramIdentity,
            s.controlBackendNormalizedRuntimeConfigIdentity
              == s.desiredNormalizedRuntimeConfigIdentity,
          }
      | ControlBackendTarget =>
          and {
            s.controlBackendExecutableObservationAtomic,
            s.controlBackendExecutableContentIdentity
              == s.controlTargetProgramIdentity,
            s.controlBackendNormalizedRuntimeConfigIdentity
              == s.desiredNormalizedRuntimeConfigIdentity,
          }
      | ControlBackendUnrelated => false
    }

  // Content and tags do not defeat ABA. Every fence over a durable admission
  // additionally compares the immutable UUID and exact core version. A pending
  // target can authorize ledger commit only from the direct response to the
  // exact PUT issued by this attempt.
  pure def controlBackendExecutableMatchesClassifiedIdentity(s) = and {
    controlBackendContentMatchesClassifiedIdentity(s),
    match s.controlBackendIdentity {
      | ControlBackendMissing => true
      | ControlBackendPrior =>
          controlBackendIdentityMatchesDurable(s)
      | ControlBackendTarget =>
          controlBackendIdentityMatchesCausalTarget(s)
      | ControlBackendUnrelated => false
    },
  }

  // Apply is allowed to observe an exact stopped pending target after an
  // uncertain earlier attempt, but that observation is never commit authority.
  // deployControlTargetBackend must reassert the complete desired body and
  // replace these observed values with a fresh causal response.
  pure def controlBackendEligibleForCausalReassert(s) = and {
    controlBackendContentMatchesClassifiedIdentity(s),
    match s.controlBackendIdentity {
      | ControlBackendMissing => true
      | ControlBackendPrior =>
          controlBackendIdentityMatchesDurable(s)
      | ControlBackendTarget =>
          and {
            s.controlBackendPipelineUuid > 0,
            s.controlBackendCoreVersion > 0,
          }
      | ControlBackendUnrelated => false
    },
  }

  pure def physicalIdsClean(s, ids) =
    ids.forall(pipelineId => and {
      pipelineId.in(PHYSICAL_PIPELINE_IDS),
      not(s.connectorSlotsPresent.get(pipelineId)),
      not(s.connectorRowsPresent.get(pipelineId)),
    })

  pure def targetOwnershipAvailable(s) =
    s.controlTargetPhysicalIds.forall(pipelineId =>
      s.physicalOwner.get(pipelineId)
        != PhysicalOwnedByForeign
    )

  pure def ownershipAfterTargetCommit(s) =
    PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
      if (pipelineId.in(s.controlTargetPhysicalIds))
        PhysicalOwnedByCurrent
      else if (
        pipelineId.in(s.controlPriorPhysicalIds)
          and s.physicalOwner.get(pipelineId)
            == PhysicalOwnedByCurrent
      )
        PhysicalUnowned
      else
        s.physicalOwner.get(pipelineId)
    )

  pure def resnapshotTokenWellFormed(s) = and {
    s.resnapshotTokenPresent,
    s.resnapshotTokenAuthenticationValid,
    s.tokenPriorProgramRevalidated,
    s.deploymentIdentityKeyShared,
    s.keyedIdentitiesAuthenticated,
    s.verifiedResetCompleted,
    s.tokenPriorGeneration.in(GENERATIONS),
    s.tokenPriorGeneration > 0,
    s.tokenPriorManifestIdentity.in(KEYED_IDENTITIES),
    s.tokenPriorManifestIdentity > 0,
    s.tokenPriorProgramIdentity.in(KEYED_IDENTITIES),
    s.tokenPriorProgramIdentity > 0,
    s.tokenPriorCompiledProgramIdentity
      == s.tokenPriorProgramIdentity,
    s.tokenPriorPhysicalIds.size() > 0,
    s.tokenTargetGeneration.in(GENERATIONS),
    s.tokenTargetGeneration > 0,
    s.tokenTargetManifestIdentity.in(KEYED_IDENTITIES),
    s.tokenTargetManifestIdentity > 0,
    s.tokenTargetProgramIdentity.in(KEYED_IDENTITIES),
    s.tokenTargetProgramIdentity > 0,
    s.tokenTargetPhysicalIds.size() > 0,
  }

  pure def resnapshotTokenMatchesTransition(s) = and {
    resnapshotTokenWellFormed(s),
    s.tokenPriorGeneration == s.controlDurableGeneration,
    s.tokenPriorManifestIdentity
      == s.controlDurableManifestIdentity,
    s.tokenPriorProgramIdentity
      == s.controlPriorProgramIdentity,
    s.tokenPriorPhysicalIds == s.controlPriorPhysicalIds,
    s.tokenTargetGeneration == s.controlTargetGeneration,
    s.tokenTargetManifestIdentity
      == s.controlTargetManifestIdentity,
    s.tokenTargetProgramIdentity
      == s.controlTargetProgramIdentity,
    s.tokenTargetPhysicalIds == s.controlTargetPhysicalIds,
  }

  pure def resnapshotTokenMatchesTarget(s) = and {
    resnapshotTokenWellFormed(s),
    s.tokenTargetGeneration == s.controlTargetGeneration,
    s.tokenTargetManifestIdentity
      == s.controlTargetManifestIdentity,
    s.tokenTargetProgramIdentity
      == s.controlTargetProgramIdentity,
    s.tokenTargetPhysicalIds == s.controlTargetPhysicalIds,
  }

  pure def resetForResnapshotAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    s.resetDestructiveAcknowledged,
    not(s.pipelineNameTombstoned),
    s.controlDurableGeneration > 0,
    s.controlTargetGeneration.in(Set(
      s.controlDurableGeneration,
      s.controlDurableGeneration + 1
    )),
    (s.controlTargetGeneration == s.controlDurableGeneration)
      .implies(
        s.controlTargetManifestIdentity
          == s.controlDurableManifestIdentity
      ),
    s.controlBackendIdentity.in(Set(
      ControlBackendMissing,
      ControlBackendPrior,
      ControlBackendTarget
    )),
    controlBackendExecutableMatchesClassifiedIdentity(s),
    not(s.controlBackendRunning),
    not(s.controlBackendPaused),
    targetOwnershipAvailable(s),
    physicalIdsClean(
      s,
      s.controlTargetPhysicalIds
        .filter(pipelineId =>
          not(pipelineId.in(s.controlPriorPhysicalIds))
        )
    ),
  }

  pure def controlApplyAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    deploymentIdentitiesAdmissible(s),
    controlBackendEligibleForCausalReassert(s),
    not(s.pipelineNameTombstoned),
    targetOwnershipAvailable(s),
    physicalIdsClean(s, s.controlTargetPhysicalIds),
    if (s.controlDurableGeneration == 0)
      s.controlTargetGeneration == 1
    else
      and {
        s.controlTargetGeneration
          == s.controlDurableGeneration + 1,
        resnapshotTokenMatchesTransition(s),
      },
  }

  pure def controlStartAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    deploymentIdentitiesAdmissible(s),
    controlBackendExecutableMatchesClassifiedIdentity(s),
    not(s.pipelineNameTombstoned),
    s.controlStartAcknowledged,
    s.controlDurableGeneration == s.controlTargetGeneration,
    s.controlDurableManifestIdentity
      == s.controlTargetManifestIdentity,
    s.controlBackendIdentity == ControlBackendPrior,
    not(s.controlBackendRunning),
    not(s.controlBackendPaused),
    physicalIdsClean(s, s.controlPriorPhysicalIds),
    (s.controlTargetGeneration == 1)
      or resnapshotTokenMatchesTarget(s),
  }

  pure def controlResumeAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    postgresObservedIdentityMatchesManifest(s),
    deploymentIdentitiesAdmissible(s),
    controlBackendExecutableMatchesClassifiedIdentity(s),
    not(s.pipelineNameTombstoned),
    s.controlDurableGeneration == s.controlTargetGeneration,
    s.controlDurableManifestIdentity
      == s.controlTargetManifestIdentity,
    s.controlPriorProgramIdentity
      == s.controlTargetProgramIdentity,
    s.controlBackendIdentity == ControlBackendPrior,
    not(s.controlBackendRunning),
    s.controlBackendPaused,
  }

  pure def controlDecommissionAdmissible(s) = and {
    s.exclusiveMutationLease,
    s.sharedReadLeases == 0,
    s.controlLiveValidationRevision
      == s.controlObservationRevision,
    postgresObservedIdentityMatchesManifest(s),
    deploymentIdentitiesAdmissible(s),
    controlBackendExecutableMatchesClassifiedIdentity(s),
    s.decommissionDestructiveAcknowledged,
    s.controlDurableGeneration > 0,
    not(s.pipelineNameTombstoned),
    s.controlBackendIdentity.in(Set(
      ControlBackendPrior,
      ControlBackendMissing
    )),
    not(s.controlBackendRunning),
    not(s.controlBackendPaused),
  }

  pure def preparedReadAdmissible(s, generation) = and {
    s.sharedReadLeases > 0,
    not(s.exclusiveMutationLease),
    deploymentIdentitiesAdmissible(s),
    not(s.pipelineNameTombstoned),
    generation == s.controlDurableGeneration,
    s.controlDurableGeneration > 0,
    s.controlBackendIdentity == ControlBackendPrior,
    controlBackendExecutableMatchesClassifiedIdentity(s),
    s.controlPriorPhysicalIds.forall(pipelineId =>
      s.physicalOwner.get(pipelineId)
        == PhysicalOwnedByCurrent
    ),
  }

  // Exact prepared status may observe a stopped admission. Data callbacks add
  // the concrete facade's independent serving-state check, so reset-before-
  // transition failures cannot execute a snapshot against a stopped backend.
  pure def preparedDataReadAdmissible(s, generation) = and {
    preparedReadAdmissible(s, generation),
    s.controlBackendRunning or s.controlBackendPaused,
  }

  // Subscription probes are stricter than snapshot probes: both the pre-read
  // and post-read observations require RUNNING and finite client transport
  // bounds. The socket read itself is deliberately outside this predicate's
  // shared lease.
  pure def preparedSubscriptionReadAdmissible(s, generation) = and {
    preparedReadAdmissible(s, generation),
    s.controlBackendRunning,
    felderaHttpTimeoutsAdmissible(s),
  }

  // The live positive harness uses fixed database objects. Reset authority is
  // independent from pipeline deletion: one serialized run must hold the
  // lease, present the exact reset acknowledgement, and match an
  // operator-provisioned sentinel that existed before the test began.
  pure def e2eDatabaseResetAdmissible(s) = and {
    s.e2eRunLeaseHeld,
    s.e2eDatabaseResetAckAccepted,
    s.e2eDatabaseSentinelPreexisting,
    s.e2eDatabaseSentinelMatches,
  }

  pure def e2eRunCanBegin(s) =
    not(s.e2eRunLeaseHeld)

  pure def postgresObservedIdentityOK(identity) = and {
    identity.systemIdentifier > 0,
    identity.timelineId > 0,
    identity.databaseOid > 0,
    identity.tableOid > 0,
    identity.publicationOid > 0,
  }

  pure def postgresObservedIdentityMatchesManifest(s) =
    TABLES.forall(table => and {
      s.postgresIdentityObservable.get(table),
      postgresObservedIdentityOK(
        s.manifestPostgresIdentity.get(table)
      ),
      postgresObservedIdentityOK(
        s.observedPostgresIdentity.get(table)
      ),
      s.observedPostgresIdentity.get(table)
        == s.manifestPostgresIdentity.get(table),
    })

  // dedicatedPublication is the finite aggregate of the concrete facts:
  // source exists and is an ordinary table, schema USAGE/table SELECT/RLS are
  // safe, the publication exists, contains exactly this table by explicit
  // relation membership, has zero pg_publication_namespace rows, has no row
  // filter or column list, is not FOR ALL TABLES, and publishes
  // insert/update/delete. Unknown or failed component facts map to non-verified.
  pure def strictPostgresPreflightAdmissible(s) = and {
    s.sessionIdentity == FactVerified,
    postgresObservedIdentityMatchesManifest(s),
    TABLES.forall(table => and {
      s.replicaIdentityFull.get(table) == FactVerified,
      s.dedicatedPublication.get(table) == FactVerified,
      s.truncateGuardInstalled.get(table),
    }),
  }

  // This boolean pair is the finite abstraction of immutable compiler
  // provenance plus exact connector admission: no raw source/view DDL or
  // prelude/epilogue SQL, exactly one uniquely named postgres_cdc_input
  // connector per source, unique bindings, and no view/output connector.
  pure def compiledDeploymentContractAdmissible(s) = and {
    s.structuredRelationProvenance,
    s.exactSourceConnectorContract,
    s.desiredCompiledSchemaVersion == s.sourceSchemaVersion,
    not(s.sourceContractChangePending)
      or s.desiredGeneration > s.sourceContractGenerationFloor,
  }

  pure def nativeCdcPrerequisites(s) = and {
    s.runtimeIdentityBound,
    runtimeIdentityMatchesExpected(
      s.runtimeIdentity,
      s.observedRuntimeIdentity
    ),
    pinnedCapabilityObservationOK(
      s.observedRuntimeIdentity,
      s.nativeCdcCapability
    ),
    s.nativeCdcCapability == CdcVerified,
    runtimeQualificationAdmits(s),
    strictPostgresPreflightAdmissible(s),
    stateStoreAdmissible(s),
  }

  pure def validationCanPass(s) = and {
    compiledDeploymentContractAdmissible(s),
    pinnedRuntimeConfigurationExact(s),
    deploymentEnvironmentOverridesAbsent(s),
    not(s.generationResnapshotRequired)
      or s.generationResnapshotAcknowledged,
    nativeCdcPrerequisites(s),
    s.preflightEvidenceBound,
    s.alphaReleaseGate == AlphaAccepted,
  }

  pure def expectedValidation(s) =
    if (not(compiledDeploymentContractAdmissible(s)))
      ValidationBlockedDeploymentContract
    else if (not(pinnedRuntimeConfigurationExact(s)))
      ValidationBlockedDeploymentContract
    else if (not(deploymentEnvironmentOverridesAbsent(s)))
      ValidationBlockedRuntimeOverride
    else if (
      s.generationResnapshotRequired
        and not(s.generationResnapshotAcknowledged)
    )
      ValidationBlockedResnapshotAcknowledgement
    else if (not(s.runtimeIdentityBound))
      ValidationBlockedCdcUnknown
    else if (
      expectedRuntimeQualification(s)
        == QualificationIdentityMismatch
    )
      ValidationBlockedRuntimeIdentity
    else if (s.nativeCdcCapability == CdcUnknown)
      ValidationBlockedCdcUnknown
    else if (s.nativeCdcCapability == CdcAuthFailed)
      ValidationBlockedCdcAuthFailed
    else if (s.nativeCdcCapability == CdcUnsupported)
      ValidationBlockedCdcUnsupported
    else if (
      expectedRuntimeQualification(s)
        != QualificationQualified
    )
      ValidationBlockedRuntimeQualification
    else if (s.sessionIdentity != FactVerified)
      ValidationBlockedSessionIdentity
    else if (not(postgresObservedIdentityMatchesManifest(s)))
      ValidationBlockedPostgresPhysicalIdentity
    else if (
      TABLES.exists(table =>
        s.replicaIdentityFull.get(table) != FactVerified
      )
    )
      ValidationBlockedReplicaIdentity
    else if (
      TABLES.exists(table =>
        s.dedicatedPublication.get(table) != FactVerified
      )
    )
      ValidationBlockedPublication
    else if (
      TABLES.exists(table =>
        not(s.truncateGuardInstalled.get(table))
      )
    )
      ValidationBlockedTruncateGuard
    else if (s.connectorStateStore == StoreUnknown)
      ValidationBlockedStoreUnknown
    else if (s.connectorDdlPrivilege == DdlDenied)
      ValidationBlockedDdl
    else if (s.connectorDdlPrivilege == DdlUnknown)
      ValidationBlockedStoreMissing
    else if (not(s.preflightEvidenceBound))
      ValidationBlockedPreflightEvidence
    else if (s.alphaReleaseGate == AlphaClosed)
      ValidationBlockedAlpha
    else
      ValidationPassed

  pure def validationError(s) =
    if (not(compiledDeploymentContractAdmissible(s)))
      DeploymentContractRejected
    else if (not(pinnedRuntimeConfigurationExact(s)))
      DeploymentContractRejected
    else if (not(deploymentEnvironmentOverridesAbsent(s)))
      RuntimeOverrideRejected
    else if (
      s.generationResnapshotRequired
        and not(s.generationResnapshotAcknowledged)
    )
      ResnapshotAcknowledgementRequired
    else if (not(s.runtimeIdentityBound))
      NativeCdcUnknown
    else if (
      expectedRuntimeQualification(s)
        == QualificationIdentityMismatch
    )
      RuntimeIdentityMismatch
    else if (s.nativeCdcCapability == CdcUnknown)
      NativeCdcUnknown
    else if (s.nativeCdcCapability == CdcAuthFailed)
      NativeCdcAuthFailed
    else if (s.nativeCdcCapability == CdcUnsupported)
      NativeCdcUnsupported
    else if (
      expectedRuntimeQualification(s)
        != QualificationQualified
    )
      RuntimeCapabilityMissing
    else if (s.sessionIdentity != FactVerified)
      SessionIdentityMismatch
    else if (not(postgresObservedIdentityMatchesManifest(s)))
      PostgresPhysicalIdentityMismatch
    else if (
      TABLES.exists(table =>
        s.replicaIdentityFull.get(table) != FactVerified
      )
    )
      ReplicaIdentityNotFull
    else if (
      TABLES.exists(table =>
        s.dedicatedPublication.get(table) != FactVerified
      )
    )
      PublicationNotDedicated
    else if (
      TABLES.exists(table =>
        not(s.truncateGuardInstalled.get(table))
      )
    )
      TruncateGuardMissing
    else if (s.connectorStateStore == StoreUnknown)
      StateStoreUnknown
    else if (s.connectorDdlPrivilege == DdlDenied)
      StateStoreDdlDenied
    else if (s.connectorDdlPrivilege == DdlUnknown)
      StateStoreMissing
    else if (not(s.preflightEvidenceBound))
      PreflightEvidenceMissing
    else if (s.alphaReleaseGate == AlphaClosed)
      AlphaGateClosed
    else
      NoError

  pure def deploymentAdmitted(s) = and {
    s.programValidation == ValidationPassed,
    s.runtimeQualificationReason == QualificationQualified,
    validationCanPass(s),
    s.validatedRuntimeIdentity == s.runtimeIdentity,
    s.validatedSchemaVersion == s.sourceSchemaVersion,
    s.validatedGeneration == s.desiredGeneration,
    s.validatedManifestIdentity
      == s.desiredManifestIdentity,
  }

  pure def physicalIdListStrictlyIncreasing(ids) =
    ids.indices().forall(index =>
      index == 0
        or ids.nth(index - 1) < ids.nth(index)
    )

  // The advisory ledger reader orders rows by physical ID. Each row must carry
  // the logical ledger generation and keyed manifest identity; the boolean
  // abstracts that per-row equality without exposing the identities.
  pure def inspectionOwnershipInternallyConsistent(s) = and {
    physicalIdListStrictlyIncreasing(
      s.ledgerPostgresPhysicalIds
    ),
    s.ledgerOwnershipRowsConsistent,
    (s.ledgerGeneration == 0).implies(
      s.ledgerPostgresPhysicalIds.length() == 0
    ),
    (s.ledgerGeneration > 0).implies(
      s.ledgerPostgresPhysicalIds.length() > 0
    ),
  }

  pure def inspectionOwnershipExact(s) = and {
    inspectionOwnershipInternallyConsistent(s),
    s.ledgerPostgresPhysicalIds
      == s.desiredPostgresPhysicalIds,
  }

  pure def admittedDeployment(s) = and {
    s.deployed,
    s.deploymentEnabled,
    s.preflightRevalidated,
    deploymentAdmitted(s),
  }

  // ExecutableContentIdentity is the result of one atomic observation. The
  // pinned full runtime root is independently compared by exact equality:
  // PgViewKit locally materializes all 0.324 defaults and does not admit extra,
  // missing, or server-resolved runtime leaves.
  pure def backendUsableForIdempotentReuse(s) = and {
    s.deployed,
    s.status.in(Set(
      Stopped,
      Standby,
      Initializing,
      Bootstrapping,
      ConcurrentBootstrapping,
      Synchronizing,
      Replaying,
      Paused,
      Running,
      Suspended
    )),
    s.deployedGeneration == s.ledgerGeneration,
    s.deployedManifestIdentity
      == s.ledgerManifestIdentity,
    s.deployedRuntimeIdentity == s.ledgerRuntimeIdentity,
    s.deployedProgramIdentity == s.desiredProgramIdentity,
    s.deployedExecutableObservationAtomic,
    s.deployedExecutableContentIdentity
      == s.desiredProgramIdentity,
    deployedRuntimeConfigurationExact(s),
    deployedBackendIdentityMatchesLedger(s),
    inspectionOwnershipExact(s),
  }

  pure def expectedInspectionDisposition(s) =
    if (not(deploymentAdmitted(s)))
      InspectionBlocked
    else if (not(inspectionOwnershipInternallyConsistent(s)))
      InspectionDrift
    else if (s.desiredGeneration < s.ledgerGeneration)
      InspectionStale
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and s.desiredManifestIdentity
          != s.ledgerManifestIdentity
    )
      InspectionConflict
    else if (s.ledgerGeneration == 0 and not(s.deployed))
      InspectionApply
    else if (s.ledgerGeneration == 0 and s.deployed)
      InspectionDrift
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and not(inspectionOwnershipExact(s))
    )
      InspectionDrift
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and backendUsableForIdempotentReuse(s)
    )
      InspectionNoop
    else if (s.desiredGeneration > s.ledgerGeneration)
      InspectionApply
    else
      InspectionDrift

  pure def expectedInspectionReason(s) =
    if (not(deploymentAdmitted(s)))
      if (
        s.desiredCompiledSchemaVersion
          != s.sourceSchemaVersion
      )
        InspectionSchemaBlocked
      else if (
        not(s.runtimeIdentityBound)
          or not(runtimeIdentityMatchesExpected(
            s.runtimeIdentity,
            s.observedRuntimeIdentity
          ))
          or s.nativeCdcCapability != CdcVerified
          or not(runtimeQualificationAdmits(s))
      )
        InspectionRuntimeBlocked
      else if (
        not(strictPostgresPreflightAdmissible(s))
          or not(stateStoreAdmissible(s))
      )
        InspectionPreflightBlocked
      else
        InspectionRuntimeBlocked
    else if (not(inspectionOwnershipInternallyConsistent(s)))
      InspectionCdcOwnershipDrift
    else if (s.desiredGeneration < s.ledgerGeneration)
      InspectionGenerationStale
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and s.desiredManifestIdentity
          != s.ledgerManifestIdentity
    )
      InspectionGenerationConflict
    else if (s.ledgerGeneration == 0 and not(s.deployed))
      InspectionApplyAbsent
    else if (s.ledgerGeneration == 0 and s.deployed)
      InspectionBackendDrift
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and not(inspectionOwnershipExact(s))
    )
      InspectionCdcOwnershipDrift
    else if (
      s.desiredGeneration == s.ledgerGeneration
        and backendUsableForIdempotentReuse(s)
    )
      InspectionExactDeployment
    else if (
      s.ledgerGeneration == 0
        or s.desiredGeneration > s.ledgerGeneration
    )
      InspectionApplyAbsent
    else
      InspectionBackendDrift

  pure def connectorWatching(s, table) = and {
    admittedDeployment(s),
    s.connectorWalAvailable.get(table),
    or {
      s.snapshotInProgress.get(table),
      s.snapshotCaptured.get(table),
    },
  }

  pure def queueAfterCommit(s, table, txid, staged) = {
    val changes = changesForTable(staged, table)
    if (changes.length() == 0 or not(connectorWatching(s, table)))
      s.sourceQueues.get(table)
    else
      s.sourceQueues.get(table).append({
        table: table,
        position: txid,
        txid: txid,
        changes: changes,
      })
  }

  pure def positionAfterCommit(s, table, txid, staged) =
    if (hasChangesForTable(staged, table))
      txid
    else
      s.sourcePosition.get(table)

  pure def commitCanBeBuffered(s, table, staged) =
    not(
      connectorWatching(s, table)
        and hasChangesForTable(staged, table)
    )
      or s.sourceQueues.get(table).length() < MAX_SOURCE_QUEUE

  pure def allTablesReadyAfter(s, completingTable) =
    TABLES.forall(table =>
      if (table == completingTable)
        true
      else
        and {
          s.snapshotCaptured.get(table),
          not(s.snapshotRequired.get(table)),
          not(s.snapshotInProgress.get(table)),
          s.connectorWalAvailable.get(table),
        }
    )

  pure def dataEnvelope(sequence, table, position, totals) = {
    sequence: sequence,
    kind: Data,
    sourceTable: table,
    sourcePosition: position,
    snapshot: SnapshotUnknown,
    totals: totals,
  }

  pure def controlEnvelope(sequence, kind, totals) = {
    sequence: sequence,
    kind: kind,
    sourceTable: NO_TABLE,
    sourcePosition: -1,
    snapshot: SnapshotUnknown,
    totals: totals,
  }

  pure def reliableSubscribersCanAccept(s) =
    SUBSCRIBERS.forall(subscriber =>
      not(s.subscriberActive.get(subscriber))
        or s.subscriberEnding.get(subscriber)
        or s.subscriberNeedsResync.get(subscriber)
        or s.subscriberMode.get(subscriber) == Lossy
        or s.subscriberQueues.get(subscriber).length()
          < MAX_SUBSCRIBER_QUEUE
    )

  pure def publishDataQueues(s, sequence, table, position, totals) =
    SUBSCRIBERS.fold(s.subscriberQueues, (queues, subscriber) =>
      if (
        not(s.subscriberActive.get(subscriber))
          or s.subscriberEnding.get(subscriber)
          or s.subscriberNeedsResync.get(subscriber)
      )
        queues
      else if (
        s.subscriberMode.get(subscriber) == Lossy
          and queues.get(subscriber).length()
            >= MAX_SUBSCRIBER_QUEUE
      )
        queues.set(
          subscriber,
          List(controlEnvelope(sequence, Overflow, totals))
        )
      else
        queues.set(
          subscriber,
          queues.get(subscriber).append(
            dataEnvelope(sequence, table, position, totals)
          )
        )
    )

  pure def publishDataResyncFlags(s) =
    SUBSCRIBERS.fold(
      s.subscriberNeedsResync,
      (flags, subscriber) =>
        if (
          s.subscriberActive.get(subscriber)
            and not(s.subscriberEnding.get(subscriber))
            and not(s.subscriberNeedsResync.get(subscriber))
            and s.subscriberMode.get(subscriber) == Lossy
            and s.subscriberQueues.get(subscriber).length()
              >= MAX_SUBSCRIBER_QUEUE
        )
          flags.set(subscriber, true)
        else
          flags
    )

  pure def activeControlQueues(s, sequence, kind) =
    SUBSCRIBERS.fold(s.subscriberQueues, (queues, subscriber) =>
      if (s.subscriberActive.get(subscriber))
        queues.set(
          subscriber,
          List(controlEnvelope(
            sequence,
            kind,
            s.viewTotals
          ))
        )
      else
        queues
    )

  pure def activeResyncFlags(s) =
    SUBSCRIBERS.fold(
      s.subscriberNeedsResync,
      (flags, subscriber) =>
        if (s.subscriberActive.get(subscriber))
          flags.set(subscriber, true)
        else
          flags
    )

  pure def engineAfterTableHead(s, table) =
    applyBatch(
      s.engine,
      s.sourceQueues.get(table).head().changes
    )

  pure def tableCaughtUp(s, table) = and {
    s.snapshotCaptured.get(table),
    not(s.snapshotRequired.get(table)),
    not(s.snapshotInProgress.get(table)),
    s.connectorWalAvailable.get(table),
    s.sourceQueues.get(table).length() == 0,
    s.connectorCursor.get(table)
      == s.sourcePosition.get(table),
  }

  pure def canonicalV3SourceLockOrder(currentIds, targetIds) = {
    val hasZero = 0.in(currentIds) or 0.in(targetIds)
    val hasOne = 1.in(currentIds) or 1.in(targetIds)
    if (hasZero and hasOne)
      List(0, 1)
    else if (hasZero)
      List(0)
    else if (hasOne)
      List(1)
    else
      List()
  }

  pure def v3SourceLockOrderExact(s) =
    s.durableV3.sourceLockOrder
      == canonicalV3SourceLockOrder(
        s.durableV3.currentSourceIds,
        s.durableV3.targetSourceIds
      )

  pure def v3SourceLocksStrictlyIncrease(s) =
    s.durableV3.sourceLockOrder.indices().forall(index =>
      and {
        s.durableV3.sourceLockOrder.nth(index)
          .in(PHYSICAL_PIPELINE_IDS),
        index == 0
          or s.durableV3.sourceLockOrder.nth(index - 1)
            < s.durableV3.sourceLockOrder.nth(index),
      }
    )

  pure def v3RecoveryAuthorityCurrent(s) = and {
    s.durableV3.operationPresent,
    s.durableV3.recoveryInspectionPresent,
    s.durableV3.recoveryOperationId
      == s.durableV3.operationId,
    s.durableV3.recoveryOwnerEpoch
      == s.durableV3.ownerEpoch,
    s.durableV3.recoveryStateEpoch
      == s.durableV3.stateEpoch,
  }

  // This boolean is environmental evidence supplied by the recovery caller.
  // The package does not derive it from time or from the epoch tuple.
  pure def v3CrossProcessTakeoverAdmissible(s) = and {
    v3RecoveryAuthorityCurrent(s),
    s.durableV3.formerWorkerTerminationEstablished,
    s.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(s),
    v3SourceLocksStrictlyIncrease(s),
    s.durableV3.operationPhase
      != DurableOperationPoisoned,
  }

  pure def v3CompletionReceiptMatches(
    v3,
    operationId,
    kind,
    sourceGeneration,
    sourceManifestIdentity,
    sourceIds,
    targetGeneration,
    targetManifestIdentity,
    targetIds,
    result
  ) = and {
    operationId.in(DURABLE_OPERATION_IDS),
    v3.completionPresent.get(operationId),
    v3.completionKind.get(operationId) == kind,
    v3.completionSourceGeneration.get(operationId)
      == sourceGeneration,
    v3.completionSourceManifestIdentity.get(operationId)
      == sourceManifestIdentity,
    v3.completionSourceIds.get(operationId) == sourceIds,
    v3.completionTargetGeneration.get(operationId)
      == targetGeneration,
    v3.completionTargetManifestIdentity.get(operationId)
      == targetManifestIdentity,
    v3.completionTargetIds.get(operationId) == targetIds,
    v3.completionResult.get(operationId) == result,
  }

  pure def v3OperationShapeOK(v3) =
    if (v3.operationPresent)
      and {
        v3.operationId.in(DURABLE_OPERATION_IDS),
        v3.operationKind != DurableNoOperation,
        v3.operationPhase != DurableNoPhase,
        v3.operationCheckpoint != DurableNoCheckpoint,
        v3.ownerEpoch > 0,
        v3.stateEpoch > 0,
        v3.operationSourceIds.forall(id =>
          id.in(PHYSICAL_PIPELINE_IDS)
        ),
        match v3.operationKind {
          | DurableApply => and {
              v3.operationPhase.in(Set(
                DurableApplying,
                DurableOperationPoisoned
              )),
              v3.operationCheckpoint.in(Set(
                DurableIntentRecorded,
                DurableBackendVerified
              )),
            }
          | DurableResnapshot => and {
              v3.operationPhase.in(Set(
                DurableResetting,
                DurableApplying,
                DurableOperationPoisoned
              )),
              v3.operationCheckpoint.in(Set(
                DurableIntentRecorded,
                DurableResetVerified,
                DurableBackendVerified
              )),
            }
          | DurableDecommission => and {
              v3.operationPhase.in(Set(
                DurableDecommissioning,
                DurableOperationPoisoned
              )),
              v3.operationCheckpoint.in(Set(
                DurableIntentRecorded,
                DurableResetVerified,
                DurableBackendVerified
              )),
            }
          | DurableNoOperation => false
        },
      }
    else
      and {
        v3.operationId == 0,
        v3.operationKind == DurableNoOperation,
        v3.operationPhase == DurableNoPhase,
        v3.operationCheckpoint == DurableNoCheckpoint,
        v3.ownerEpoch == 0,
        v3.stateEpoch == 0,
        v3.operationSourceGeneration == 0,
        v3.operationSourceManifestIdentity == 0,
        v3.operationSourceIds.size() == 0,
      }

  val TypeOK = and {
    state.asyncSystem.databaseWorkerThreads == 0,
    state.asyncSystem.maxFelderaWorkers == 2,
    state.asyncSystem.felderaWorkers >= 0,
    state.asyncSystem.felderaWorkers
      <= state.asyncSystem.maxFelderaWorkers,
    state.asyncSystem.poolCapacity == 1,
    state.asyncSystem.controlCheckouts.in(Set(0, 1)),
    state.asyncSystem.controlSession.in(Set(1)),
    state.asyncSystem.lockSession.in(Set(0, 1)),
    state.asyncSystem.ledgerSession.in(Set(0, 1)),
    state.asyncSystem.schemaSession.in(Set(0, 1)),
    state.asyncSystem.preflightSession.in(Set(0, 1)),
    state.asyncSystem.stateReadSession.in(Set(0, 1)),
    state.asyncSystem.felderaMutationDispatches.in(Set(0, 1)),
    state.asyncSystem.maxUnary == 2,
    state.asyncSystem.unaryActive >= 0,
    state.asyncSystem.unaryActive
      <= state.asyncSystem.maxUnary,
    state.asyncSystem.maxSubscriptions == 1,
    state.asyncSystem.subscriptionsActive.in(Set(0, 1)),
    state.asyncSystem.executionPoolLeases >= 0,
    state.asyncSystem.executionPoolLeases <= 1,
    state.durableV3.targetGeneration.in(GENERATIONS),
    state.durableV3.targetGeneration > 0,
    state.durableV3.targetManifestIdentity.in(KEYED_IDENTITIES),
    state.durableV3.targetManifestIdentity > 0,
    state.durableV3.currentSourceIds.forall(id =>
      id.in(PHYSICAL_PIPELINE_IDS)
    ),
    state.durableV3.targetSourceIds.forall(id =>
      id.in(PHYSICAL_PIPELINE_IDS)
    ),
    state.durableV3.targetSourceIds.size() > 0,
    v3OperationShapeOK(state.durableV3),
    state.sourceSchemaVersion.in(Set(0, 1)),
    state.compiledSchemaVersion.in(Set(0, 1)),
    state.desiredCompiledSchemaVersion.in(Set(0, 1)),
    state.validatedSchemaVersion.in(Set(-1, 0, 1)),
    state.committedTxid.in(POSITIONS),
    state.outputSequence.in(SEQUENCES),
    state.desiredGeneration.in(GENERATIONS),
    state.desiredGeneration > 0,
    state.desiredManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.desiredManifestIdentity > 0,
    state.desiredProgramIdentity.in(PROGRAM_IDENTITIES),
    state.desiredProgramIdentity > 0,
    state.desiredNormalizedRuntimeConfigIdentity
      .in(NORMALIZED_RUNTIME_CONFIG_IDENTITIES),
    state.submittedNormalizedRuntimeConfigIdentity
      .in(NORMALIZED_RUNTIME_CONFIG_IDENTITIES),
    state.validatedGeneration.in(GENERATIONS),
    state.validatedManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.ledgerGeneration.in(GENERATIONS),
    state.ledgerManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.desiredPostgresPhysicalIds.length() > 0,
    state.desiredPostgresPhysicalIds.length()
      <= PHYSICAL_PIPELINE_IDS.size(),
    state.desiredPostgresPhysicalIds.indices().forall(index =>
      state.desiredPostgresPhysicalIds
        .nth(index)
        .in(PHYSICAL_PIPELINE_IDS)
    ),
    state.ledgerPostgresPhysicalIds.length()
      <= PHYSICAL_PIPELINE_IDS.size(),
    state.ledgerPostgresPhysicalIds.indices().forall(index =>
      state.ledgerPostgresPhysicalIds
        .nth(index)
        .in(PHYSICAL_PIPELINE_IDS)
    ),
    state.deployedGeneration.in(GENERATIONS),
    state.deployedManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.deployedProgramIdentity.in(PROGRAM_IDENTITIES),
    state.deployedExecutableContentIdentity
      .in(PROGRAM_IDENTITIES),
    state.deployedNormalizedRuntimeConfigIdentity
      .in(NORMALIZED_RUNTIME_CONFIG_IDENTITIES),
    state.deployedBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.deployedBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.ledgerBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.ledgerBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.pendingLedgerGeneration.in(GENERATIONS),
    state.pendingLedgerManifestIdentity.in(
      MANIFEST_IDENTITIES
    ),
    state.pendingProgramIdentity.in(PROGRAM_IDENTITIES),
    state.pendingBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.pendingBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.sourceContractGenerationFloor.in(GENERATIONS),
    state.controlObservationRevision.in(POSITIONS),
    state.controlObservationRevision >= 0,
    state.controlLiveValidationRevision.in(POSITIONS),
    state.ledgerOwnershipTableId.in(Set(0, 1, 2)),
    state.inspectionReaderOwnershipTableId.in(Set(0, 1, 2)),
    state.planObservedRevision.in(POSITIONS),
    state.inspectionObservedRevision.in(POSITIONS),
    state.applyRevalidationObservedRevision.in(POSITIONS),
    runtimeIdentityOK(state.runtimeIdentity),
    runtimeIdentityOK(state.observedRuntimeIdentity),
    runtimeIdentityOK(state.validatedRuntimeIdentity),
    runtimeIdentityOK(state.ledgerRuntimeIdentity),
    runtimeIdentityOK(state.deployedRuntimeIdentity),

    state.controlDurableGeneration.in(GENERATIONS),
    state.controlTargetGeneration.in(GENERATIONS),
    state.controlTargetGeneration > 0,
    state.controlDurableManifestIdentity.in(KEYED_IDENTITIES),
    state.controlPriorProgramIdentity.in(KEYED_IDENTITIES),
    state.controlTargetManifestIdentity.in(KEYED_IDENTITIES),
    state.controlTargetManifestIdentity > 0,
    state.controlTargetProgramIdentity.in(KEYED_IDENTITIES),
    state.controlTargetProgramIdentity > 0,
    state.controlBackendExecutableContentIdentity
      .in(KEYED_IDENTITIES),
    state.controlBackendNormalizedRuntimeConfigIdentity
      .in(NORMALIZED_RUNTIME_CONFIG_IDENTITIES),
    state.controlDurableBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.controlDurableBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.controlBackendPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.controlBackendCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.controlCausalPipelineUuid
      .in(FELDERA_PIPELINE_UUIDS),
    state.controlCausalCoreVersion
      .in(FELDERA_CORE_VERSIONS),
    state.physicalOwner.keys() == PHYSICAL_PIPELINE_IDS,
    state.controlPriorPhysicalIds
      .forall(_id => _id.in(PHYSICAL_PIPELINE_IDS)),
    state.controlTargetPhysicalIds
      .forall(_id => _id.in(PHYSICAL_PIPELINE_IDS)),
    state.connectorSlotsPresent.keys()
      == PHYSICAL_PIPELINE_IDS,
    state.connectorRowsPresent.keys()
      == PHYSICAL_PIPELINE_IDS,
    state.tokenPriorGeneration.in(GENERATIONS),
    state.tokenPriorManifestIdentity.in(KEYED_IDENTITIES),
    state.tokenPriorProgramIdentity.in(KEYED_IDENTITIES),
    state.tokenPriorCompiledProgramIdentity
      .in(KEYED_IDENTITIES),
    state.tokenPriorPhysicalIds
      .forall(_id => _id.in(PHYSICAL_PIPELINE_IDS)),
    state.tokenTargetGeneration.in(GENERATIONS),
    state.tokenTargetManifestIdentity.in(KEYED_IDENTITIES),
    state.tokenTargetProgramIdentity.in(KEYED_IDENTITIES),
    state.tokenTargetPhysicalIds
      .forall(_id => _id.in(PHYSICAL_PIPELINE_IDS)),
    state.sharedReadLeases >= 0,
    state.sharedReadLeases <= MAX_SHARED_READ_LEASES,
    state.lastPreparedReadGeneration.in(GENERATIONS),
    state.subscriptionReadExpectedGeneration.in(GENERATIONS),
    state.preparedDataCallbackExpectedGeneration.in(GENERATIONS),
    state.upstreamSenderOwner.in(Set(-1, 0, 1)),
    state.upstreamSenderMaxBatches.in(UPSTREAM_BATCH_LIMITS),
    state.upstreamSenderBatches.in(UPSTREAM_BATCH_LIMITS),

    state.postgresIdentityObservable.keys() == TABLES,
    state.manifestPostgresIdentity.keys() == TABLES,
    state.observedPostgresIdentity.keys() == TABLES,
    TABLES.forall(table => and {
      postgresObservedIdentityOK(
        state.manifestPostgresIdentity.get(table)
      ),
      postgresObservedIdentityOK(
        state.observedPostgresIdentity.get(table)
      ),
    }),
    state.replicaIdentityFull.keys() == TABLES,
    state.dedicatedPublication.keys() == TABLES,
    state.truncateGuardInstalled.keys() == TABLES,

    state.txOpen.keys() == CLIENTS,
    state.txFailed.keys() == CLIENTS,
    state.txStaged.keys() == CLIENTS,
    state.sourcePosition.keys() == TABLES,
    state.sourceQueues.keys() == TABLES,
    state.connectorCursor.keys() == TABLES,
    state.connectorWalAvailable.keys() == TABLES,
    state.snapshotRequired.keys() == TABLES,
    state.snapshotInProgress.keys() == TABLES,
    state.snapshotCaptured.keys() == TABLES,
    state.snapshotBoundary.keys() == TABLES,
    state.snapshotImage.keys() == TABLES,
    state.hasLastApplied.keys() == TABLES,
    state.lastApplied.keys() == TABLES,

    state.subscriberActive.keys() == SUBSCRIBERS,
    state.subscriberEnding.keys() == SUBSCRIBERS,
    state.subscriberMode.keys() == SUBSCRIBERS,
    state.subscriberSurface.keys() == SUBSCRIBERS,
    state.subscriberNeedsResync.keys() == SUBSCRIBERS,
    state.subscriberCursor.keys() == SUBSCRIBERS,
    state.subscriberQueues.keys() == SUBSCRIBERS,

    state.queryOK.keys() == CLIENTS,
    state.queryCustomerCursor.keys() == CLIENTS,
    state.queryOrderCursor.keys() == CLIENTS,
    state.queryTotals.keys() == CLIENTS,
    state.queryAfterKey.keys() == CLIENTS,
    state.queryKeys.keys() == CLIENTS,
    state.queryLookaheadKeys.keys() == CLIENTS,
    state.queryDuplicateViewKeyObserved.keys() == CLIENTS,
    state.queryDuplicateViewKeyRejected.keys() == CLIENTS,

    databaseShapeOK(state.pg),
    databaseShapeOK(state.engine),
    TABLES.forall(table =>
      databaseShapeOK(state.snapshotImage.get(table))
    ),
    state.viewTotals.keys() == GROUPS,
    CLIENTS.forall(client =>
      and {
        state.queryTotals.get(client).keys() == GROUPS,
        state.queryAfterKey.get(client).in(
          QUERY_AFTER_KEYS
        ),
      }
    ),
  }

  val asyncArchitectureInvariant = and {
    state.asyncSystem.connectableAdmitted.implies(and {
      state.asyncSystem.executionPoolOwnership
        == ExecutionPoolApplicationOwned,
      state.asyncSystem.executionPoolLifecycle
        == ExecutionPoolOpen,
      state.asyncSystem.executionPoolLeases == 1,
    }),
    (state.asyncSystem.executionPoolOwnership
      == ExecutionPoolNotSupplied).implies(and {
        not(state.asyncSystem.connectableAdmitted),
        state.asyncSystem.executionPoolLeases == 0,
      }),
    (state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolClosed).implies(and {
        state.asyncSystem.executionPoolLeases == 0,
        not(state.asyncSystem.observationWorkerActive),
        not(state.asyncSystem.observationPermitHeld),
        state.asyncSystem.felderaWorkers == 0,
      }),
    not(state.asyncSystem.preparedFacadeClosedPool),
    state.asyncSystem.observationWorkerActive
      .implies(and {
        state.asyncSystem.observationPermitHeld,
        state.asyncSystem.executionPoolOwnership
          == ExecutionPoolApplicationOwned,
        state.asyncSystem.executionPoolLifecycle
          == ExecutionPoolOpen,
      }),
    state.asyncSystem.observationDeadlineExpired.implies(
      state.asyncSystem.observationCallerReturned
    ),
    and {
      state.asyncSystem.observationCallerReturned,
      state.asyncSystem.observationWorkerActive,
    }.implies(
      state.asyncSystem.observationPermitHeld
    ),
    state.asyncSystem.observationWorkerCompleted.implies(and {
      not(state.asyncSystem.observationWorkerActive),
      not(state.asyncSystem.observationPermitHeld),
    }),
    state.asyncSystem.databaseWorkerThreads == 0,
    state.asyncSystem.felderaWorkers
      <= state.asyncSystem.maxFelderaWorkers,
    state.asyncSystem.connectableAdmitted.implies(and {
      state.asyncSystem.apiMode == ApiAsync,
      not(state.asyncSystem.callerTransactionPresent),
      not(state.asyncSystem.callerTransactionRejected),
    }),
    and {
      state.asyncSystem.connectableOwnership
        == BorrowedAsyncConnection,
      state.asyncSystem.callerTransactionPresent,
    }.implies(and {
      state.asyncSystem.callerTransactionRejected,
      not(state.asyncSystem.connectableAdmitted),
      not(state.asyncSystem.advisoryLockHeld),
      state.asyncSystem.felderaMutationDispatches == 0,
    }),
    state.asyncSystem.connectableOwnership
      .in(Set(BorrowedAsyncEngine, BorrowedAsyncConnection))
      .implies(
        not(state.asyncSystem.connectableClosedByWrapper)
      ),
    state.asyncSystem.advisoryLockHeld.implies(and {
      state.asyncSystem.apiMode == ApiAsync,
      state.asyncSystem.connectableAdmitted,
      state.asyncSystem.controlCheckouts == 1,
      state.asyncSystem.implicitTransactionOpen,
      not(state.asyncSystem.implicitTransactionCleaned),
      state.asyncSystem.phase.in(Set(
        AsyncFencedPreflight,
        AsyncFelderaDispatched,
        AsyncPostVerify,
        AsyncLedgerFinalize,
        AsyncUnlockCleanup
      )),
    }),
    not(state.asyncSystem.advisoryLockHeld).implies(and {
      state.asyncSystem.controlCheckouts == 0,
      not(state.asyncSystem.implicitTransactionOpen),
      state.asyncSystem.implicitTransactionCleaned,
    }),
    and {
      state.asyncSystem.sameConnectable,
      state.asyncSystem.advisoryLockHeld,
    }.implies(and {
      state.asyncSystem.lockSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.ledgerSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.schemaSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.preflightSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.stateReadSession
        == state.asyncSystem.controlSession,
      state.asyncSystem.controlCheckouts
        <= state.asyncSystem.poolCapacity,
      not(state.asyncSystem.poolDeadlocked),
    }),
    state.asyncSystem.secondCheckoutRejected.implies(and {
      state.asyncSystem.sameConnectable,
      not(state.asyncSystem.poolDeadlocked),
    }),
    (state.asyncSystem.felderaWorkers > 0).implies(and {
      state.asyncSystem.felderaWorkerDispatched,
      not(state.asyncSystem.felderaWorkerCompleted),
      state.asyncSystem.phase == AsyncFelderaDispatched,
    }),
    state.asyncSystem.felderaWorkerCompleted.implies(
      state.asyncSystem.felderaWorkers == 0
    ),
    state.asyncSystem.cancellationAfterAcquire.implies(
      state.asyncSystem.cancellationRequested
    ),
    and {
      state.asyncSystem.cancellationAfterAcquire,
      not(state.asyncSystem.unlockCompleted),
    }.implies(
      not(state.asyncSystem.cancellationSurfaced)
    ),
    and {
      state.asyncSystem.cancellationAfterAcquire,
      state.asyncSystem.cancellationSurfaced,
    }.implies(and {
      state.asyncSystem.felderaWorkerDispatched,
      state.asyncSystem.felderaWorkerCompleted,
      state.asyncSystem.postVerificationCompleted,
      state.asyncSystem.ledgerFinalized,
      state.asyncSystem.unlockCompleted,
      not(state.asyncSystem.advisoryLockHeld),
      not(state.asyncSystem.implicitTransactionOpen),
      state.asyncSystem.felderaWorkers == 0,
    }),
    state.asyncSystem.externalMutationUncertain.implies(and {
      state.asyncSystem.felderaWorkerCompleted,
      state.asyncSystem.felderaMutationDispatches == 1,
    }),
    state.asyncSystem.reconciliationCompleted.implies(and {
      state.asyncSystem.externalMutationUncertain,
      state.asyncSystem.unlockCompleted,
      state.asyncSystem.felderaMutationDispatches == 1,
      not(state.asyncSystem.advisoryLockHeld),
    }),
  }

  val asyncServiceLifecycleInvariant = and {
    (state.asyncSystem.serviceLifecycle == ServiceOpen)
      .implies(and {
        not(state.asyncSystem.serviceCloseRequested),
        not(state.asyncSystem.newAdmissionRejected),
        not(state.asyncSystem.subscriptionStopSignalled),
        not(state.asyncSystem.drainTimedOut),
      }),
    (state.asyncSystem.serviceLifecycle == ServiceDraining)
      .implies(state.asyncSystem.newAdmissionRejected),
    (state.asyncSystem.serviceLifecycle == ServiceClosed)
      .implies(and {
        state.asyncSystem.serviceCloseRequested,
        state.asyncSystem.newAdmissionRejected,
        state.asyncSystem.subscriptionStopSignalled,
        state.asyncSystem.unaryActive == 0,
        state.asyncSystem.subscriptionsActive == 0,
        not(state.asyncSystem.subscriptionWorkerActive),
      }),
    state.asyncSystem.drainTimedOut.implies(
      state.asyncSystem.serviceLifecycle == ServiceDraining
    ),
    (state.asyncSystem.subscriptionsActive > 0).implies(
      state.asyncSystem.subscriptionWorkerActive
    ),
    (state.asyncSystem.subscriptionsActive == 0).implies(
      not(state.asyncSystem.subscriptionWorkerActive)
    ),
    (state.asyncSystem.subscriptionBoundary
      == SubscriptionConsumerSuspendedYield).implies(and {
        state.asyncSystem.subscriptionsActive == 1,
        state.asyncSystem.subscriptionWorkerActive,
      }),
    state.asyncSystem.subscriptionStopSignalled.implies(
      state.asyncSystem.serviceLifecycle
        .in(Set(ServiceDraining, ServiceClosed))
    ),
  }

  val fastApiAsyncInvariant = and {
    state.asyncSystem.fastApiAsyncProviderAwaited.implies(and {
      state.asyncSystem.apiMode == ApiAsync,
      not(state.asyncSystem.fastApiProviderWorkerUsed),
    }),
    state.asyncSystem.lifespanPhase
      .in(Set(LifespanClosing, LifespanExited))
      .implies(state.asyncSystem.serviceCloseRequested),
    and {
      state.asyncSystem.lifespanPrimaryError,
      state.asyncSystem.lifespanCloseError,
    }.implies(
      state.asyncSystem.lifespanPrimaryErrorPreserved
    ),
    and {
      state.asyncSystem.lifespanPhase == LifespanExited,
      not(state.asyncSystem.lifespanCloseError),
    }.implies(
      state.asyncSystem.serviceLifecycle == ServiceClosed
    ),
  }

  val transactionInvariant =
    CLIENTS.forall(client => and {
      state.txStaged.get(client).length()
        <= MAX_TX_CHANGES,
      state.txStaged.get(client).indices().forall(index =>
        changeShapeOK(state.txStaged.get(client).nth(index))
      ),
      state.txFailed.get(client)
        .implies(state.txOpen.get(client)),
      not(state.txOpen.get(client)).implies(and {
        not(state.txFailed.get(client)),
        state.txStaged.get(client).length() == 0,
      }),
    })

  val connectorInvariant =
    TABLES.forall(table => {
      val queue = state.sourceQueues.get(table)
      and {
        state.sourcePosition.get(table).in(POSITIONS),
        state.connectorCursor.get(table).in(POSITIONS),
        state.snapshotBoundary.get(table).in(POSITIONS),
        state.connectorCursor.get(table)
          <= state.sourcePosition.get(table),
        state.snapshotInProgress.get(table)
          .implies(state.connectorWalAvailable.get(table)),
        state.snapshotRequired.get(table)
          .implies(not(state.snapshotCaptured.get(table))),
        queue.length() <= MAX_SOURCE_QUEUE,
        sourcePositionsStrictlyIncrease(queue),
        queue.indices().forall(index => and {
          sourceBatchOK(queue.nth(index)),
          queue.nth(index).table == table,
          queue.nth(index).position
            <= state.sourcePosition.get(table),
        }),
        not(state.hasLastApplied.get(table))
          or sourceBatchOK(state.lastApplied.get(table)),
        not(state.hasLastApplied.get(table))
          or state.lastApplied.get(table).table == table,
        not(state.hasLastApplied.get(table))
          or state.lastApplied.get(table).position
            <= state.connectorCursor.get(table),
      }
    })

  val viewInvariant = and {
    postgresConstraintsOK(state.pg),
    databaseDomainOK(state.engine),
    state.viewTotals == evaluateView(state.engine),
    GROUPS.forall(group =>
      state.viewTotals.get(group) >= 0
    ),
  }

  // Admission is metadata-only until compileDeploy. A completed validation is
  // bound to one immutable runtime/schema/generation/manifest tuple. Any CDC,
  // strict PostgreSQL preflight, state-store DDL, or alpha failure prevents
  // deployment enablement.
  val runtimeAdmissionInvariant = and {
    not(state.runtimeIdentityBound).implies(and {
      state.programValidation == ValidationNotRun,
      not(state.deploymentEnabled),
    }),
    (state.programValidation != ValidationNotRun)
      .implies(and {
        state.runtimeIdentityBound,
        state.programValidation == expectedValidation(state),
        state.runtimeQualificationReason
          == expectedRuntimeQualification(state),
        state.validatedRuntimeIdentity == state.runtimeIdentity,
        state.validatedSchemaVersion == state.sourceSchemaVersion,
        state.validatedGeneration == state.desiredGeneration,
        state.validatedManifestIdentity
          == state.desiredManifestIdentity,
      }),
    (state.programValidation == ValidationPassed)
      .implies(validationCanPass(state)),
    state.deploymentEnabled.implies(and {
      state.deployed,
      deploymentAdmitted(state),
      pinnedRuntimeConfigurationExact(state),
      not(state.generationResnapshotRequired)
        or state.generationResnapshotAcknowledged,
      compiledDeploymentContractAdmissible(state),
      nativeCdcPrerequisites(state),
      state.runtimeQualificationReason
        == QualificationQualified,
      state.preflightEvidenceBound,
      state.preflightRevalidated,
    }),
    (state.nativeCdcCapability == CdcUnknown)
      .implies(not(state.deploymentEnabled)),
    (state.nativeCdcCapability == CdcAuthFailed)
      .implies(not(state.deploymentEnabled)),
    (state.nativeCdcCapability == CdcUnsupported)
      .implies(not(state.deploymentEnabled)),
    state.runtimeQualificationReason.in(Set(
      QualificationKnownBroken,
      QualificationUnqualifiedRuntime,
      QualificationUnknownRuntime,
      QualificationProbeFailed,
      QualificationIdentityMismatch
    )).implies(not(state.deploymentEnabled)),
    state.deploymentEnabled.implies(and {
      state.runtimeQualificationReason
        == QualificationQualified,
      runtimeQualificationAdmits(state),
    }),
    pinnedCapabilityObservationOK(
      state.observedRuntimeIdentity,
      state.nativeCdcCapability
    ),
    not(strictPostgresPreflightAdmissible(state))
      .implies(not(state.deploymentEnabled)),
    not(stateStoreAdmissible(state))
      .implies(not(state.deploymentEnabled)),
    not(state.preflightEvidenceBound)
      .implies(not(state.deploymentEnabled)),
    not(compiledDeploymentContractAdmissible(state))
      .implies(not(state.deploymentEnabled)),
    not(deploymentEnvironmentOverridesAbsent(state))
      .implies(not(state.deploymentEnabled)),
  }

  // This invariant is intentionally specific to the production PgViewKit
  // init/step relation. No production transition can replace the empty alpha
  // registry with the formal future fixture, so probe success alone can never
  // produce validation or deployment admission.
  val alphaFailClosedQualificationInvariant = and {
    ALPHA_QUALIFIED_RUNTIME_IDENTITIES.size() == 0,
    state.runtimeQualificationRegistry
      == AlphaEmptyQualificationRegistry,
    not(runtimeQualificationAdmits(state)),
    not(deploymentAdmitted(state)),
    not(admittedDeployment(state)),
    not(state.deploymentEnabled),
  }

  val generationLedgerInvariant = and {
    (state.ledgerGeneration == 0).implies(and {
      state.ledgerManifestIdentity == 0,
      state.ledgerBackendPipelineUuid == 0,
      state.ledgerBackendCoreVersion == 0,
      not(state.ledgerBackendIdentityTrusted),
    }),
    (state.ledgerGeneration > 0).implies(
      state.ledgerManifestIdentity > 0
    ),
    state.ledgerBackendIdentityTrusted.implies(and {
      state.ledgerGeneration > 0,
      state.ledgerBackendPipelineUuid > 0,
      state.ledgerBackendCoreVersion > 0,
    }),
    not(state.ledgerBackendIdentityTrusted).implies(
      not(state.deploymentEnabled)
    ),
    not(state.ledgerLockHeld).implies(and {
      not(state.backendApplySucceeded),
      state.pendingLedgerGeneration == 0,
      state.pendingLedgerManifestIdentity == 0,
      state.pendingProgramIdentity == 0,
      state.pendingBackendPipelineUuid == 0,
      state.pendingBackendCoreVersion == 0,
      not(state.pendingBackendResponseCausal),
    }),
    state.ledgerLockHeld.implies(and {
      state.preflightRevalidated,
      state.pendingLedgerGeneration
        > state.ledgerGeneration,
      state.pendingLedgerManifestIdentity > 0,
      state.pendingProgramIdentity > 0,
      not(state.deploymentEnabled),
    }),
    state.backendApplySucceeded.implies(and {
      state.ledgerLockHeld,
      state.deployed,
      state.status == Provisioning,
      state.pendingBackendResponseCausal,
      state.pendingBackendPipelineUuid > 0,
      state.pendingBackendCoreVersion > 0,
      state.deployedGeneration
        == state.pendingLedgerGeneration,
      state.deployedManifestIdentity
        == state.pendingLedgerManifestIdentity,
      state.deployedProgramIdentity
        == state.pendingProgramIdentity,
      state.deployedBackendPipelineUuid
        == state.pendingBackendPipelineUuid,
      state.deployedBackendCoreVersion
        == state.pendingBackendCoreVersion,
      deployedRuntimeConfigurationExact(state),
    }),
    state.deploymentEnabled.implies(and {
      not(state.ledgerLockHeld),
      state.deployed,
      state.ledgerGeneration > 0,
      state.deployedGeneration == state.ledgerGeneration,
      state.deployedManifestIdentity
        == state.ledgerManifestIdentity,
      state.deployedRuntimeIdentity
        == state.ledgerRuntimeIdentity,
      state.deployedProgramIdentity
        == state.desiredProgramIdentity,
    }),
    and {
      state.deploymentEnabled,
      state.programValidation == ValidationPassed,
    }.implies(and {
      state.deployedGeneration == state.desiredGeneration,
      state.deployedManifestIdentity
        == state.desiredManifestIdentity,
      state.deployedProgramIdentity == state.desiredProgramIdentity,
      state.deployedRuntimeIdentity == state.runtimeIdentity,
    }),
  }

  val durableControlV3Invariant = {
    val v3 = state.durableV3
    and {
      v3.revisionGenerations.length()
        == v3.revisionManifestIdentities.length(),
      v3.completionPresent.keys() == DURABLE_OPERATION_IDS,
      v3.completionKind.keys() == DURABLE_OPERATION_IDS,
      v3.completionSourceGeneration.keys()
        == DURABLE_OPERATION_IDS,
      v3.completionSourceManifestIdentity.keys()
        == DURABLE_OPERATION_IDS,
      v3.completionSourceIds.keys() == DURABLE_OPERATION_IDS,
      v3.completionTargetGeneration.keys()
        == DURABLE_OPERATION_IDS,
      v3.completionTargetManifestIdentity.keys()
        == DURABLE_OPERATION_IDS,
      v3.completionTargetIds.keys() == DURABLE_OPERATION_IDS,
      v3.completionResult.keys() == DURABLE_OPERATION_IDS,
      DURABLE_OPERATION_IDS.forall(operationId =>
        if (v3.completionPresent.get(operationId))
          and {
            v3.completionKind.get(operationId).in(Set(
              DurableApply,
              DurableResnapshot,
              DurableDecommission
            )),
            v3.completionSourceGeneration.get(operationId)
              .in(GENERATIONS),
            v3.completionSourceManifestIdentity.get(operationId)
              .in(KEYED_IDENTITIES),
            v3.completionSourceIds.get(operationId)
              .forall(id => id.in(PHYSICAL_PIPELINE_IDS)),
            v3.completionTargetGeneration.get(operationId)
              .in(GENERATIONS),
            v3.completionTargetGeneration.get(operationId) > 0,
            v3.completionTargetManifestIdentity.get(operationId)
              .in(KEYED_IDENTITIES),
            v3.completionTargetManifestIdentity.get(operationId) > 0,
            v3.completionTargetIds.get(operationId)
              .forall(id => id.in(PHYSICAL_PIPELINE_IDS)),
            (v3.completionKind.get(operationId)
              == DurableDecommission)
              == (v3.completionResult.get(operationId)
                == DurableTombstoneCompletion),
            (v3.completionKind.get(operationId)
              != DurableDecommission)
              == (v3.completionResult.get(operationId)
                == DurableServingCompletion),
          }
        else
          and {
            v3.completionKind.get(operationId)
              == DurableNoOperation,
            v3.completionSourceGeneration.get(operationId) == 0,
            v3.completionSourceManifestIdentity.get(operationId) == 0,
            v3.completionSourceIds.get(operationId).size() == 0,
            v3.completionTargetGeneration.get(operationId) == 0,
            v3.completionTargetManifestIdentity.get(operationId) == 0,
            v3.completionTargetIds.get(operationId).size() == 0,
            v3.completionResult.get(operationId)
              == DurableNoCompletion,
          }
      ),
      v3.revisionGenerations.indices().forall(index => and {
        v3.revisionGenerations.nth(index).in(GENERATIONS),
        v3.revisionGenerations.nth(index) > 0,
        v3.revisionManifestIdentities.nth(index)
          .in(KEYED_IDENTITIES),
        v3.revisionManifestIdentities.nth(index) > 0,
        index == 0
          or and {
            v3.revisionGenerations.nth(index - 1)
              <= v3.revisionGenerations.nth(index),
            (v3.revisionGenerations.nth(index - 1)
              == v3.revisionGenerations.nth(index))
              .implies(
                v3.revisionManifestIdentities.nth(index - 1)
                  == v3.revisionManifestIdentities.nth(index)
              ),
          },
      }),
      v3OperationShapeOK(v3),
      v3.formerWorkerTerminationEstablished.implies(and {
        v3.operationPresent,
        v3.recoveryInspectionPresent,
      }),
      not(v3.operationPresent).implies(
        not(v3.formerWorkerTerminationEstablished)
      ),
      (v3.headState == HeadAbsent).implies(and {
        v3.revisionGenerations.length() == 0,
        v3.headGeneration == 0,
        v3.headManifestIdentity == 0,
        v3.currentSourceIds.size() == 0,
      }),
      (v3.headState == HeadServing).implies(and {
        not(v3.operationPresent),
        v3.revisionGenerations.length() > 0,
        v3.headGeneration
          == v3.revisionGenerations.nth(
            v3.revisionGenerations.length() - 1
          ),
        v3.headManifestIdentity
          == v3.revisionManifestIdentities.nth(
            v3.revisionManifestIdentities.length() - 1
          ),
      }),
      (v3.headState == HeadPoisoned).implies(
        v3.operationPresent
      ),
      (v3.headState == HeadTombstoned).implies(and {
        not(v3.operationPresent),
        v3.currentSourceIds.size() == 0,
        v3.revisionGenerations.length() > 0,
      }),
      v3.operationPresent.implies(
        v3.headState == HeadPoisoned
      ),
      (v3.operationCheckpoint == DurableResetVerified)
        .implies(and {
          v3.operationKind.in(Set(
            DurableResnapshot,
            DurableDecommission
          )),
          v3.headState == HeadPoisoned,
        }),
      (v3.operationCheckpoint == DurableBackendVerified)
        .implies(v3.headState == HeadPoisoned),
      v3.sourceLocksHeld.implies(and {
        v3SourceLockOrderExact(state),
        v3SourceLocksStrictlyIncrease(state),
      }),
      v3.readAdmitted.implies(and {
        v3.readAttempted,
        v3.headState == HeadServing,
        not(v3.operationPresent),
        v3.sourceContinuity == NoLossDetected,
      }),
      (v3.structuralReadiness == StructuralReady)
        .implies(and {
          v3.structuralEvidenceCurrent,
          v3.structuralCatalogMatches,
          v3.headState == HeadServing,
          not(v3.operationPresent),
          v3.sourceContinuity == NoLossDetected,
          v3.structuralEvidenceGeneration
            == v3.headGeneration,
          v3.structuralEvidenceManifestIdentity
            == v3.headManifestIdentity,
        }),
      not(v3.authenticatedSourceFrontier),
      v3.freshnessReadiness == FreshnessUnknown,
    }
  }

  val vNextControlInvariant = and {
    durableControlV3Invariant,
    not(state.rawCompilerHashPersisted),
    not(
      state.exclusiveMutationLease
        and state.sharedReadLeases > 0
    ),
    not(state.exclusiveMutationLease).implies(
      state.controlLiveValidationRevision == -1
    ),
    state.controlTargetPhysicalIds.size() > 0,
    (state.controlDurableGeneration == 0).implies(and {
      state.controlDurableManifestIdentity == 0,
      state.controlPriorProgramIdentity == 0,
      state.controlDurableBackendPipelineUuid == 0,
      state.controlDurableBackendCoreVersion == 0,
      not(state.controlDurableBackendIdentityTrusted),
      state.controlPriorPhysicalIds.size() == 0,
      PHYSICAL_PIPELINE_IDS.forall(pipelineId =>
        state.physicalOwner.get(pipelineId)
          != PhysicalOwnedByCurrent
      ),
    }),
    and {
      state.controlDurableGeneration > 0,
      not(state.pipelineNameTombstoned),
    }.implies(and {
      state.controlDurableManifestIdentity > 0,
      state.controlPriorProgramIdentity > 0,
      state.controlPriorPhysicalIds.size() > 0,
      PHYSICAL_PIPELINE_IDS.forall(pipelineId =>
        (state.physicalOwner.get(pipelineId)
          == PhysicalOwnedByCurrent)
          == pipelineId.in(state.controlPriorPhysicalIds)
      ),
    }),
    state.controlDurableBackendIdentityTrusted.implies(and {
      state.controlDurableGeneration > 0,
      state.controlDurableBackendPipelineUuid > 0,
      state.controlDurableBackendCoreVersion > 0,
    }),
    and {
      state.controlDurableGeneration > 0,
      not(state.controlDurableBackendIdentityTrusted),
    }.implies(and {
      state.controlDurableBackendPipelineUuid == 0,
      state.controlDurableBackendCoreVersion == 0,
      not(state.lastPreparedReadAdmitted),
    }),
    state.pipelineNameTombstoned.implies(and {
      state.controlDurableGeneration > 0,
      state.controlBackendIdentity == ControlBackendMissing,
      not(state.controlBackendRunning),
      not(state.controlBackendPaused),
      state.controlPriorPhysicalIds.size() == 0,
      not(state.resnapshotTokenPresent),
      PHYSICAL_PIPELINE_IDS.forall(pipelineId =>
        state.physicalOwner.get(pipelineId)
          != PhysicalOwnedByCurrent
      ),
    }),
    state.decommissionCommitOutcomeUncertain.implies(and {
      state.pipelineNameTombstoned,
      state.controlBackendIdentity == ControlBackendMissing,
      state.controlPriorPhysicalIds.size() == 0,
      not(state.decommissionRetryObservedCommittedTombstone),
    }),
    state.decommissionRetryObservedCommittedTombstone.implies(and {
      state.pipelineNameTombstoned,
      state.controlBackendIdentity == ControlBackendMissing,
      state.controlPriorPhysicalIds.size() == 0,
      not(state.decommissionCommitOutcomeUncertain),
    }),
    state.controlBackendRunning.implies(and {
      state.controlBackendIdentity == ControlBackendPrior,
      state.controlDurableGeneration > 0,
      state.controlPriorPhysicalIds.exists(pipelineId => or {
        state.connectorSlotsPresent.get(pipelineId),
        state.connectorRowsPresent.get(pipelineId),
      }),
    }),
    state.controlBackendPaused.implies(and {
      state.controlBackendIdentity == ControlBackendPrior,
      state.controlDurableGeneration > 0,
      state.controlPriorPhysicalIds.exists(pipelineId => or {
        state.connectorSlotsPresent.get(pipelineId),
        state.connectorRowsPresent.get(pipelineId),
      }),
    }),
    not(
      state.controlBackendRunning
        and state.controlBackendPaused
    ),
    (state.controlBackendIdentity == ControlBackendMissing)
      .implies(and {
        not(state.controlBackendRunning),
        not(state.controlBackendPaused),
        state.controlBackendExecutableContentIdentity == 0,
        not(state.controlBackendExecutableObservationAtomic),
        state.controlBackendNormalizedRuntimeConfigIdentity == 0,
        state.controlBackendPipelineUuid == 0,
        state.controlBackendCoreVersion == 0,
      }),
    (state.controlBackendIdentity == ControlBackendTarget)
      .implies(and {
        controlBackendExecutableMatchesClassifiedIdentity(state),
        state.controlDeployResponseCausal,
        state.controlDesiredBodyCausallyReasserted,
      }),
    state.controlDeployResponseCausal.implies(and {
      state.controlDesiredBodyCausallyReasserted,
      state.controlCausalPipelineUuid > 0,
      state.controlCausalCoreVersion > 0,
      state.controlBackendIdentity == ControlBackendTarget,
      state.controlBackendPipelineUuid
        == state.controlCausalPipelineUuid,
      state.controlBackendCoreVersion
        == state.controlCausalCoreVersion,
    }),
    state.controlStartResponseUncertain.implies(and {
      state.controlStartMutationIssued,
      controlBackendAtRequestedStartState(state),
      not(state.controlStartRetryRecovered),
    }),
    state.controlStartRetryRecovered.implies(and {
      state.controlStartMutationIssued,
      controlBackendAtRequestedStartState(state),
      not(state.controlStartResponseUncertain),
    }),
    and {
      state.resnapshotTokenPresent,
      state.resnapshotTokenAuthenticationValid,
      state.tokenPriorProgramRevalidated,
    }.implies(resnapshotTokenWellFormed(state)),
    not(state.resnapshotTokenPresent).implies(and {
      state.tokenPriorGeneration == 0,
      state.tokenPriorManifestIdentity == 0,
      state.tokenPriorProgramIdentity == 0,
      state.tokenPriorPhysicalIds.size() == 0,
      state.tokenTargetGeneration == 0,
      state.tokenTargetManifestIdentity == 0,
      state.tokenTargetProgramIdentity == 0,
      state.tokenTargetPhysicalIds.size() == 0,
    }),
    state.resetMayBePartial.implies(and {
      not(state.verifiedResetCompleted),
      not(state.resnapshotTokenPresent),
      state.controlPriorPhysicalIds.exists(pipelineId =>
        state.connectorRowsPresent.get(pipelineId)
      ),
    }),
    state.lastPreparedReadAdmitted.implies(and {
      state.lastPreparedReadGeneration
        == state.controlDurableGeneration,
      not(state.pipelineNameTombstoned),
      state.controlBackendExecutableObservationAtomic,
      state.controlBackendExecutableContentIdentity
        == state.controlPriorProgramIdentity,
      controlBackendIdentityMatchesDurable(state),
    }),
    state.lastPreparedReadUsedLockSession
      == and {
        state.lastPreparedReadAdmitted,
        state.sharedLockLedgerSameConnectable,
      },
    not(state.subscriptionReadOwnsSharedLease),
    not(
      state.subscriptionReadBatchDelivered
        and state.subscriptionReadBatchDiscarded
    ),
    state.subscriptionReadInFlight.implies(and {
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadBatchBuffered),
    }),
    state.subscriptionReadBatchDelivered.implies(and {
      state.subscriptionReadPreProbeExact,
      state.subscriptionReadPostProbeExact,
    }),
    state.subscriptionReadBatchDiscarded.implies(and {
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadPostProbeExact),
    }),
    not(
      state.preparedDataCallbackResultDelivered
        and state.preparedDataCallbackResultDiscarded
    ),
    state.preparedDataCallbackResultDelivered.implies(
      state.preparedDataCallbackPostProbeExact
    ),
    state.preparedDataCallbackResultDiscarded.implies(
      not(state.preparedDataCallbackPostProbeExact)
    ),
    not(state.deployed).implies(and {
      state.deployedExecutableContentIdentity == 0,
      not(state.deployedExecutableObservationAtomic),
    }),
  }

  // A deployed tag is never sufficient for admission. One selector=all read
  // supplies content, the full normalized runtime root, immutable UUID, and
  // core version. Exact runtime-root and UUID/version equality are separate
  // obligations so mutate/restore and delete/recreate cannot create ABA.
  val backendExecutableInvariant = and {
    not(state.deployed).implies(and {
      state.deployedExecutableContentIdentity == 0,
      not(state.deployedExecutableObservationAtomic),
      state.deployedNormalizedRuntimeConfigIdentity == 0,
      state.deployedBackendPipelineUuid == 0,
      state.deployedBackendCoreVersion == 0,
    }),
    state.backendApplySucceeded.implies(and {
      state.deployedExecutableObservationAtomic,
      state.deployedExecutableContentIdentity
        == state.pendingProgramIdentity,
      deployedRuntimeConfigurationExact(state),
      state.pendingBackendResponseCausal,
      state.deployedBackendPipelineUuid
        == state.pendingBackendPipelineUuid,
      state.deployedBackendCoreVersion
        == state.pendingBackendCoreVersion,
    }),
  }

  val subscriptionReadInvariant = and {
    not(state.subscriptionReadOwnsSharedLease),
    not(
      state.subscriptionReadBatchDelivered
        and state.subscriptionReadBatchDiscarded
    ),
    state.subscriptionReadInFlight.implies(and {
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadBatchBuffered),
      not(state.subscriptionReadPostProbeExact),
      not(state.subscriptionReadBatchDelivered),
      not(state.subscriptionReadBatchDiscarded),
    }),
    state.subscriptionReadBatchBuffered.implies(and {
      not(state.subscriptionReadInFlight),
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadPostProbeExact),
      not(state.subscriptionReadBatchDelivered),
      not(state.subscriptionReadBatchDiscarded),
    }),
    state.subscriptionReadPostProbeExact.implies(
      state.subscriptionReadPreProbeExact
    ),
    state.subscriptionReadBatchDelivered.implies(and {
      state.subscriptionReadPreProbeExact,
      state.subscriptionReadPostProbeExact,
      not(state.subscriptionReadBatchBuffered),
    }),
    state.subscriptionReadBatchDiscarded.implies(and {
      state.subscriptionReadPreProbeExact,
      not(state.subscriptionReadPostProbeExact),
      not(state.subscriptionReadBatchBuffered),
    }),
    or {
      not(state.subscriptionReadPreProbeExact),
      state.subscriptionReadExpectedGeneration > 0,
    },
    not(
      state.preparedDataCallbackResultDelivered
        and state.preparedDataCallbackResultDiscarded
    ),
    state.preparedDataCallbackResultBuffered.implies(and {
      state.preparedDataCallbackExpectedGeneration > 0,
      not(state.preparedDataCallbackPostProbeExact),
      not(state.preparedDataCallbackResultDelivered),
      not(state.preparedDataCallbackResultDiscarded),
    }),
    state.preparedDataCallbackResultDelivered.implies(and {
      state.preparedDataCallbackPostProbeExact,
      not(state.preparedDataCallbackResultBuffered),
    }),
    state.preparedDataCallbackResultDiscarded.implies(and {
      not(state.preparedDataCallbackPostProbeExact),
      not(state.preparedDataCallbackResultBuffered),
    }),
  }

  val planningInspectionInvariant = and {
    state.generationResnapshotRequired
      == (state.desiredGeneration > 1),
    state.inspectionReaderOwnershipTableId
      == state.ledgerOwnershipTableId,
    state.planCompleted.implies(and {
      state.planMutationFree,
      not(state.planExecutedSetupDdl),
      state.planObservedRevision >= 0,
      state.planResnapshotBlocked
        == and {
          state.generationResnapshotRequired,
          not(state.generationResnapshotAcknowledged),
        },
    }),
    state.planResnapshotBlocked.implies(
      state.planCompleted
    ),
    state.inspectionCompleted.implies(and {
      state.inspectionMutationFree,
      not(state.inspectionAuthoritative),
      state.inspectionObservedRevision >= 0,
      state.inspectionDisposition != InspectionNotRun,
    }),
    state.ledgerLockHeld.implies(
      state.applyRevalidationObservedRevision
        == state.controlObservationRevision
    ),
    and {
      state.inspectionCompleted,
      state.inspectionObservedRevision
        != state.controlObservationRevision,
      state.ledgerLockHeld,
    }.implies(
      state.applyRevalidationObservedRevision
        != state.inspectionObservedRevision
    ),
  }

  val sourceContractInvariant = and {
    not(state.sourceTruncateApplied),
    state.sourceContractChangePending.implies(
      state.sourceContractCompatibility
        != ContractIdentical
    ),
    and {
      state.sourceContractChangePending,
      state.desiredCompiledSchemaVersion
        == state.sourceSchemaVersion,
    }.implies(
      state.desiredGeneration
        > state.sourceContractGenerationFloor
    ),
    state.deploymentEnabled.implies(
      not(state.sourceContractChangePending)
    ),
    state.destructiveResnapshotOutstanding.implies(and {
      state.sourceContractCompatibility
        == ContractRebuildResnapshot,
      not(state.initialized),
      TABLES.exists(table => or {
        state.snapshotRequired.get(table),
        state.snapshotInProgress.get(table),
      }),
    }),
  }

  val observerSafetyInvariant =
    not(state.observerChangedOperationOutcome)

  val controllerLifecycleInvariant = and {
    not(state.controllerDriverDetailExposed),
    state.controllerLifecycleErrorDetached,
    state.controllerAdvisoryStateUncertain.implies(
      state.controllerConnectionInvalidated
    ),
    state.controllerKnownLockContention.implies(and {
      not(state.controllerAdvisoryStateUncertain),
      not(state.controllerConnectionInvalidated),
    }),
    and {
      state.controllerBodyErrorActive,
      state.controllerCleanupErrorObserved,
    }.implies(state.controllerPrimaryBodyErrorPreserved),
  }

  val e2eDatabaseSafetyInvariant = and {
    state.e2eDatabaseSentinelMatches.implies(
      state.e2eDatabaseSentinelPreexisting
    ),
    state.e2eDatabaseResetAdmitted.implies(
      e2eDatabaseResetAdmissible(state)
    ),
    not(state.e2eRunLeaseHeld).implies(
      not(state.e2eDatabaseResetAdmitted)
    ),
  }

  val lifecycleInvariant = and {
    (state.status == Running).implies(and {
      admittedDeployment(state),
      state.initialized,
      state.compiledSchemaVersion
        == state.sourceSchemaVersion,
      state.connectorStateStore == StoreReady,
      TABLES.forall(table => and {
        state.snapshotCaptured.get(table),
        not(state.snapshotRequired.get(table)),
        state.connectorWalAvailable.get(table),
      }),
    }),
    (state.status == Paused).implies(and {
      admittedDeployment(state),
      state.initialized,
      state.compiledSchemaVersion
        == state.sourceSchemaVersion,
      state.connectorStateStore == StoreReady,
    }),
    state.deleted.implies(and {
      not(state.deployed),
      not(state.initialized),
      state.status == NotFound,
    }),
    (state.status == NotFound)
      .implies(not(state.deployed)),
  }

  val subscriberInvariant = and {
    SUBSCRIBERS.forall(subscriber => {
      val queue = state.subscriberQueues.get(subscriber)
      and {
        queue.length() <= MAX_SUBSCRIBER_QUEUE,
        state.subscriberCursor.get(subscriber)
          .in(SEQUENCES),
        state.subscriberSurface.get(subscriber)
          .in(Set(
            InternalService,
            HttpSse,
            HttpWebSocket
          )),
        (state.subscriberSurface.get(subscriber)
          != InternalService)
          .implies(
            state.subscriberMode.get(subscriber) == Lossy
          ),
        not(state.subscriberActive.get(subscriber))
          .implies(and {
            not(state.subscriberEnding.get(subscriber)),
            queue.length() == 0,
          }),
        state.subscriberEnding.get(subscriber)
          .implies(state.subscriberActive.get(subscriber)),
        envelopeSequencesStrictlyIncrease(queue),
        queue.indices().forall(index => and {
          envelopeOK(queue.nth(index)),
          queue.nth(index).sequence
            > state.subscriberCursor.get(subscriber),
          queue.nth(index).sequence
            <= state.outputSequence,
        }),
      }
    }),
    state.upstreamSenderActive.implies(and {
      state.upstreamSenderOwner.in(SUBSCRIBERS),
      not(state.upstreamTerminalEmitted),
      not(state.upstreamCompletedByLimit),
    }),
    state.upstreamTerminalEmitted.implies(and {
      not(state.upstreamSenderActive),
      state.upstreamTerminalKind == ResyncRequired,
      not(state.upstreamTerminalLossless),
    }),
    state.upstreamCompletedByLimit.implies(and {
      not(state.upstreamSenderActive),
      state.upstreamSenderMaxBatches == 1,
      state.upstreamSenderBatches == 1,
      not(state.upstreamTerminalEmitted),
    }),
  }

  val upstreamSenderInvariant = and {
    state.upstreamSenderActive.implies(and {
      state.upstreamSenderOwner.in(SUBSCRIBERS),
      not(state.upstreamTerminalEmitted),
      not(state.upstreamCompletedByLimit),
    }),
    state.upstreamTerminalEmitted.implies(and {
      not(state.upstreamSenderActive),
      state.upstreamSenderOwner.in(SUBSCRIBERS),
      state.upstreamTerminalKind == ResyncRequired,
      not(state.upstreamTerminalLossless),
      not(state.upstreamCompletedByLimit),
    }),
    state.upstreamCompletedByLimit.implies(and {
      not(state.upstreamSenderActive),
      state.upstreamSenderOwner.in(SUBSCRIBERS),
      state.upstreamSenderMaxBatches == 1,
      state.upstreamSenderBatches == 1,
      not(state.upstreamTerminalEmitted),
    }),
    (state.upstreamSenderOwner == -1).implies(
      not(state.upstreamSenderActive)
    ),
  }

  val queryInvariant =
    CLIENTS.forall(client => and {
      state.queryCustomerCursor.get(client)
        <= state.connectorCursor.get(CUSTOMERS),
      state.queryOrderCursor.get(client)
        <= state.connectorCursor.get(ORDERS),
      and {
        state.queryOK.get(client),
        state.queryCustomerCursor.get(client)
          == state.connectorCursor.get(CUSTOMERS),
        state.queryOrderCursor.get(client)
          == state.connectorCursor.get(ORDERS),
      }.implies(
        and {
          state.queryTotals.get(client) == state.viewTotals,
          keysetPageAndLookaheadOK(
            state.queryAfterKey.get(client),
            state.queryKeys.get(client),
            state.queryLookaheadKeys.get(client)
          ),
          not(state.queryDuplicateViewKeyObserved.get(client)),
          not(state.queryDuplicateViewKeyRejected.get(client)),
        }
      ),
      state.queryDuplicateViewKeyObserved.get(client)
        .implies(and {
          not(state.queryOK.get(client)),
          state.queryDuplicateViewKeyRejected.get(client),
          not(viewKeysUnique(
            state.queryKeys.get(client).concat(
              state.queryLookaheadKeys.get(client)
            )
          )),
        }),
      state.queryDuplicateViewKeyRejected.get(client)
        .implies(
          state.queryDuplicateViewKeyObserved.get(client)
        ),
    })

  // The core correctness property is quiescent equivalence. Per-table prefixes
  // may differ from PostgreSQL after one half of a cross-table transaction has
  // arrived. Once both connectors have captured snapshots, retained WAL is
  // drained, and both opaque cursors reach their source positions, the engine
  // and its view must equal a fresh relational evaluation of PostgreSQL.
  val connectorsCaughtUp = and {
    admittedDeployment(state),
    state.initialized,
    TABLES.forall(table => tableCaughtUp(state, table)),
  }

  val quiescentEquivalence =
    connectorsCaughtUp.implies(and {
      state.engine == state.pg,
      state.viewTotals == evaluateView(state.pg),
      postgresConstraintsOK(state.engine),
    })

  val safety = and {
    TypeOK,
    asyncArchitectureInvariant,
    asyncServiceLifecycleInvariant,
    fastApiAsyncInvariant,
    transactionInvariant,
    connectorInvariant,
    viewInvariant,
    runtimeAdmissionInvariant,
    generationLedgerInvariant,
    vNextControlInvariant,
    backendExecutableInvariant,
    subscriptionReadInvariant,
    planningInspectionInvariant,
    sourceContractInvariant,
    observerSafetyInvariant,
    controllerLifecycleInvariant,
    e2eDatabaseSafetyInvariant,
    lifecycleInvariant,
    subscriberInvariant,
    upstreamSenderInvariant,
    queryInvariant,
    quiescentEquivalence,
  }

  val caughtUp = and {
    connectorsCaughtUp,
    state.engine == state.pg,
    state.viewTotals == evaluateView(state.pg),
  }

  pure def tableBackpressured(s, table) = and {
    s.status == Running,
    s.sourceQueues.get(table).length() > 0,
    not(reliableSubscribersCanAccept(s)),
  }

  val backpressured =
    TABLES.exists(table =>
      tableBackpressured(state, table)
    )

  action init = state' = INITIAL_SYSTEM

  // A state-preserving assertion action lets deterministic runs use the same
  // single-state update effect as every other transition.
  action check(condition) = all {
    assert(condition),
    state' = state,
  }

  action selectAsyncApi = all {
    state.asyncSystem.apiMode == ApiModeUnset,
    state' = {
      asyncSystem: {
        apiMode: ApiAsync,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action supplyApplicationOwnedExecutionPool = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolNotSupplied,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state' = {
      asyncSystem: {
        executionPoolOwnership:
          ExecutionPoolApplicationOwned,
        executionPoolMissingRejected: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectAsyncFacadeWithoutExecutionPool = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolNotSupplied,
    not(state.asyncSystem.connectableAdmitted),
    state' = {
      asyncSystem: {
        executionPoolMissingRejected: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action selectSyncApi = all {
    state.asyncSystem.apiMode == ApiModeUnset,
    state' = {
      asyncSystem: {
        apiMode: ApiSync,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectAsyncApiFromSyncMode = all {
    state.asyncSystem.apiMode == ApiSync,
    state' = {
      asyncSystem: {
        mixedModeRejected: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectSyncApiFromAsyncMode = all {
    state.asyncSystem.apiMode == ApiAsync,
    state' = {
      asyncSystem: {
        mixedModeRejected: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitBorrowedAsyncEngine = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.phase == AsyncIdle,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state' = {
      asyncSystem: {
        connectableOwnership: BorrowedAsyncEngine,
        connectableAdmitted: true,
        callerTransactionPresent: false,
        callerTransactionRejected: false,
        connectableClosedByWrapper: false,
        executionPoolLeases: 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitOwnedAsyncEngine = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.phase == AsyncIdle,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state' = {
      asyncSystem: {
        connectableOwnership: OwnedAsyncEngine,
        connectableAdmitted: true,
        callerTransactionPresent: false,
        callerTransactionRejected: false,
        connectableClosedByWrapper: false,
        executionPoolLeases: 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitBorrowedIdleAsyncConnection = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.phase == AsyncIdle,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state' = {
      asyncSystem: {
        connectableOwnership: BorrowedAsyncConnection,
        connectableAdmitted: true,
        callerTransactionPresent: false,
        callerTransactionRejected: false,
        connectableClosedByWrapper: false,
        executionPoolLeases: 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectBorrowedAsyncConnectionWithTransaction = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.phase == AsyncIdle,
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state' = {
      asyncSystem: {
        connectableOwnership: BorrowedAsyncConnection,
        connectableAdmitted: false,
        callerTransactionPresent: true,
        callerTransactionRejected: true,
        connectableClosedByWrapper: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action closePreparedAsyncFacade = all {
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state.asyncSystem.executionPoolLeases == 1,
    not(state.asyncSystem.advisoryLockHeld),
    state.asyncSystem.controlCheckouts == 0,
    state' = {
      asyncSystem: {
        connectableAdmitted: false,
        executionPoolLeases: 0,
        preparedFacadeClosedPool: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginCooperativeAsyncObservation = all {
    state.asyncSystem.executionPoolOwnership
      == ExecutionPoolApplicationOwned,
    state.asyncSystem.executionPoolLifecycle
      == ExecutionPoolOpen,
    state.asyncSystem.executionPoolLeases == 1,
    not(state.asyncSystem.observationWorkerActive),
    state' = {
      asyncSystem: {
        observationWorkerActive: true,
        observationPermitHeld: true,
        observationDeadlineExpired: false,
        observationCallerReturned: false,
        observationWorkerCompleted: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action expireCooperativeAsyncObservationDeadline = all {
    state.asyncSystem.observationWorkerActive,
    state.asyncSystem.observationPermitHeld,
    not(state.asyncSystem.observationCallerReturned),
    state' = {
      asyncSystem: {
        observationDeadlineExpired: true,
        observationCallerReturned: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action finishTimedOutAsyncObservationWorker = all {
    state.asyncSystem.observationWorkerActive,
    state.asyncSystem.observationPermitHeld,
    state' = {
      asyncSystem: {
        observationWorkerActive: false,
        observationPermitHeld: false,
        observationWorkerCompleted: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginAsyncMutation = all {
    state.asyncSystem.apiMode == ApiAsync,
    state.asyncSystem.connectableAdmitted,
    state.asyncSystem.phase == AsyncIdle,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: false,
        phase: AsyncWaitingForLock,
        cancellationRequested: false,
        cancellationAfterAcquire: false,
        felderaWorkerDispatched: false,
        felderaWorkerCompleted: false,
        postVerificationCompleted: false,
        ledgerFinalized: false,
        unlockCompleted: false,
        cancellationSurfaced: false,
        externalMutationUncertain: false,
        reconciliationCompleted: false,
        felderaMutationDispatches: 0,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action cancelAsyncMutationBeforeAcquire = all {
    state.asyncSystem.phase == AsyncWaitingForLock,
    not(state.asyncSystem.advisoryLockHeld),
    state' = {
      asyncSystem: {
        cancellationRequested: true,
        cancellationAfterAcquire: false,
        cancellationSurfaced: true,
        phase: AsyncCancellationSurfaced,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action acquireAsyncMutationLock = all {
    state.asyncSystem.phase == AsyncWaitingForLock,
    not(state.asyncSystem.advisoryLockHeld),
    state.asyncSystem.controlCheckouts == 0,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: true,
        controlCheckouts: 1,
        lockSession: state.asyncSystem.controlSession,
        ledgerSession: state.asyncSystem.controlSession,
        schemaSession: state.asyncSystem.controlSession,
        preflightSession: state.asyncSystem.controlSession,
        stateReadSession: state.asyncSystem.controlSession,
        implicitTransactionOpen: true,
        implicitTransactionCleaned: false,
        advisoryLockHeld: true,
        phase: AsyncFencedPreflight,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectSecondSameConnectableCheckout = all {
    state.asyncSystem.sameConnectable,
    state.asyncSystem.advisoryLockHeld,
    state.asyncSystem.controlCheckouts
      == state.asyncSystem.poolCapacity,
    state' = {
      asyncSystem: {
        secondCheckoutRejected: true,
        poolDeadlocked: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action requestAsyncCancellationAfterAcquire = all {
    state.asyncSystem.advisoryLockHeld,
    state.asyncSystem.phase.in(Set(
      AsyncFencedPreflight,
      AsyncFelderaDispatched,
      AsyncPostVerify,
      AsyncLedgerFinalize,
      AsyncUnlockCleanup
    )),
    state' = {
      asyncSystem: {
        cancellationRequested: true,
        cancellationAfterAcquire: true,
        cancellationSurfaced: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action dispatchAsyncFelderaMutation = all {
    state.asyncSystem.phase == AsyncFencedPreflight,
    state.asyncSystem.nativeAsyncDbAwaited,
    state.asyncSystem.felderaWorkers
      < state.asyncSystem.maxFelderaWorkers,
    state.asyncSystem.felderaMutationDispatches == 0,
    state' = {
      asyncSystem: {
        felderaWorkers: state.asyncSystem.felderaWorkers + 1,
        felderaWorkerDispatched: true,
        felderaWorkerCompleted: false,
        felderaMutationDispatches: 1,
        phase: AsyncFelderaDispatched,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action completeAsyncFelderaMutation = all {
    state.asyncSystem.phase == AsyncFelderaDispatched,
    state.asyncSystem.felderaWorkers == 1,
    state' = {
      asyncSystem: {
        felderaWorkers: 0,
        felderaWorkerCompleted: true,
        phase: AsyncPostVerify,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action completeAsyncFelderaMutationUncertain = all {
    state.asyncSystem.phase == AsyncFelderaDispatched,
    state.asyncSystem.felderaWorkers == 1,
    state' = {
      asyncSystem: {
        felderaWorkers: 0,
        felderaWorkerCompleted: true,
        externalMutationUncertain: true,
        phase: AsyncPostVerify,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action completeAsyncPostVerification = all {
    state.asyncSystem.phase == AsyncPostVerify,
    state.asyncSystem.felderaWorkerCompleted,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: true,
        postVerificationCompleted: true,
        phase: AsyncLedgerFinalize,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action finalizeAsyncLedger = all {
    state.asyncSystem.phase == AsyncLedgerFinalize,
    state.asyncSystem.postVerificationCompleted,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: true,
        ledgerFinalized: true,
        phase: AsyncUnlockCleanup,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action cleanupAsyncMutation = all {
    state.asyncSystem.phase == AsyncUnlockCleanup,
    state.asyncSystem.ledgerFinalized,
    state.asyncSystem.advisoryLockHeld,
    state' = {
      asyncSystem: {
        controlCheckouts: 0,
        implicitTransactionOpen: false,
        implicitTransactionCleaned: true,
        advisoryLockHeld: false,
        unlockCompleted: true,
        cancellationSurfaced:
          state.asyncSystem.cancellationRequested,
        phase:
          if (state.asyncSystem.cancellationRequested)
            AsyncCancellationSurfaced
          else
            AsyncCompleted,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action closeOwnedAsyncEngine = all {
    state.asyncSystem.connectableOwnership
      == OwnedAsyncEngine,
    not(state.asyncSystem.advisoryLockHeld),
    state.asyncSystem.controlCheckouts == 0,
    state.asyncSystem.phase.in(Set(
      AsyncCompleted,
      AsyncCancellationSurfaced
    )),
    state' = {
      asyncSystem: {
        connectableClosedByWrapper: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action reconcileUncertainAsyncMutation = all {
    state.asyncSystem.externalMutationUncertain,
    not(state.asyncSystem.reconciliationCompleted),
    state.asyncSystem.unlockCompleted,
    not(state.asyncSystem.advisoryLockHeld),
    state.asyncSystem.felderaMutationDispatches == 1,
    state' = {
      asyncSystem: {
        nativeAsyncDbAwaited: true,
        reconciliationCompleted: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitAsyncServiceUnary = all {
    state.asyncSystem.serviceLifecycle == ServiceOpen,
    state.asyncSystem.unaryActive
      < state.asyncSystem.maxUnary,
    state' = {
      asyncSystem: {
        unaryActive: state.asyncSystem.unaryActive + 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action completeAsyncServiceUnary = all {
    state.asyncSystem.unaryActive > 0,
    state' = {
      asyncSystem: {
        unaryActive: state.asyncSystem.unaryActive - 1,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action admitAsyncServiceSubscription = all {
    state.asyncSystem.serviceLifecycle == ServiceOpen,
    state.asyncSystem.subscriptionsActive
      < state.asyncSystem.maxSubscriptions,
    state' = {
      asyncSystem: {
        subscriptionsActive:
          state.asyncSystem.subscriptionsActive + 1,
        subscriptionBoundary: SubscriptionAtPermit,
        subscriptionWorkerActive: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action reachAsyncSubscriptionProbe = all {
    state.asyncSystem.subscriptionsActive == 1,
    state' = {
      asyncSystem: {
        subscriptionBoundary: SubscriptionAtProbe,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action reachAsyncSubscriptionPostNext = all {
    state.asyncSystem.subscriptionsActive == 1,
    state' = {
      asyncSystem: {
        subscriptionBoundary: SubscriptionAtPostNext,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action reachAsyncSubscriptionYield = all {
    state.asyncSystem.subscriptionsActive == 1,
    state' = {
      asyncSystem: {
        subscriptionBoundary: SubscriptionAtYield,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action suspendAsyncConsumerAtYield = all {
    state.asyncSystem.subscriptionsActive == 1,
    state.asyncSystem.subscriptionBoundary
      == SubscriptionAtYield,
    state' = {
      asyncSystem: {
        subscriptionBoundary:
          SubscriptionConsumerSuspendedYield,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action resumeAsyncConsumerFromYield = all {
    state.asyncSystem.subscriptionBoundary
      == SubscriptionConsumerSuspendedYield,
    state' = {
      asyncSystem: {
        subscriptionBoundary: SubscriptionAtYield,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginAsyncServiceDrain = all {
    state.asyncSystem.serviceLifecycle == ServiceOpen,
    state' = {
      asyncSystem: {
        serviceLifecycle: ServiceDraining,
        newAdmissionRejected: true,
        subscriptionStopSignalled: true,
        drainTimedOut: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginAsyncServiceClose = all {
    state.asyncSystem.serviceLifecycle
      .in(Set(ServiceOpen, ServiceDraining)),
    state' = {
      asyncSystem: {
        serviceLifecycle: ServiceDraining,
        serviceCloseRequested: true,
        newAdmissionRejected: true,
        subscriptionStopSignalled: true,
        drainTimedOut: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action rejectNewAsyncServiceAdmission = all {
    state.asyncSystem.serviceLifecycle
      .in(Set(ServiceDraining, ServiceClosed)),
    state' = {
      asyncSystem: {
        newAdmissionRejected: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action timeoutAsyncServiceDrain = all {
    state.asyncSystem.serviceLifecycle == ServiceDraining,
    or {
      state.asyncSystem.unaryActive > 0,
      state.asyncSystem.subscriptionsActive > 0,
    },
    state' = {
      asyncSystem: {
        drainTimedOut: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action stopAsyncSubscriptionAtBoundary = all {
    state.asyncSystem.subscriptionStopSignalled,
    state.asyncSystem.subscriptionsActive == 1,
    state.asyncSystem.subscriptionBoundary.in(Set(
      SubscriptionAtPermit,
      SubscriptionAtProbe,
      SubscriptionAtPostNext,
      SubscriptionAtYield
    )),
    state' = {
      asyncSystem: {
        subscriptionsActive: 0,
        subscriptionWorkerActive: false,
        subscriptionBoundary: SubscriptionAtPermit,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action finishAsyncServiceClose = all {
    state.asyncSystem.serviceLifecycle == ServiceDraining,
    state.asyncSystem.serviceCloseRequested,
    state.asyncSystem.unaryActive == 0,
    state.asyncSystem.subscriptionsActive == 0,
    not(state.asyncSystem.subscriptionWorkerActive),
    state' = {
      asyncSystem: {
        serviceLifecycle: ServiceClosed,
        drainTimedOut: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action awaitFastApiAsyncProvider = all {
    state.asyncSystem.apiMode == ApiAsync,
    state' = {
      asyncSystem: {
        fastApiAsyncProviderAwaited: true,
        fastApiProviderWorkerUsed: false,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action enterFastApiLifespan = all {
    state.asyncSystem.lifespanPhase == LifespanNotEntered,
    state.asyncSystem.serviceLifecycle == ServiceOpen,
    state' = {
      asyncSystem: {
        lifespanPhase: LifespanServing,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action raiseFastApiLifespanBodyError = all {
    state.asyncSystem.lifespanPhase == LifespanServing,
    state' = {
      asyncSystem: {
        lifespanPrimaryError: true,
        lifespanPrimaryErrorPreserved: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action beginFastApiLifespanShutdown = all {
    state.asyncSystem.lifespanPhase == LifespanServing,
    state.asyncSystem.serviceLifecycle
      .in(Set(ServiceOpen, ServiceDraining)),
    state' = {
      asyncSystem: {
        lifespanPhase: LifespanClosing,
        serviceLifecycle: ServiceDraining,
        serviceCloseRequested: true,
        newAdmissionRejected: true,
        subscriptionStopSignalled: true,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action raiseFastApiServiceCloseError = all {
    state.asyncSystem.lifespanPhase == LifespanClosing,
    state' = {
      asyncSystem: {
        lifespanCloseError: true,
        lifespanPrimaryErrorPreserved:
          state.asyncSystem.lifespanPrimaryError,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action finishFastApiLifespan = all {
    state.asyncSystem.lifespanPhase == LifespanClosing,
    or {
      state.asyncSystem.serviceLifecycle == ServiceClosed,
      state.asyncSystem.lifespanCloseError,
    },
    state' = {
      asyncSystem: {
        lifespanPhase: LifespanExited,
        lifespanPrimaryErrorPreserved:
          not(state.asyncSystem.lifespanPrimaryError)
            or state.asyncSystem.lifespanPrimaryErrorPreserved,
        ...state.asyncSystem
      },
      ...state
    },
  }

  action configureDurableV3Target(
    generation,
    manifestIdentity,
    sourceIds
  ) = all {
    not(state.durableV3.operationPresent),
    state.durableV3.headState != HeadTombstoned,
    generation.in(GENERATIONS),
    generation > 0,
    manifestIdentity.in(KEYED_IDENTITIES),
    manifestIdentity > 0,
    sourceIds.forall(id => id.in(PHYSICAL_PIPELINE_IDS)),
    sourceIds.size() > 0,
    generation >= state.durableV3.headGeneration,
    (generation == state.durableV3.headGeneration)
      .implies(
        manifestIdentity
          == state.durableV3.headManifestIdentity
      ),
    state' = {
      durableV3: {
        targetGeneration: generation,
        targetManifestIdentity: manifestIdentity,
        targetSourceIds: sourceIds,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        sourceLocksHeld: false,
        sourceLockOrder: List(),
        ...state.durableV3
      },
      ...state
    },
  }

  // This action is the finite abstraction of each v3 ledger transaction's
  // outermost advisory-xact-lock loop. The canonical order is independent of
  // which logical pipeline currently owns the IDs.
  action acquireExactDurableV3SourceLocks = all {
    not(state.durableV3.sourceLocksHeld),
    state' = {
      durableV3: {
        sourceLocksHeld: true,
        sourceLockOrder:
          canonicalV3SourceLockOrder(
            state.durableV3.currentSourceIds,
            state.durableV3.targetSourceIds
          ),
        ...state.durableV3
      },
      ...state
    },
  }

  action beginDurableV3Operation(kind, operationId) = all {
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    v3SourceLocksStrictlyIncrease(state),
    not(state.durableV3.operationPresent),
    state.durableV3.headState != HeadTombstoned,
    operationId.in(DURABLE_OPERATION_IDS),
    not(state.durableV3.completionPresent.get(operationId)),
    kind.in(Set(
      DurableApply,
      DurableResnapshot,
      DurableDecommission
    )),
    (kind == DurableApply).implies(or {
      state.durableV3.headState == HeadAbsent,
      and {
        state.durableV3.headState == HeadServing,
        state.durableV3.targetGeneration
          > state.durableV3.headGeneration,
      },
    }),
    (kind == DurableResnapshot).implies(and {
      state.durableV3.headState == HeadServing,
      state.durableV3.targetGeneration
        >= state.durableV3.headGeneration,
      state.durableV3.targetGeneration
        <= state.durableV3.headGeneration + 1,
    }),
    (kind == DurableDecommission).implies(and {
      state.durableV3.headState == HeadServing,
      state.durableV3.targetGeneration
        == state.durableV3.headGeneration,
      state.durableV3.targetManifestIdentity
        == state.durableV3.headManifestIdentity,
    }),
    state' = {
      durableV3: {
        headState: HeadPoisoned,
        operationPresent: true,
        operationId: operationId,
        operationKind: kind,
        operationPhase:
          if (kind == DurableApply)
            DurableApplying
          else if (kind == DurableResnapshot)
            DurableResetting
          else
            DurableDecommissioning,
        operationCheckpoint: DurableIntentRecorded,
        ownerEpoch: 1,
        stateEpoch: 1,
        operationSourceGeneration:
          state.durableV3.headGeneration,
        operationSourceManifestIdentity:
          state.durableV3.headManifestIdentity,
        operationSourceIds:
          state.durableV3.currentSourceIds,
        recoveryInspectionPresent: false,
        recoveryOperationId: 0,
        recoveryOwnerEpoch: 0,
        recoveryStateEpoch: 0,
        formerWorkerTerminationEstablished: false,
        staleRecoveryAuthorityRejected: false,
        sourceLocksHeld: false,
        readAttempted: false,
        readAdmitted: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        ...state.durableV3
      },
      ...state
    },
  }

  // Inspection copies recovery authority but does not increment either epoch
  // and does not claim ownership.
  action inspectDurableV3RecoveryAuthority = all {
    state.durableV3.operationPresent,
    state' = {
      durableV3: {
        recoveryInspectionPresent: true,
        recoveryOperationId: state.durableV3.operationId,
        recoveryOwnerEpoch: state.durableV3.ownerEpoch,
        recoveryStateEpoch: state.durableV3.stateEpoch,
        ...state.durableV3
      },
      ...state
    },
  }

  // An operator/recovery coordinator supplies this fact only after proving the
  // former SDK worker or process ended. It is intentionally not inferred from
  // elapsed time, a stopped backend observation, or operation epochs.
  action establishFormerDurableV3WorkerTermination = all {
    state.durableV3.operationPresent,
    state.durableV3.recoveryInspectionPresent,
    state' = {
      durableV3: {
        formerWorkerTerminationEstablished: true,
        ...state.durableV3
      },
      ...state
    },
  }

  action explicitlyTakeOverDurableV3Operation = all {
    v3CrossProcessTakeoverAdmissible(state),
    state' = {
      durableV3: {
        ownerEpoch: state.durableV3.ownerEpoch + 1,
        stateEpoch: state.durableV3.stateEpoch + 1,
        formerWorkerTerminationEstablished: false,
        staleRecoveryAuthorityRejected: false,
        sourceLocksHeld: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action rejectStaleDurableV3RecoveryAuthority = all {
    state.durableV3.operationPresent,
    state.durableV3.recoveryInspectionPresent,
    not(v3RecoveryAuthorityCurrent(state)),
    state' = {
      durableV3: {
        staleRecoveryAuthorityRejected: true,
        ...state.durableV3
      },
      ...state
    },
  }

  action recordDurableV3ResetVerified = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state.durableV3.operationKind.in(Set(
      DurableResnapshot,
      DurableDecommission
    )),
    state.durableV3.operationCheckpoint
      == DurableIntentRecorded,
    state' = {
      durableV3: {
        headState: HeadPoisoned,
        operationCheckpoint: DurableResetVerified,
        stateEpoch: state.durableV3.stateEpoch + 1,
        sourceContinuity: ResnapshotRequired,
        sourceLocksHeld: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        readAdmitted: false,
        ...state.durableV3
      },
      ...state
    },
  }

  // RESETTING -> APPLYING is itself an explicit takeover of the same
  // resnapshot UUID; the incremented epochs fence the reset worker.
  action resumeDurableV3ResnapshotApply = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.formerWorkerTerminationEstablished,
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state.durableV3.operationKind == DurableResnapshot,
    state.durableV3.operationPhase == DurableResetting,
    state.durableV3.operationCheckpoint
      == DurableResetVerified,
    state' = {
      durableV3: {
        operationPhase: DurableApplying,
        ownerEpoch: state.durableV3.ownerEpoch + 1,
        stateEpoch: state.durableV3.stateEpoch + 1,
        formerWorkerTerminationEstablished: false,
        sourceLocksHeld: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action recordDurableV3BackendVerified = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    or {
      and {
        state.durableV3.operationKind == DurableApply,
        state.durableV3.operationPhase == DurableApplying,
        state.durableV3.operationCheckpoint
          == DurableIntentRecorded,
      },
      and {
        state.durableV3.operationKind == DurableResnapshot,
        state.durableV3.operationPhase == DurableApplying,
        state.durableV3.operationCheckpoint
          == DurableResetVerified,
      },
      and {
        state.durableV3.operationKind == DurableDecommission,
        state.durableV3.operationPhase
          == DurableDecommissioning,
        state.durableV3.operationCheckpoint
          == DurableResetVerified,
      },
    },
    state' = {
      durableV3: {
        operationCheckpoint: DurableBackendVerified,
        stateEpoch: state.durableV3.stateEpoch + 1,
        sourceLocksHeld: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action poisonDurableV3Operation = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state' = {
      durableV3: {
        headState: HeadPoisoned,
        operationPhase: DurableOperationPoisoned,
        stateEpoch: state.durableV3.stateEpoch + 1,
        sourceLocksHeld: false,
        readAdmitted: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action finalizeDurableV3ServingRevision = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state.durableV3.operationKind.in(Set(
      DurableApply,
      DurableResnapshot
    )),
    state.durableV3.operationPhase == DurableApplying,
    state.durableV3.operationCheckpoint
      == DurableBackendVerified,
    not(state.durableV3.completionPresent.get(
      state.durableV3.operationId
    )),
    state' = {
      durableV3: {
        revisionGenerations:
          state.durableV3.revisionGenerations.append(
            state.durableV3.targetGeneration
          ),
        revisionManifestIdentities:
          state.durableV3.revisionManifestIdentities.append(
            state.durableV3.targetManifestIdentity
          ),
        completionPresent:
          state.durableV3.completionPresent.set(
            state.durableV3.operationId,
            true
          ),
        completionKind:
          state.durableV3.completionKind.set(
            state.durableV3.operationId,
            state.durableV3.operationKind
          ),
        completionSourceGeneration:
          state.durableV3.completionSourceGeneration.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceGeneration
          ),
        completionSourceManifestIdentity:
          state.durableV3.completionSourceManifestIdentity.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceManifestIdentity
          ),
        completionSourceIds:
          state.durableV3.completionSourceIds.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceIds
          ),
        completionTargetGeneration:
          state.durableV3.completionTargetGeneration.set(
            state.durableV3.operationId,
            state.durableV3.targetGeneration
          ),
        completionTargetManifestIdentity:
          state.durableV3.completionTargetManifestIdentity.set(
            state.durableV3.operationId,
            state.durableV3.targetManifestIdentity
          ),
        completionTargetIds:
          state.durableV3.completionTargetIds.set(
            state.durableV3.operationId,
            state.durableV3.targetSourceIds
          ),
        completionResult:
          state.durableV3.completionResult.set(
            state.durableV3.operationId,
            DurableServingCompletion
          ),
        completionRetryMatched: false,
        completionConflictRejected: false,
        headState: HeadServing,
        headGeneration: state.durableV3.targetGeneration,
        headManifestIdentity:
          state.durableV3.targetManifestIdentity,
        currentSourceIds: state.durableV3.targetSourceIds,
        operationPresent: false,
        operationId: 0,
        operationKind: DurableNoOperation,
        operationPhase: DurableNoPhase,
        operationCheckpoint: DurableNoCheckpoint,
        ownerEpoch: 0,
        stateEpoch: 0,
        operationSourceGeneration: 0,
        operationSourceManifestIdentity: 0,
        operationSourceIds: Set(),
        recoveryInspectionPresent: false,
        recoveryOperationId: 0,
        recoveryOwnerEpoch: 0,
        recoveryStateEpoch: 0,
        formerWorkerTerminationEstablished: false,
        sourceLocksHeld: false,
        readAttempted: false,
        readAdmitted: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        sourceContinuity:
          if (
            state.durableV3.operationKind
              == DurableResnapshot
          )
            NoLossDetected
          else
            state.durableV3.sourceContinuity,
        ...state.durableV3
      },
      ...state
    },
  }

  action finalizeDurableV3Tombstone = all {
    v3RecoveryAuthorityCurrent(state),
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    state.durableV3.operationKind
      == DurableDecommission,
    state.durableV3.operationPhase
      == DurableDecommissioning,
    state.durableV3.operationCheckpoint
      == DurableBackendVerified,
    not(state.durableV3.completionPresent.get(
      state.durableV3.operationId
    )),
    state' = {
      durableV3: {
        completionPresent:
          state.durableV3.completionPresent.set(
            state.durableV3.operationId,
            true
          ),
        completionKind:
          state.durableV3.completionKind.set(
            state.durableV3.operationId,
            state.durableV3.operationKind
          ),
        completionSourceGeneration:
          state.durableV3.completionSourceGeneration.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceGeneration
          ),
        completionSourceManifestIdentity:
          state.durableV3.completionSourceManifestIdentity.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceManifestIdentity
          ),
        completionSourceIds:
          state.durableV3.completionSourceIds.set(
            state.durableV3.operationId,
            state.durableV3.operationSourceIds
          ),
        completionTargetGeneration:
          state.durableV3.completionTargetGeneration.set(
            state.durableV3.operationId,
            state.durableV3.targetGeneration
          ),
        completionTargetManifestIdentity:
          state.durableV3.completionTargetManifestIdentity.set(
            state.durableV3.operationId,
            state.durableV3.targetManifestIdentity
          ),
        completionTargetIds:
          state.durableV3.completionTargetIds.set(
            state.durableV3.operationId,
            state.durableV3.targetSourceIds
          ),
        completionResult:
          state.durableV3.completionResult.set(
            state.durableV3.operationId,
            DurableTombstoneCompletion
          ),
        completionRetryMatched: false,
        completionConflictRejected: false,
        headState: HeadTombstoned,
        currentSourceIds: Set(),
        operationPresent: false,
        operationId: 0,
        operationKind: DurableNoOperation,
        operationPhase: DurableNoPhase,
        operationCheckpoint: DurableNoCheckpoint,
        ownerEpoch: 0,
        stateEpoch: 0,
        operationSourceGeneration: 0,
        operationSourceManifestIdentity: 0,
        operationSourceIds: Set(),
        recoveryInspectionPresent: false,
        recoveryOperationId: 0,
        recoveryOwnerEpoch: 0,
        recoveryStateEpoch: 0,
        formerWorkerTerminationEstablished: false,
        sourceLocksHeld: false,
        readAttempted: false,
        readAdmitted: false,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        ...state.durableV3
      },
      ...state
    },
  }

  // A caller-keyed apply against an already-serving exact deployment records
  // its result inside the existing admission transaction. It creates no
  // operation row, revision, ownership change, or backend dispatch.
  action recordIdempotentDurableV3ServingReceipt(operationId) = all {
    state.durableV3.sourceLocksHeld,
    v3SourceLockOrderExact(state),
    v3SourceLocksStrictlyIncrease(state),
    state.durableV3.headState == HeadServing,
    not(state.durableV3.operationPresent),
    operationId.in(DURABLE_OPERATION_IDS),
    not(state.durableV3.completionPresent.get(operationId)),
    state.durableV3.targetGeneration
      == state.durableV3.headGeneration,
    state.durableV3.targetManifestIdentity
      == state.durableV3.headManifestIdentity,
    state.durableV3.targetSourceIds
      == state.durableV3.currentSourceIds,
    state' = {
      durableV3: {
        completionPresent:
          state.durableV3.completionPresent.set(
            operationId,
            true
          ),
        completionKind:
          state.durableV3.completionKind.set(
            operationId,
            DurableApply
          ),
        completionSourceGeneration:
          state.durableV3.completionSourceGeneration.set(
            operationId,
            state.durableV3.headGeneration
          ),
        completionSourceManifestIdentity:
          state.durableV3.completionSourceManifestIdentity.set(
            operationId,
            state.durableV3.headManifestIdentity
          ),
        completionSourceIds:
          state.durableV3.completionSourceIds.set(
            operationId,
            state.durableV3.currentSourceIds
          ),
        completionTargetGeneration:
          state.durableV3.completionTargetGeneration.set(
            operationId,
            state.durableV3.headGeneration
          ),
        completionTargetManifestIdentity:
          state.durableV3.completionTargetManifestIdentity.set(
            operationId,
            state.durableV3.headManifestIdentity
          ),
        completionTargetIds:
          state.durableV3.completionTargetIds.set(
            operationId,
            state.durableV3.currentSourceIds
          ),
        completionResult:
          state.durableV3.completionResult.set(
            operationId,
            DurableServingCompletion
          ),
        completionRetryMatched: false,
        completionConflictRejected: false,
        sourceLocksHeld: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action retryExactDurableV3Completion(
    operationId,
    kind,
    sourceGeneration,
    sourceManifestIdentity,
    sourceIds,
    targetGeneration,
    targetManifestIdentity,
    targetIds,
    result
  ) = all {
    v3CompletionReceiptMatches(
      state.durableV3,
      operationId,
      kind,
      sourceGeneration,
      sourceManifestIdentity,
      sourceIds,
      targetGeneration,
      targetManifestIdentity,
      targetIds,
      result
    ),
    not(state.durableV3.operationPresent),
    state' = {
      durableV3: {
        completionRetryMatched: true,
        completionConflictRejected: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action rejectConflictingDurableV3CompletionReuse(
    operationId,
    kind,
    sourceGeneration,
    sourceManifestIdentity,
    sourceIds,
    targetGeneration,
    targetManifestIdentity,
    targetIds,
    result
  ) = all {
    operationId.in(DURABLE_OPERATION_IDS),
    state.durableV3.completionPresent.get(operationId),
    not(v3CompletionReceiptMatches(
      state.durableV3,
      operationId,
      kind,
      sourceGeneration,
      sourceManifestIdentity,
      sourceIds,
      targetGeneration,
      targetManifestIdentity,
      targetIds,
      result
    )),
    not(state.durableV3.operationPresent),
    state' = {
      durableV3: {
        completionRetryMatched: false,
        completionConflictRejected: true,
        ...state.durableV3
      },
      ...state
    },
  }

  action attemptDurableV3PreparedRead = all {
    state' = {
      durableV3: {
        readAttempted: true,
        readAdmitted: and {
          state.durableV3.headState == HeadServing,
          not(state.durableV3.operationPresent),
          state.durableV3.sourceContinuity
            == NoLossDetected,
        },
        ...state.durableV3
      },
      ...state
    },
  }

  action recordDurableV3StructuralEvidence(catalogMatches) = all {
    state.durableV3.headState == HeadServing,
    not(state.durableV3.operationPresent),
    state' = {
      durableV3: {
        structuralReadiness:
          if (
            catalogMatches
              and state.durableV3.sourceContinuity
                == NoLossDetected
          )
            StructuralReady
          else
            StructuralUnknown,
        structuralEvidenceCurrent: true,
        structuralCatalogMatches: catalogMatches,
        structuralEvidenceGeneration:
          state.durableV3.headGeneration,
        structuralEvidenceManifestIdentity:
          state.durableV3.headManifestIdentity,
        ...state.durableV3
      },
      ...state
    },
  }

  action expireDurableV3StructuralEvidence = all {
    state.durableV3.structuralEvidenceCurrent,
    state' = {
      durableV3: {
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action detectDurableV3ContinuityLoss = all {
    state.durableV3.headState != HeadTombstoned,
    state' = {
      durableV3: {
        sourceContinuity: ResnapshotRequired,
        structuralReadiness: StructuralUnknown,
        structuralEvidenceCurrent: false,
        readAdmitted: false,
        ...state.durableV3
      },
      ...state
    },
  }

  action observeFreshnessWithoutAuthenticatedFrontier = all {
    not(state.durableV3.authenticatedSourceFrontier),
    state' = {
      durableV3: {
        freshnessReadiness: FreshnessUnknown,
        ...state.durableV3
      },
      ...state
    },
  }

  // Shared leases fence one synchronous prepared read. Exclusive leases fence
  // reset/apply/start/decommission. Neither kind can overlap the other.
  action acquireSharedReadLease = all {
    not(state.exclusiveMutationLease),
    state.sharedReadLeases < MAX_SHARED_READ_LEASES,
    state' = {
      sharedReadLeases: state.sharedReadLeases + 1,
      ...state
    },
  }

  action releaseSharedReadLease = all {
    state.sharedReadLeases > 0,
    state' = {
      sharedReadLeases: state.sharedReadLeases - 1,
      ...state
    },
  }

  action acquireExclusiveMutationLease = all {
    not(state.exclusiveMutationLease),
    state.sharedReadLeases == 0,
    state' = {
      exclusiveMutationLease: true,
      controlLiveValidationRevision: -1,
      ...state
    },
  }

  action releaseExclusiveMutationLease = all {
    state.exclusiveMutationLease,
    state' = {
      exclusiveMutationLease: false,
      controlLiveValidationRevision: -1,
      ...state
    },
  }

  pure def controlLiveRevalidationAdmissible(s) = and {
    s.exclusiveMutationLease,
    postgresObservedIdentityMatchesManifest(s),
  }

  // The revision abstracts Feldera runtime identity, native-CDC capability,
  // schema, and strict preflight. Physical PostgreSQL identity equality is
  // explicit. Apply/reset/start/resume/decommission perform this observation
  // only after acquiring the exclusive lease and before ledger, backend, or
  // destructive connector-state work.
  action revalidateControlRuntimeUnderExclusiveLease = all {
    controlLiveRevalidationAdmissible(state),
    state' = {
      controlLiveValidationRevision:
        state.controlObservationRevision,
      ...state
    },
  }

  action attemptPreparedRead(generation) = all {
    generation.in(GENERATIONS),
    state' = {
      lastPreparedReadGeneration: generation,
      lastPreparedReadAdmitted:
        preparedReadAdmissible(state, generation),
      lastPreparedReadUsedLockSession:
        preparedReadAdmissible(state, generation)
          and state.sharedLockLedgerSameConnectable,
      ...state
    },
  }

  // execute_for_manifest retains its shared lease across the synchronous data
  // callback, then re-observes both executable content and a concrete
  // RUNNING/PAUSED serving state before releasing the buffered result.
  action bufferPreparedDataCallbackResult(generation) = all {
    generation.in(GENERATIONS),
    not(state.preparedDataCallbackResultBuffered),
    preparedDataReadAdmissible(state, generation),
    state' = {
      preparedDataCallbackExpectedGeneration: generation,
      preparedDataCallbackResultBuffered: true,
      preparedDataCallbackPostProbeExact: false,
      preparedDataCallbackResultDelivered: false,
      preparedDataCallbackResultDiscarded: false,
      lastError: NoError,
      ...state
    },
  }

  action postVerifyPreparedDataCallback = all {
    state.preparedDataCallbackResultBuffered,
    state.sharedReadLeases > 0,
    not(state.exclusiveMutationLease),
    state' = {
      preparedDataCallbackResultBuffered: false,
      preparedDataCallbackPostProbeExact:
        preparedDataReadAdmissible(
          state,
          state.preparedDataCallbackExpectedGeneration
        ),
      preparedDataCallbackResultDelivered:
        preparedDataReadAdmissible(
          state,
          state.preparedDataCallbackExpectedGeneration
        ),
      preparedDataCallbackResultDiscarded:
        not(preparedDataReadAdmissible(
          state,
          state.preparedDataCallbackExpectedGeneration
        )),
      lastError:
        if (preparedDataReadAdmissible(
          state,
          state.preparedDataCallbackExpectedGeneration
        ))
          NoError
        else
          ControllerDrift,
      ...state
    },
  }

  action configureInvalidHttpReadTimeout = all {
    not(state.subscriptionReadInFlight),
    not(state.subscriptionReadBatchBuffered),
    state' = {
      httpReadTimeoutFinitePositive: false,
      lastError: HttpTimeoutInvalid,
      ...state
    },
  }

  action configureInvalidHttpConnectTimeout = all {
    not(state.subscriptionReadInFlight),
    not(state.subscriptionReadBatchBuffered),
    state' = {
      httpConnectTimeoutFinitePositive: false,
      lastError: HttpTimeoutInvalid,
      ...state
    },
  }

  action restoreFinitePositiveHttpTimeouts = all {
    not(state.subscriptionReadInFlight),
    not(state.subscriptionReadBatchBuffered),
    state' = {
      httpReadTimeoutFinitePositive: true,
      httpConnectTimeoutFinitePositive: true,
      lastError: NoError,
      ...state
    },
  }

  // This transition includes the exact pre-read RUNNING/content probe and
  // releases only this subscription's shared lease before the SDK may block.
  // Another prepared reader may still own a different shared lease.
  action beginSubscriptionHttpRead(generation) = all {
    generation.in(GENERATIONS),
    not(state.subscriptionReadInFlight),
    not(state.subscriptionReadBatchBuffered),
    preparedSubscriptionReadAdmissible(state, generation),
    state' = {
      sharedReadLeases: state.sharedReadLeases - 1,
      subscriptionReadInFlight: true,
      subscriptionReadOwnsSharedLease: false,
      subscriptionReadExpectedGeneration: generation,
      subscriptionReadPreProbeExact: true,
      subscriptionReadBatchBuffered: false,
      subscriptionReadPostProbeExact: false,
      subscriptionReadBatchDelivered: false,
      subscriptionReadBatchDiscarded: false,
      lastError: NoError,
      ...state
    },
  }

  action completeSubscriptionHttpRead = all {
    state.subscriptionReadInFlight,
    state' = {
      subscriptionReadInFlight: false,
      subscriptionReadOwnsSharedLease: false,
      subscriptionReadBatchBuffered: true,
      ...state
    },
  }

  // The post-read probe owns a newly acquired short shared lease. A mutation
  // or tag-stable executable drift that won during the network read makes the
  // exact predicate false, discarding rather than yielding the buffered batch.
  action postProbeSubscriptionHttpRead = all {
    state.subscriptionReadBatchBuffered,
    state.sharedReadLeases > 0,
    not(state.exclusiveMutationLease),
    state' = {
      subscriptionReadBatchBuffered: false,
      subscriptionReadPostProbeExact:
        preparedSubscriptionReadAdmissible(
          state,
          state.subscriptionReadExpectedGeneration
        ),
      subscriptionReadBatchDelivered:
        preparedSubscriptionReadAdmissible(
          state,
          state.subscriptionReadExpectedGeneration
        ),
      subscriptionReadBatchDiscarded:
        not(preparedSubscriptionReadAdmissible(
          state,
          state.subscriptionReadExpectedGeneration
        )),
      lastError:
        if (preparedSubscriptionReadAdmissible(
          state,
          state.subscriptionReadExpectedGeneration
        ))
          NoError
        else
          ControllerDrift,
      ...state
    },
  }

  // Built-in lock/ledger components share the lock-owning SQLAlchemy session
  // only for object-identical connectables. Distinct connectables retain the
  // generic shared-lock plus independent ledger-pool path.
  action configureDistinctLockAndLedgerConnectables = all {
    state.sharedReadLeases == 0,
    not(state.exclusiveMutationLease),
    state' = {
      sharedLockLedgerSameConnectable: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  // Facade preparation copies every concrete PostgreSQL ledger location into
  // its default reader, including a non-default physical ownership table.
  action configureCustomOwnershipTable(tableId) = all {
    tableId.in(Set(1, 2)),
    state.controlDurableGeneration == 0,
    not(state.exclusiveMutationLease),
    state.sharedReadLeases == 0,
    state' = {
      ledgerOwnershipTableId: tableId,
      inspectionReaderOwnershipTableId: tableId,
      ...state
    },
  }

  // A foreign logical pipeline may claim an otherwise unowned physical ID.
  // Target admission must observe and reject this global conflict.
  action claimPhysicalIdForForeignPipeline(pipelineId) = all {
    pipelineId.in(PHYSICAL_PIPELINE_IDS),
    state.physicalOwner.get(pipelineId) == PhysicalUnowned,
    not(pipelineId.in(state.controlPriorPhysicalIds)),
    state' = {
      physicalOwner: state.physicalOwner.set(
        pipelineId,
        PhysicalOwnedByForeign
      ),
      ...state
    },
  }

  action rotateDeploymentIdentityKeyWithoutMigration = all {
    state' = {
      deploymentIdentityKeyShared: false,
      keyedIdentitiesAuthenticated: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action restoreDeploymentIdentityKey = all {
    state' = {
      deploymentIdentityKeyShared: true,
      keyedIdentitiesAuthenticated: true,
      ...state
    },
  }

  // Feldera's builder can consult process environment outside its constructor.
  // Either effective override changes compiler inputs without changing the
  // authenticated CompiledProgram and is therefore rejected before deploy.
  action observeRuntimeVersionEnvironmentOverride = all {
    not(state.deployed),
    state.status.in(Set(NotFound, Failed)),
    state' = {
      runtimeVersionOverridePresent: true,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: RuntimeOverrideRejected,
      ...state
    },
  }

  action observePlatformCompilerEnvironmentOverride = all {
    not(state.deployed),
    state.status.in(Set(NotFound, Failed)),
    state' = {
      platformCompilerOverridePresent: true,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: RuntimeOverrideRejected,
      ...state
    },
  }

  action clearRuntimeCompilerEnvironmentOverrides = all {
    not(state.deployed),
    state' = {
      runtimeVersionOverridePresent: false,
      platformCompilerOverridePresent: false,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: NoError,
      ...state
    },
  }

  action omitExplicitPinnedRuntimeConfiguration = all {
    not(state.deployed),
    state.status.in(Set(NotFound, Failed)),
    state' = {
      submittedNormalizedRuntimeConfigIdentity: 0,
      runtimeConfigSubmittedExplicitly: false,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: DeploymentContractRejected,
      ...state
    },
  }

  action restoreExplicitPinnedRuntimeConfiguration = all {
    not(state.deployed),
    state' = {
      submittedNormalizedRuntimeConfigIdentity:
        state.desiredNormalizedRuntimeConfigIdentity,
      runtimeConfigDerivedLocally: true,
      runtimeConfigSubmittedExplicitly: true,
      programValidation: ValidationNotRun,
      deploymentEnabled: false,
      preflightRevalidated: false,
      lastError: NoError,
      ...state
    },
  }

  // The keyed tags remain unchanged while one bound executable input differs.
  // The aggregate covers exact SQL, both UDF inputs, and the pinned program
  // configuration. Full runtime-root equality is modeled independently below.
  action driftDeployedExecutableContentWithoutChangingTags = all {
    state.deployed,
    state.deployedProgramIdentity == state.desiredProgramIdentity,
    state' = {
      deployedExecutableContentIdentity:
        if (state.desiredProgramIdentity == 1) 2 else 1,
      deployedExecutableObservationAtomic: true,
      lastError: ControllerDrift,
      ...state
    },
  }

  action observeIncompleteDeployedExecutableContent = all {
    state.deployed,
    state' = {
      deployedExecutableObservationAtomic: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  // The pinned runtime root is exact. These perturbations retain SQL/UDF/tags
  // while changing only a server default leaf or the root shape.
  action driftDeployedNormalizedRuntimeConfigRoot = all {
    state.deployed,
    state.deployedNormalizedRuntimeConfigIdentity
      == state.desiredNormalizedRuntimeConfigIdentity,
    state' = {
      deployedNormalizedRuntimeConfigIdentity: 2,
      lastError: ControllerDrift,
      ...state
    },
  }

  // ABA perturbations restore tags and executable content. UUID change proves
  // delete/recreate; version advance under the same UUID proves mutate/restore.
  action deleteRecreateDeployedBackendWithSameContentAndTags = all {
    state.deployed,
    state.deployedBackendPipelineUuid > 0,
    state' = {
      deployedBackendPipelineUuid:
        if (state.deployedBackendPipelineUuid == 1) 2 else 1,
      deployedBackendCoreVersion: 1,
      lastError: ControllerDrift,
      ...state
    },
  }

  action mutateRestoreDeployedBackendWithSameContentAndTags = all {
    state.deployed,
    state.deployedBackendPipelineUuid > 0,
    state.deployedBackendCoreVersion < 6,
    state' = {
      deployedBackendCoreVersion:
        state.deployedBackendCoreVersion + 1,
      lastError: ControllerDrift,
      ...state
    },
  }

  // Migration may expose a pre-amendment row with no UUID/version. It remains
  // observable for diagnosis but can authorize neither reuse nor reads.
  action observeLegacyLedgerWithoutBackendIdentity = all {
    state.ledgerGeneration > 0,
    state' = {
      status: Failed,
      initialized: false,
      ledgerBackendPipelineUuid: 0,
      ledgerBackendCoreVersion: 0,
      ledgerBackendIdentityTrusted: false,
      deploymentEnabled: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action driftControlExecutableContentWithoutChangingIdentity = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlDurableGeneration > 0,
    state' = {
      controlBackendExecutableContentIdentity:
        if (state.controlPriorProgramIdentity == 1) 2 else 1,
      controlBackendExecutableObservationAtomic: true,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action observeIncompleteControlExecutableContent = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlDurableGeneration > 0,
    state' = {
      controlBackendExecutableObservationAtomic: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action driftControlNormalizedRuntimeConfigRoot = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlDurableGeneration > 0,
    state' = {
      controlBackendNormalizedRuntimeConfigIdentity: 2,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action deleteRecreateControlBackendWithSameContentAndTags = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlBackendPipelineUuid > 0,
    state' = {
      controlBackendPipelineUuid:
        if (state.controlBackendPipelineUuid == 1) 2 else 1,
      controlBackendCoreVersion: 1,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action mutateRestoreControlBackendWithSameContentAndTags = all {
    state.controlBackendIdentity == ControlBackendPrior,
    state.controlBackendPipelineUuid > 0,
    state.controlBackendCoreVersion < 6,
    state' = {
      controlBackendCoreVersion:
        state.controlBackendCoreVersion + 1,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  action observeLegacyControlLedgerWithoutBackendIdentity = all {
    state.controlDurableGeneration > 0,
    state.controlBackendIdentity == ControlBackendPrior,
    state' = {
      controlDurableBackendPipelineUuid: 0,
      controlDurableBackendCoreVersion: 0,
      controlDurableBackendIdentityTrusted: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      lastError: ControllerDrift,
      ...state
    },
  }

  // Preparing a target changes no backend or ledger state. Same physical IDs
  // model SQL/view changes; changed IDs model publication/table/endpoint
  // identity changes whose target state must already be clean.
  action configureNextSameIdentityControlTarget = all {
    state.controlDurableGeneration > 0,
    state.controlDurableGeneration < 3,
    not(state.pipelineNameTombstoned),
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state.controlBackendIdentity.in(Set(
      ControlBackendPrior,
      ControlBackendMissing
    )),
    state' = {
      controlTargetGeneration:
        state.controlDurableGeneration + 1,
      controlTargetManifestIdentity:
        state.controlDurableGeneration + 1,
      controlTargetProgramIdentity:
        state.controlDurableGeneration + 1,
      controlTargetPhysicalIds:
        state.controlPriorPhysicalIds,
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      verifiedResetCompleted: false,
      resetMayBePartial: false,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      pendingTargetBackendObservedBeforeReassert: false,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      ...state
    },
  }

  action configureNextChangedIdentityControlTarget = all {
    state.controlDurableGeneration == 1,
    not(state.pipelineNameTombstoned),
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state.controlBackendIdentity.in(Set(
      ControlBackendPrior,
      ControlBackendMissing
    )),
    state' = {
      controlTargetGeneration: 2,
      controlTargetManifestIdentity: 2,
      controlTargetProgramIdentity: 2,
      controlTargetPhysicalIds: Set(1),
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      verifiedResetCompleted: false,
      resetMayBePartial: false,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      pendingTargetBackendObservedBeforeReassert: false,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      ...state
    },
  }

  action configureCurrentGenerationControlReset = all {
    state.controlDurableGeneration > 0,
    not(state.pipelineNameTombstoned),
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state.controlBackendIdentity.in(Set(
      ControlBackendPrior,
      ControlBackendMissing
    )),
    state' = {
      controlTargetGeneration: state.controlDurableGeneration,
      controlTargetManifestIdentity:
        state.controlDurableManifestIdentity,
      controlTargetProgramIdentity:
        state.controlPriorProgramIdentity,
      controlTargetPhysicalIds:
        state.controlPriorPhysicalIds,
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      verifiedResetCompleted: false,
      resetMayBePartial: false,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action acknowledgeControlResetDestruction = all {
    state' = {
      resetDestructiveAcknowledged: true,
      ...state
    },
  }

  action acknowledgeControlStartResnapshot = all {
    state' = {
      controlStartAcknowledged: true,
      ...state
    },
  }

  action acknowledgeControlDecommissionDestruction = all {
    state' = {
      decommissionDestructiveAcknowledged: true,
      ...state
    },
  }

  action makeTargetConnectorStateDirty(pipelineId) = all {
    pipelineId.in(state.controlTargetPhysicalIds),
    state' = {
      connectorSlotsPresent:
        state.connectorSlotsPresent.set(pipelineId, true),
      connectorRowsPresent:
        state.connectorRowsPresent.set(pipelineId, true),
      ...state
    },
  }

  // Slot drops survive SQL rollback. This transition deliberately leaves ETL
  // rows so exact retry is the only safe completion path.
  action failResetAfterNontransactionalSlotDrop = all {
    resetForResnapshotAdmissible(state),
    state.controlPriorPhysicalIds.size() > 0,
    state' = {
      connectorSlotsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorSlotsPresent.get(pipelineId)
        ),
      connectorRowsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            true
          else
            state.connectorRowsPresent.get(pipelineId)
        ),
      verifiedResetCompleted: false,
      resetMayBePartial: true,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      ...state
    },
  }

  action finishVerifiedControlReset = all {
    resetForResnapshotAdmissible(state),
    state' = {
      connectorSlotsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorSlotsPresent.get(pipelineId)
        ),
      connectorRowsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorRowsPresent.get(pipelineId)
        ),
      verifiedResetCompleted: true,
      resetMayBePartial: false,
      resnapshotTokenPresent: true,
      resnapshotTokenAuthenticationValid: true,
      tokenPriorProgramRevalidated: true,
      tokenPriorGeneration: state.controlDurableGeneration,
      tokenPriorManifestIdentity:
        state.controlDurableManifestIdentity,
      tokenPriorProgramIdentity:
        state.controlPriorProgramIdentity,
      tokenPriorCompiledProgramIdentity:
        state.controlPriorProgramIdentity,
      tokenPriorPhysicalIds: state.controlPriorPhysicalIds,
      tokenTargetGeneration: state.controlTargetGeneration,
      tokenTargetManifestIdentity:
        state.controlTargetManifestIdentity,
      tokenTargetProgramIdentity:
        state.controlTargetProgramIdentity,
      tokenTargetPhysicalIds: state.controlTargetPhysicalIds,
      ...state
    },
  }

  action loseProcessLocalResnapshotToken = all {
    state.resnapshotTokenPresent,
    state' = {
      verifiedResetCompleted: false,
      resnapshotTokenPresent: false,
      resnapshotTokenAuthenticationValid: false,
      tokenPriorProgramRevalidated: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorCompiledProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      ...state
    },
  }

  action changeTargetIdentityAfterToken = all {
    state.resnapshotTokenPresent,
    state.controlTargetManifestIdentity < 3,
    state' = {
      controlTargetManifestIdentity:
        state.controlTargetManifestIdentity + 1,
      controlTargetProgramIdentity:
        state.controlTargetProgramIdentity + 1,
      ...state
    },
  }

  // The concrete token HMAC covers every prior/target binding and the
  // serialized prior CompiledProgram facts. These actions model a hostile
  // object.__setattr__ bypass: fields change but the stored authentication tag
  // does not, so admission must reject the token.
  action tamperResnapshotTokenTargetBinding = all {
    state.resnapshotTokenPresent,
    state.tokenTargetManifestIdentity < 3,
    state' = {
      tokenTargetManifestIdentity:
        state.tokenTargetManifestIdentity + 1,
      resnapshotTokenAuthenticationValid: false,
      ...state
    },
  }

  action tamperResnapshotTokenPriorCompiledProgram = all {
    state.resnapshotTokenPresent,
    state' = {
      tokenPriorCompiledProgramIdentity:
        if (state.tokenPriorProgramIdentity == 1) 2 else 1,
      tokenPriorProgramRevalidated: false,
      resnapshotTokenAuthenticationValid: false,
      ...state
    },
  }

  // Backend success does not yet mutate the ledger. Every attempt submits the
  // complete desired body in an exact PUT and retains that direct response as
  // its sole UUID/version authority. Seeing an exact stopped pending target
  // after uncertainty changes only the diagnostic flag: the target is
  // reasserted and its new causal response replaces the observation.
  action deployControlTargetBackend = all {
    controlApplyAdmissible(state),
    state.controlBackendIdentity.in(Set(
      ControlBackendMissing,
      ControlBackendPrior,
      ControlBackendTarget
    )),
    state.controlBackendCoreVersion < 6,
    state' = {
      pendingTargetBackendObservedBeforeReassert:
        state.controlBackendIdentity == ControlBackendTarget,
      controlBackendIdentity: ControlBackendTarget,
      controlBackendExecutableContentIdentity:
        state.controlTargetProgramIdentity,
      controlBackendExecutableObservationAtomic: true,
      controlBackendNormalizedRuntimeConfigIdentity:
        state.submittedNormalizedRuntimeConfigIdentity,
      controlBackendPipelineUuid:
        if (state.controlBackendPipelineUuid > 0)
          state.controlBackendPipelineUuid
        else
          1,
      controlBackendCoreVersion:
        state.controlBackendCoreVersion + 1,
      controlCausalPipelineUuid:
        if (state.controlBackendPipelineUuid > 0)
          state.controlBackendPipelineUuid
        else
          1,
      controlCausalCoreVersion:
        state.controlBackendCoreVersion + 1,
      controlDeployResponseCausal: true,
      controlDesiredBodyCausallyReasserted: true,
      controlBackendRunning: false,
      controlBackendPaused: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action commitControlLedgerAndOwnership = all {
    controlApplyAdmissible(state),
    state.controlBackendIdentity == ControlBackendTarget,
    controlBackendIdentityMatchesCausalTarget(state),
    state' = {
      controlDurableGeneration: state.controlTargetGeneration,
      controlDurableManifestIdentity:
        state.controlTargetManifestIdentity,
      controlPriorProgramIdentity:
        state.controlTargetProgramIdentity,
      controlDurableBackendPipelineUuid:
        state.controlCausalPipelineUuid,
      controlDurableBackendCoreVersion:
        state.controlCausalCoreVersion,
      controlDurableBackendIdentityTrusted: true,
      controlPriorPhysicalIds:
        state.controlTargetPhysicalIds,
      physicalOwner: ownershipAfterTargetCommit(state),
      controlBackendIdentity: ControlBackendPrior,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      controlBackendRunning: false,
      controlBackendPaused: false,
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action requestControlStartRunning = all {
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state' = {
      controlStartPausedRequested: false,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: false,
      ...state
    },
  }

  action requestControlStartPaused = all {
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state' = {
      controlStartPausedRequested: true,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: false,
      ...state
    },
  }

  action startControlBackend = all {
    controlStartAdmissible(state),
    state' = {
      controlBackendRunning:
        not(state.controlStartPausedRequested),
      controlBackendPaused:
        state.controlStartPausedRequested,
      controlStartMutationIssued: true,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: false,
      connectorSlotsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            true
          else
            state.connectorSlotsPresent.get(pipelineId)
        ),
      connectorRowsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            true
          else
            state.connectorRowsPresent.get(pipelineId)
        ),
      controlStartAcknowledged: false,
      ...state
    },
  }

  // The server may reach RUNNING or PAUSED before the caller receives the
  // start result. Connector state is now expected to be non-pristine.
  action loseControlStartResponseAfterApplied = all {
    state.controlStartMutationIssued,
    controlBackendAtRequestedStartState(state),
    not(state.controlStartResponseUncertain),
    state' = {
      controlStartResponseUncertain: true,
      controlStartRetryRecovered: false,
      ...state
    },
  }

  // Retry authenticates acknowledgement/token/ledger/backend before checking
  // the target state. Exact already-achieved target is a no-op and deliberately
  // does not re-run the clean-state prerequisite for a real start mutation.
  action retryExactTargetControlStart = all {
    state.exclusiveMutationLease,
    state.controlLiveValidationRevision
      == state.controlObservationRevision,
    state.controlStartResponseUncertain,
    state.controlStartAcknowledged,
    deploymentIdentitiesAdmissible(state),
    controlBackendExecutableMatchesClassifiedIdentity(state),
    state.controlDurableGeneration
      == state.controlTargetGeneration,
    state.controlDurableManifestIdentity
      == state.controlTargetManifestIdentity,
    state.controlPriorProgramIdentity
      == state.controlTargetProgramIdentity,
    state.controlBackendIdentity == ControlBackendPrior,
    controlBackendAtRequestedStartState(state),
    (state.controlTargetGeneration == 1)
      or resnapshotTokenMatchesTarget(state),
    state' = {
      controlStartAcknowledged: false,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: true,
      ...state
    },
  }

  action resumeControlBackend = all {
    controlResumeAdmissible(state),
    state' = {
      controlBackendRunning: true,
      controlBackendPaused: false,
      ...state
    },
  }

  action forceStopControlBackend = all {
    state.controlBackendIdentity == ControlBackendPrior,
    controlBackendExecutableMatchesClassifiedIdentity(state),
    state.controlBackendRunning or state.controlBackendPaused,
    state' = {
      controlBackendRunning: false,
      controlBackendPaused: false,
      controlStartMutationIssued: false,
      controlStartResponseUncertain: false,
      controlStartRetryRecovered: false,
      ...state
    },
  }

  // Deletion can succeed before ledger release. Ownership remains until the
  // retry commits the tombstone.
  action deleteBackendBeforeTombstoneCommit = all {
    state.exclusiveMutationLease,
    state.sharedReadLeases == 0,
    state.controlLiveValidationRevision
      == state.controlObservationRevision,
    postgresObservedIdentityMatchesManifest(state),
    state.controlDurableGeneration > 0,
    not(state.pipelineNameTombstoned),
    state.controlBackendIdentity == ControlBackendPrior,
    controlBackendExecutableMatchesClassifiedIdentity(state),
    not(state.controlBackendRunning),
    not(state.controlBackendPaused),
    state' = {
      controlBackendIdentity: ControlBackendMissing,
      controlBackendExecutableContentIdentity: 0,
      controlBackendExecutableObservationAtomic: false,
      controlBackendNormalizedRuntimeConfigIdentity: 0,
      controlBackendPipelineUuid: 0,
      controlBackendCoreVersion: 0,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      ...state
    },
  }

  action decommissionControlPipeline = all {
    controlDecommissionAdmissible(state),
    state' = {
      connectorSlotsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorSlotsPresent.get(pipelineId)
        ),
      connectorRowsPresent:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (pipelineId.in(state.controlPriorPhysicalIds))
            false
          else
            state.connectorRowsPresent.get(pipelineId)
        ),
      physicalOwner:
        PHYSICAL_PIPELINE_IDS.mapBy(pipelineId =>
          if (
            state.physicalOwner.get(pipelineId)
              == PhysicalOwnedByCurrent
          )
            PhysicalUnowned
          else
            state.physicalOwner.get(pipelineId)
        ),
      controlPriorPhysicalIds: Set(),
      controlBackendIdentity: ControlBackendMissing,
      controlBackendExecutableContentIdentity: 0,
      controlBackendExecutableObservationAtomic: false,
      controlBackendNormalizedRuntimeConfigIdentity: 0,
      controlBackendPipelineUuid: 0,
      controlBackendCoreVersion: 0,
      controlCausalPipelineUuid: 0,
      controlCausalCoreVersion: 0,
      controlDeployResponseCausal: false,
      controlDesiredBodyCausallyReasserted: false,
      controlBackendRunning: false,
      controlBackendPaused: false,
      pipelineNameTombstoned: true,
      resetDestructiveAcknowledged: false,
      controlStartAcknowledged: false,
      decommissionDestructiveAcknowledged: false,
      verifiedResetCompleted: false,
      resetMayBePartial: false,
      resnapshotTokenPresent: false,
      tokenPriorGeneration: 0,
      tokenPriorManifestIdentity: 0,
      tokenPriorProgramIdentity: 0,
      tokenPriorPhysicalIds: Set(),
      tokenTargetGeneration: 0,
      tokenTargetManifestIdentity: 0,
      tokenTargetProgramIdentity: 0,
      tokenTargetPhysicalIds: Set(),
      lastPreparedReadAdmitted: false,
      lastPreparedReadUsedLockSession: false,
      decommissionCommitOutcomeUncertain: false,
      decommissionRetryObservedCommittedTombstone: false,
      ...state
    },
  }

  // PostgreSQL may commit the release while the client observes an error.
  // Durable state is already the exact ownership-free tombstone; only the
  // acknowledgement of that result is uncertain.
  action loseCommittedDecommissionResult = all {
    state.pipelineNameTombstoned,
    state.controlBackendIdentity == ControlBackendMissing,
    state.controlPriorPhysicalIds.size() == 0,
    not(state.decommissionCommitOutcomeUncertain),
    state' = {
      decommissionCommitOutcomeUncertain: true,
      decommissionRetryObservedCommittedTombstone: false,
      ...state
    },
  }

  // An exact retry probes the ledger before attempting another deletion. It
  // recognizes only the same keyed generation/manifest tombstone, with no
  // physical ownership and no backend, as a completed operation.
  action retryCommittedDecommissionTombstone = all {
    state.exclusiveMutationLease,
    state.decommissionDestructiveAcknowledged,
    state.decommissionCommitOutcomeUncertain,
    state.pipelineNameTombstoned,
    state.controlDurableGeneration
      == state.controlTargetGeneration,
    state.controlDurableManifestIdentity
      == state.controlTargetManifestIdentity,
    state.controlPriorProgramIdentity
      == state.controlTargetProgramIdentity,
    state.controlBackendIdentity == ControlBackendMissing,
    state.controlPriorPhysicalIds.size() == 0,
    PHYSICAL_PIPELINE_IDS.forall(pipelineId =>
      state.physicalOwner.get(pipelineId)
        != PhysicalOwnedByCurrent
    ),
    state' = {
      decommissionDestructiveAcknowledged: false,
      decommissionCommitOutcomeUncertain: false,
      decommissionRetryObservedCommittedTombstone: true,
      ...state
    },
  }

  // The high-level plan may calculate hashes, contracts, preflight summaries,
  // and output-only setup statements. Its frame excludes every modeled
  // PostgreSQL, backend, ledger, lifecycle, queue, and DDL mutation. For a
  // generation above one, its safe report exposes both acknowledgement flags
  // and the exact RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED blocker.
  action planNativePostgresPipeline = all {
    not(state.ledgerLockHeld),
    state' = {
      planCompleted: true,
      planObservedRevision: state.controlObservationRevision,
      planMutationFree: true,
      planExecutedSetupDdl: false,
      planResnapshotBlocked:
        state.generationResnapshotRequired
          and not(state.generationResnapshotAcknowledged),
      lastError:
        if (
          state.generationResnapshotRequired
            and not(state.generationResnapshotAcknowledged)
        )
          ResnapshotAcknowledgementRequired
        else
          NoError,
      ...state
    },
  }

  // plan(...)/prepare(...) receive this literal independently of lifecycle
  // start. It records caller intent for the currently configured generation;
  // it proves no completed resnapshot and grants no mutation authority.
  action acknowledgeGenerationResnapshot = all {
    state.desiredGeneration > 1,
    state.generationResnapshotRequired,
    not(state.ledgerLockHeld),
    state.status.in(Set(NotFound, Failed)),
    state' = {
      generationResnapshotAcknowledged: true,
      planCompleted: false,
      planResnapshotBlocked: false,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // Inspection stores advisory point-in-time evidence only. The disposition is
  // recomputed from current observations and can become stale immediately.
  action inspectDeployment = all {
    state.planCompleted,
    not(state.ledgerLockHeld),
    state' = {
      inspectionCompleted: true,
      inspectionDisposition:
        expectedInspectionDisposition(state),
      inspectionReason: expectedInspectionReason(state),
      inspectionObservedRevision:
        state.controlObservationRevision,
      inspectionMutationFree: true,
      inspectionAuthoritative: false,
      lastError: NoError,
      ...state
    },
  }

  // These actions represent each ownership-drift class that the read-only
  // inspector must classify without mutation. Lists are the exact sorted
  // unsigned physical IDs returned by the ledger reader; the consistency flag
  // abstracts each row's generation/keyed-manifest equality with the logical
  // ledger row.
  action observeOrphanInspectionOwnership = all {
    state.ledgerGeneration == 0,
    state.ledgerPostgresPhysicalIds.length() == 0,
    state' = {
      ledgerPostgresPhysicalIds: List(0),
      ledgerOwnershipRowsConsistent: true,
      ...state
    },
  }

  action observeMissingInspectionOwnership = all {
    state.ledgerGeneration > 0,
    state' = {
      ledgerPostgresPhysicalIds: List(),
      ledgerOwnershipRowsConsistent: true,
      ...state
    },
  }

  action observeWrongPhysicalInspectionOwnership = all {
    state.ledgerGeneration > 0,
    state.desiredPostgresPhysicalIds == List(0),
    state' = {
      ledgerPostgresPhysicalIds: List(1),
      ledgerOwnershipRowsConsistent: true,
      ...state
    },
  }

  action observeMismatchedInspectionOwnershipIdentity = all {
    state.ledgerGeneration > 0,
    state.ledgerPostgresPhysicalIds.length() > 0,
    state' = {
      ledgerOwnershipRowsConsistent: false,
      ...state
    },
  }

  // This abstracts any relevant external state change between inspect and
  // apply, or live source/publication drift while a pipeline is serving. It
  // deliberately does not bless or rewrite the old disposition. Prepared
  // reads do not consume this revision; that is the explicit v1 monitoring
  // limitation exercised below.
  action advanceInspectableState = all {
    not(state.ledgerLockHeld),
    state.controlObservationRevision < MAX_POSITION,
    state' = {
      controlObservationRevision:
        state.controlObservationRevision + 1,
      preflightRevalidated: false,
      lastError: NoError,
      ...state
    },
  }

  // Observer callbacks are synchronous and may delay the caller. This action
  // models only exception isolation: failure changes an instrumentation fact,
  // never the operation's outcome.
  action failObserverCallback = all {
    not(state.observerFailureObserved),
    state' = {
      observerFailureObserved: true,
      observerChangedOperationOutcome: false,
      ...state
    },
  }

  action raiseControllerBodyError = all {
    not(state.controllerBodyErrorActive),
    state' = {
      controllerBodyErrorActive: true,
      controllerPrimaryBodyErrorPreserved: true,
      controllerDriverDetailExposed: false,
      ...state
    },
  }

  action failControllerLifecycleCleanup = all {
    not(state.controllerCleanupErrorObserved),
    state' = {
      controllerCleanupErrorObserved: true,
      controllerPrimaryBodyErrorPreserved:
        state.controllerBodyErrorActive,
      controllerLifecycleErrorDetached: true,
      controllerDriverDetailExposed: false,
      ...state
    },
  }

  // Execute/scalar uncertainty during try-lock or unlock, and a false unlock,
  // poison the session. The concrete lock invalidates it before pool return;
  // best-effort invalidation and cleanup never replace a primary body error.
  action failControllerAdvisoryAcquireOrRelease = all {
    not(state.controllerKnownLockContention),
    not(state.controllerAdvisoryStateUncertain),
    state' = {
      controllerAdvisoryStateUncertain: true,
      controllerConnectionInvalidated: true,
      controllerPrimaryBodyErrorPreserved:
        state.controllerPrimaryBodyErrorPreserved,
      controllerLifecycleErrorDetached: true,
      controllerDriverDetailExposed: false,
      ...state
    },
  }

  // A conclusive false try-lock is ordinary contention. No lock was acquired,
  // so the otherwise healthy pooled connection is not invalidated.
  action observeKnownControllerLockContention = all {
    not(state.controllerKnownLockContention),
    not(state.controllerAdvisoryStateUncertain),
    not(state.controllerConnectionInvalidated),
    state' = {
      controllerKnownLockContention: true,
      controllerLifecycleErrorDetached: true,
      controllerDriverDetailExposed: false,
      ...state
    },
  }

  // Formal-test-only transition for exercising the post-alpha lifecycle. The
  // concrete 0.4.0a1 package has no public bypass that can populate its empty
  // qualification registry.
  action selectFutureQualifiedRuntimeFixture = all {
    state.status == NotFound,
    not(state.deployed),
    not(state.runtimeIdentityBound),
    state.runtimeQualificationRegistry
      == AlphaEmptyQualificationRegistry,
    state' = {
      runtimeQualificationRegistry:
        FutureQualifiedFixtureRegistry,
      runtimeQualificationReason: QualificationUnknownRuntime,
      lastError: NoError,
      ...state
    },
  }

  // Runtime expectation is selected once for this manager/catalog entry.
  // Binding initializes the observation to the same tuple; the observation
  // action below models a control plane reporting an additional digest.
  action bindRuntimeIdentity(identity) = all {
    runtimeIdentityOK(identity),
    state.status == NotFound,
    not(state.deployed),
    not(state.runtimeIdentityBound),
    state' = {
      runtimeIdentityBound: true,
      runtimeIdentity: identity,
      observedRuntimeIdentity: identity,
      nativeCdcCapability: CdcUnknown,
      runtimeQualificationReason: QualificationUnknownRuntime,
      sessionIdentity: FactUnknown,
      postgresIdentityObservable:
        TABLES.mapBy(_ => false),
      manifestPostgresIdentity:
        INITIAL_POSTGRES_IDENTITIES,
      observedPostgresIdentity:
        INITIAL_POSTGRES_IDENTITIES,
      replicaIdentityFull:
        TABLES.mapBy(_ => FactUnknown),
      dedicatedPublication:
        TABLES.mapBy(_ => FactUnknown),
      connectorStateStore: StoreUnknown,
      connectorDdlPrivilege: DdlUnknown,
      preflightEvidenceBound: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedRuntimeIdentity: identity,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action observeRuntimeIdentity(identity) = all {
    runtimeIdentityOK(identity),
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      observedRuntimeIdentity: identity,
      nativeCdcCapability: CdcUnknown,
      runtimeQualificationReason: QualificationUnknownRuntime,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action configureDeploymentGeneration(
    generation,
    manifestIdentity
  ) = all {
    generation.in(GENERATIONS),
    generation > 0,
    manifestIdentity.in(MANIFEST_IDENTITIES),
    manifestIdentity > 0,
    state.status.in(Set(NotFound, Failed)),
    not(state.ledgerLockHeld),
    not(state.sourceContractChangePending)
      or state.desiredCompiledSchemaVersion
        != state.sourceSchemaVersion
      or generation > state.sourceContractGenerationFloor,
    state' = {
      desiredGeneration: generation,
      desiredManifestIdentity: manifestIdentity,
      desiredProgramIdentity: manifestIdentity,
      generationResnapshotRequired: generation > 1,
      generationResnapshotAcknowledged: false,
      startResnapshotAcknowledged: false,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      planCompleted: false,
      planResnapshotBlocked: false,
      lastError: NoError,
      ...state
    },
  }

  // Every non-identical source-contract diff requires an explicitly newer
  // desired generation before a freshly reflected contract can be compiled.
  action recompileChangedSourceContract = all {
    state.sourceContractChangePending,
    state.desiredGeneration
      > state.sourceContractGenerationFloor,
    state.desiredCompiledSchemaVersion
      != state.sourceSchemaVersion,
    not(state.ledgerLockHeld),
    state' = {
      desiredCompiledSchemaVersion:
        state.sourceSchemaVersion,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action recordCompiledDeploymentContract(
    structuredProvenance,
    exactConnectorContract
  ) = all {
    state.status == NotFound,
    not(state.deployed),
    not(state.ledgerLockHeld),
    state' = {
      structuredRelationProvenance: structuredProvenance,
      exactSourceConnectorContract: exactConnectorContract,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // This observation covers Feldera validate_program connector endpoint
  // generation only. It does not model full Rust compilation, creation/start,
  // PostgreSQL connectivity, snapshot, or recovery.
  action recordNativeCdcCapability(capability) = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    pinnedCapabilityObservationOK(
      state.observedRuntimeIdentity,
      capability
    ),
    state' = {
      nativeCdcCapability: capability,
      runtimeQualificationReason: QualificationUnknownRuntime,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action recordSessionIdentity(fact) = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      sessionIdentity: fact,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // Planning preflight observes the secret-free physical identity and binds
  // that exact tuple into the evidence candidate. The concrete implementation
  // uses one tuple per source connector.
  action recordPostgresObservedIdentity(table, identity) = all {
    table.in(TABLES),
    postgresObservedIdentityOK(identity),
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      postgresIdentityObservable:
        state.postgresIdentityObservable.set(table, true),
      manifestPostgresIdentity:
        state.manifestPostgresIdentity.set(table, identity),
      observedPostgresIdentity:
        state.observedPostgresIdentity.set(table, identity),
      preflightEvidenceBound: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // Missing control-function privilege or an unobservable catalog OID is a
  // mandatory physical-identity failure, never an unknown-but-admissible fact.
  action observePostgresIdentityUnavailable(table) = all {
    table.in(TABLES),
    not(state.exclusiveMutationLease),
    state' = {
      postgresIdentityObservable:
        state.postgresIdentityObservable.set(table, false),
      preflightRevalidated: false,
      deploymentEnabled: false,
      programValidation: ValidationNotRun,
      lastError: PostgresPhysicalIdentityMismatch,
      ...state
    },
  }

  // This is a DNS/failover/restore/object-replacement observation. Evidence
  // remains immutable; only the new live tuple changes. The observation makes
  // prior validation unusable and advances the same revision consumed by
  // fenced control revalidation.
  action observePostgresPhysicalIdentityDrift(table) = all {
    table.in(TABLES),
    not(state.exclusiveMutationLease),
    state.controlObservationRevision < MAX_POSITION,
    state' = {
      postgresIdentityObservable:
        state.postgresIdentityObservable.set(table, true),
      observedPostgresIdentity:
        state.observedPostgresIdentity.set(
          table,
          if (
            state.manifestPostgresIdentity.get(table)
              == POSTGRES_IDENTITY_A
          )
            POSTGRES_IDENTITY_B
          else
            POSTGRES_IDENTITY_A
        ),
      controlObservationRevision:
        state.controlObservationRevision + 1,
      preflightRevalidated: false,
      deploymentEnabled: false,
      programValidation: ValidationNotRun,
      lastError: PostgresPhysicalIdentityMismatch,
      ...state
    },
  }

  action recordTableReplicationPreflight(
    table,
    replicaFact,
    publicationFact
  ) = all {
    table.in(TABLES),
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      replicaIdentityFull:
        state.replicaIdentityFull.set(table, replicaFact),
      dedicatedPublication:
        state.dedicatedPublication.set(
          table,
          publicationFact
        ),
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action recordConnectorStateStore(store, ddlPrivilege) = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      connectorStateStore: store,
      connectorDdlPrivilege: ddlPrivilege,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // This action represents constructing one complete, successful,
  // credential-free preflight evidence set in compiled connector order. The
  // desired keyed manifest identity authenticates that evidence.
  action bindPostgresPreflightEvidence = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    state' = {
      preflightEvidenceBound: true,
      manifestPostgresIdentity:
        state.observedPostgresIdentity,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action acceptAlphaRelease = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    state' = {
      alphaReleaseGate: AlphaAccepted,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // The public helper's advisory-locked SQL creates only an empty `etl`
  // schema as the exact connector login. It requires the already observed DDL
  // authority, never runs upstream migrations, and therefore records
  // StoreSchemaPrepared rather than StoreReady.
  action executeReviewedStateStoreSetup = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.connectorStateStore == StoreMissing,
    state.connectorDdlPrivilege == DdlGranted,
    state' = {
      connectorStateStore: StoreSchemaPrepared,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  action installTruncateGuard(table) = all {
    table.in(TABLES),
    not(state.deployed),
    state.status == NotFound,
    state' = {
      truncateGuardInstalled:
        state.truncateGuardInstalled.set(table, true),
      preflightEvidenceBound: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      lastError: NoError,
      ...state
    },
  }

  // TRUNCATE has no successful transition. A native deployment requires this
  // boolean abstraction of the exact authenticated guard for every source.
  action attemptSourceTruncate(table) = all {
    table.in(TABLES),
    state' = {
      lastTruncateAttemptGuarded:
        state.truncateGuardInstalled.get(table),
      sourceTruncateApplied: false,
      lastError: TruncateForbidden,
      ...state
    },
  }

  // Only infrastructure outside the test harness may provision this evidence.
  // The boolean abstracts an opaque token comparison; token values never enter
  // the model or public diagnostics.
  action operatorProvisionE2eDatabaseSentinel(matches) = all {
    not(state.e2eRunLeaseHeld),
    state' = {
      e2eDatabaseSentinelPreexisting: true,
      e2eDatabaseSentinelMatches: matches,
      e2eDatabaseResetAdmitted: false,
      lastError: NoError,
      ...state
    },
  }

  // This acknowledgement authorizes the database reset only. It is distinct
  // from the concrete pipeline/storage deletion acknowledgement.
  action recordExactE2eDatabaseResetAck = all {
    not(state.e2eRunLeaseHeld),
    state' = {
      e2eDatabaseResetAckAccepted: true,
      e2eDatabaseResetAdmitted: false,
      lastError: NoError,
      ...state
    },
  }

  // Fixed Chinook tables, publications, and control schemas allow one positive
  // run per database. A second begin action is disabled until finish releases
  // this abstract external/CI serialization lease.
  action beginSerializedE2eRun = all {
    e2eRunCanBegin(state),
    state' = {
      e2eRunLeaseHeld: true,
      e2eDatabaseResetAdmitted: false,
      lastError: NoError,
      ...state
    },
  }

  // The real harness checks the exact acknowledgement before it reads the
  // pre-existing sentinel and opens the destructive transaction. Failure is
  // state preserving for database data and never creates sentinel evidence.
  action attemptE2eDatabaseReset = all {
    state.e2eRunLeaseHeld,
    state' =
      if (e2eDatabaseResetAdmissible(state))
        {
          e2eDatabaseResetAdmitted: true,
          lastError: NoError,
          ...state
        }
      else
        {
          e2eDatabaseResetAdmitted: false,
          lastError: DestructiveDatabaseRefused,
          ...state
        },
  }

  action finishSerializedE2eRun = all {
    state.e2eRunLeaseHeld,
    state' = {
      e2eRunLeaseHeld: false,
      e2eDatabaseResetAckAccepted: false,
      e2eDatabaseResetAdmitted: false,
      lastError: NoError,
      ...state
    },
  }

  // Validation records a result and the exact runtime/schema identity only.
  // It never changes status, deployment, PostgreSQL, engine state, connector
  // queues, snapshots, or privileges.
  action validateProgram = all {
    state.runtimeIdentityBound,
    state.status.in(Set(NotFound, Failed)),
    state' = {
      programValidation: expectedValidation(state),
      runtimeQualificationReason:
        expectedRuntimeQualification(state),
      validatedRuntimeIdentity: state.runtimeIdentity,
      validatedSchemaVersion: state.sourceSchemaVersion,
      validatedGeneration: state.desiredGeneration,
      validatedManifestIdentity:
        state.desiredManifestIdentity,
      preflightRevalidated: false,
      lastError: validationError(state),
      ...state
    },
  }

  // PostgreSQL output sinks are not part of v1. Requests fail closed before
  // deployment. This makes it impossible for the public surface to promise
  // transactional sink apply, exactly-once delivery, or feedback-loop safety.
  action requestPostgresOutputSink = all {
    state.status == NotFound,
    not(state.deployed),
    state' = {
      lastError: UnsupportedFeature,
      ...state
    },
  }

  // Under controller ownership, source schema/identity has already matched.
  // This atomic admission step reruns the strict concrete preflight before it
  // opens the ledger row lock. The row lock then remains held through backend
  // apply. The ledger still describes only the last successfully applied
  // generation at this point.
  action beginLedgerAdmission = all {
    state.status.in(Set(NotFound, Failed)),
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    durableLedgerBackendIdentityAdmissible(state),
    state.desiredGeneration > state.ledgerGeneration,
    state' = {
      ledgerLockHeld: true,
      preflightRevalidated: true,
      applyRevalidationObservedRevision:
        state.controlObservationRevision,
      pendingLedgerGeneration: state.desiredGeneration,
      pendingLedgerManifestIdentity:
        state.desiredManifestIdentity,
      pendingProgramIdentity: state.desiredProgramIdentity,
      pendingBackendPipelineUuid: 0,
      pendingBackendCoreVersion: 0,
      pendingBackendResponseCausal: false,
      backendApplySucceeded: false,
      deploymentEnabled: false,
      lastError: NoError,
      ...state
    },
  }

  // Backend create-or-replace runs under the still-open ledger transaction.
  // A successful return changes observed remote state, but not the ledger row.
  action applyBackendUnderLedgerLock = all {
    state.ledgerLockHeld,
    not(state.backendApplySucceeded),
    deploymentAdmitted(state),
    state.pendingLedgerGeneration
      == state.desiredGeneration,
    state.pendingLedgerManifestIdentity
      == state.desiredManifestIdentity,
    state.pendingProgramIdentity == state.desiredProgramIdentity,
    state.deployedBackendCoreVersion < 6,
    state' = {
      status: Provisioning,
      deployed: true,
      deploymentEnabled: false,
      initialized: false,
      deleted: false,
      compiledSchemaVersion:
        state.desiredCompiledSchemaVersion,
      deployedGeneration: state.pendingLedgerGeneration,
      deployedManifestIdentity:
        state.pendingLedgerManifestIdentity,
      deployedProgramIdentity: state.pendingProgramIdentity,
      deployedExecutableContentIdentity:
        state.pendingProgramIdentity,
      deployedExecutableObservationAtomic: true,
      deployedNormalizedRuntimeConfigIdentity:
        state.submittedNormalizedRuntimeConfigIdentity,
      deployedBackendPipelineUuid:
        if (state.deployedBackendPipelineUuid > 0)
          state.deployedBackendPipelineUuid
        else
          1,
      deployedBackendCoreVersion:
        state.deployedBackendCoreVersion + 1,
      deployedRuntimeIdentity: state.runtimeIdentity,
      pendingBackendPipelineUuid:
        if (state.deployedBackendPipelineUuid > 0)
          state.deployedBackendPipelineUuid
        else
          1,
      pendingBackendCoreVersion:
        state.deployedBackendCoreVersion + 1,
      pendingBackendResponseCausal: true,
      backendApplySucceeded: true,
      lastError: NoError,
      ...state
    },
  }

  // Only normal backend success permits the ledger upsert and transaction
  // commit. This releases both locks and enables the recorded deployment.
  action commitGenerationLedger = all {
    state.ledgerLockHeld,
    state.backendApplySucceeded,
    state.status == Provisioning,
    state.deployed,
    state' = {
      ledgerGeneration: state.pendingLedgerGeneration,
      ledgerManifestIdentity:
        state.pendingLedgerManifestIdentity,
      ledgerRuntimeIdentity: state.deployedRuntimeIdentity,
      ledgerBackendPipelineUuid:
        state.pendingBackendPipelineUuid,
      ledgerBackendCoreVersion:
        state.pendingBackendCoreVersion,
      ledgerBackendIdentityTrusted: true,
      ledgerPostgresPhysicalIds:
        state.desiredPostgresPhysicalIds,
      ledgerOwnershipRowsConsistent: true,
      ledgerLockHeld: false,
      pendingLedgerGeneration: 0,
      pendingLedgerManifestIdentity: 0,
      pendingProgramIdentity: 0,
      pendingBackendPipelineUuid: 0,
      pendingBackendCoreVersion: 0,
      pendingBackendResponseCausal: false,
      backendApplySucceeded: false,
      sourceContractChangePending: false,
      deploymentEnabled: true,
      lastError: NoError,
      ...state
    },
  }

  // A backend exception exits the ledger context abnormally: the transaction
  // rolls back and does not record the candidate generation.
  action abortBackendApplyUnderLedgerLock = all {
    state.ledgerLockHeld,
    not(state.backendApplySucceeded),
    state' = {
      ledgerLockHeld: false,
      pendingLedgerGeneration: 0,
      pendingLedgerManifestIdentity: 0,
      pendingProgramIdentity: 0,
      pendingBackendPipelineUuid: 0,
      pendingBackendCoreVersion: 0,
      pendingBackendResponseCausal: false,
      backendApplySucceeded: false,
      preflightRevalidated: false,
      lastError: BackendUnavailable,
      ...state
    },
  }

  // If the backend returned successfully but the ledger upsert/commit fails,
  // remote state can be ahead of the last durable ledger record. The wrapper
  // fails closed; retrying the same manifest repeats the idempotent apply.
  action failLedgerCommitAfterBackendSuccess = all {
    state.ledgerLockHeld,
    state.backendApplySucceeded,
    state' = {
      status: Failed,
      initialized: false,
      deploymentEnabled: false,
      ledgerLockHeld: false,
      pendingLedgerGeneration: 0,
      pendingLedgerManifestIdentity: 0,
      pendingProgramIdentity: 0,
      pendingBackendPipelineUuid: 0,
      pendingBackendCoreVersion: 0,
      pendingBackendResponseCausal: false,
      backendApplySucceeded: false,
      preflightRevalidated: false,
      lastError: LedgerUpdateFailed,
      ...state
    },
  }

  // Lower generations and equal generations with another immutable manifest
  // hash are rejected before backend apply.
  action rejectLedgerAdmission = all {
    state.status.in(Set(NotFound, Failed)),
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    or {
      state.desiredGeneration < state.ledgerGeneration,
      and {
        state.desiredGeneration == state.ledgerGeneration,
        state.desiredManifestIdentity
          != state.ledgerManifestIdentity,
      },
    },
    state' = {
      preflightRevalidated: true,
      applyRevalidationObservedRevision:
        state.controlObservationRevision,
      lastError: GenerationConflict,
      ...state
    },
  }

  // An exact generation/manifest retry still reruns strict preflight, then
  // returns a no-apply result only when backend status is usable and the
  // reconstructed two-part Feldera tag equals the full desired keyed program
  // identity.
  action reuseAppliedGeneration = all {
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    state.desiredGeneration == state.ledgerGeneration,
    state.desiredManifestIdentity
      == state.ledgerManifestIdentity,
    backendUsableForIdempotentReuse(state),
    state' = {
      preflightRevalidated: true,
      applyRevalidationObservedRevision:
        state.controlObservationRevision,
      lastError: NoError,
      ...state
    },
  }

  // The ledger never authorizes silent repair. Missing/unusable backend state
  // or a missing, duplicate, malformed, or mismatched hash-tag part is
  // redacted controller drift and leaves both ledger and backend unchanged.
  action rejectIdempotentBackendDrift = all {
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    state.desiredGeneration == state.ledgerGeneration,
    state.desiredManifestIdentity
      == state.ledgerManifestIdentity,
    not(backendUsableForIdempotentReuse(state)),
    state' = {
      preflightRevalidated: true,
      applyRevalidationObservedRevision:
        state.controlObservationRevision,
      lastError: ControllerDrift,
      ...state
    },
  }

  action compileDeploy =
    beginLedgerAdmission
      .then(applyBackendUnderLedgerLock)
      .then(commitGenerationLedger)

  // The upstream connector owns its `etl` state-store migrations. This action
  // occurs only after deployment has entered Provisioning; neither validation
  // nor PgViewKit's schema-only helper can produce StoreReady.
  action connectorProvisionStateStore = all {
    state.status == Provisioning,
    admittedDeployment(state),
    state.connectorStateStore == StoreSchemaPrepared,
    state.connectorDdlPrivilege == DdlGranted,
    state' = {
      connectorStateStore: StoreReady,
      lastError: NoError,
      ...state
    },
  }

  action finishProvisioning = all {
    state.status == Provisioning,
    admittedDeployment(state),
    state.connectorStateStore == StoreReady,
    state' = {
      status: Initializing,
      lastError: NoError,
      ...state
    },
  }

  // Initialization begins independent table snapshots. It does not claim that
  // one global checkpoint covers both connectors.
  action finishInitialization = all {
    state.status == Initializing,
    state.deployed,
    state.connectorStateStore == StoreReady,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Bootstrapping,
      initialized: false,
      engine: EMPTY_DATABASE,
      viewTotals: ZERO_TOTALS,
      sourceQueues: EMPTY_SOURCE_QUEUES,
      connectorCursor: TABLES.mapBy(_ => -1),
      connectorWalAvailable: TABLES.mapBy(_ => false),
      snapshotRequired: TABLES.mapBy(_ => true),
      snapshotInProgress: TABLES.mapBy(_ => false),
      snapshotCaptured: TABLES.mapBy(_ => false),
      snapshotBoundary: TABLES.mapBy(_ => -1),
      hasLastApplied: TABLES.mapBy(_ => false),
      subscriberActive: NO_ACTIVE_SUBSCRIBERS,
      subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
      subscriberMode: SUBSCRIBERS.mapBy(_ => Reliable),
      subscriberSurface:
        SUBSCRIBERS.mapBy(_ => InternalService),
      subscriberNeedsResync: SUBSCRIBERS.mapBy(_ => false),
      subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
      queryOK: CLIENTS.mapBy(_ => false),
      queryCustomerCursor: CLIENTS.mapBy(_ => -1),
      queryOrderCursor: CLIENTS.mapBy(_ => -1),
      queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
      queryAfterKey: CLIENTS.mapBy(_ => -1),
      queryKeys: CLIENTS.mapBy(_ => List()),
      queryLookaheadKeys: CLIENTS.mapBy(_ => List()),
      queryDuplicateViewKeyObserved:
        CLIENTS.mapBy(_ => false),
      queryDuplicateViewKeyRejected:
        CLIENTS.mapBy(_ => false),
      lastError: NoError,
      ...state
    },
  }

  // The snapshot image and per-table WAL boundary are captured together.
  // Commits after this action enqueue batches with larger positions; finish
  // installs only the image and retains those later batches.
  action beginTableSnapshot(table) = all {
    table.in(TABLES),
    state.deployed,
    state.connectorStateStore == StoreReady,
    state.status.in(Set(
      Bootstrapping,
      Synchronizing,
      Replaying,
      Failed
    )),
    state.snapshotRequired.get(table),
    not(state.snapshotInProgress.get(table)),
    state' = {
      status: Synchronizing,
      snapshotInProgress:
        state.snapshotInProgress.set(table, true),
      connectorWalAvailable:
        state.connectorWalAvailable.set(table, true),
      snapshotBoundary:
        state.snapshotBoundary.set(
          table,
          state.sourcePosition.get(table)
        ),
      snapshotImage:
        state.snapshotImage.set(table, state.pg),
      lastError: NoError,
      ...state
    },
  }

  action finishTableSnapshot(table) = all {
    table.in(TABLES),
    state.deployed,
    state.snapshotInProgress.get(table),
    state.connectorWalAvailable.get(table),
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status:
        if (allTablesReadyAfter(state, table))
          Running
        else
          Synchronizing,
      initialized: allTablesReadyAfter(state, table),
      engine: replaceTable(
        state.engine,
        state.snapshotImage.get(table),
        table
      ),
      viewTotals: evaluateView(replaceTable(
        state.engine,
        state.snapshotImage.get(table),
        table
      )),
      connectorCursor: state.connectorCursor.set(
        table,
        state.snapshotBoundary.get(table)
      ),
      sourceQueues: state.sourceQueues.set(
        table,
        batchesAfter(
          state.sourceQueues.get(table),
          state.snapshotBoundary.get(table)
        )
      ),
      snapshotRequired:
        state.snapshotRequired.set(table, false),
      snapshotInProgress:
        state.snapshotInProgress.set(table, false),
      snapshotCaptured:
        state.snapshotCaptured.set(table, true),
      destructiveResnapshotOutstanding:
        if (allTablesReadyAfter(state, table))
          false
        else
          state.destructiveResnapshotOutstanding,
      hasLastApplied:
        state.hasLastApplied.set(table, false),
      lastError: NoError,
      ...state
    },
  }

  // Every PreparedNativePostgresPipeline.start(...) call has its own literal
  // acknowledgement, including generation one. This is deliberately separate
  // from the higher-generation plan/prepare acknowledgement and is consumed by
  // exactly one modeled start attempt.
  action acknowledgeStartResnapshot = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state' = {
      startResnapshotAcknowledged: true,
      lastError: NoError,
      ...state
    },
  }

  action startRuntime = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state.startResnapshotAcknowledged,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Running,
      startResnapshotAcknowledged: false,
      lastError: NoError,
      ...state
    },
  }

  action startPaused = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state.startResnapshotAcknowledged,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Paused,
      startResnapshotAcknowledged: false,
      lastError: NoError,
      ...state
    },
  }

  action resumeRuntime = all {
    state.deployed,
    state.initialized,
    state.status.in(Set(Paused, Suspended)),
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Running,
      lastError: NoError,
      ...state
    },
  }

  action pauseRuntime = all {
    state.status == Running,
    state' = {
      status: Paused,
      lastError: NoError,
      ...state
    },
  }

  // The positive runtime identity is Community 0.324 plus only the classifier
  // hunk. Its HTTP 501 response to graceful checkpointing stop is a typed
  // capability rejection and MUST NOT be retried with force.
  action rejectCommunityGracefulStop = all {
    state.deployed,
    state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.status.in(Set(Running, Paused)),
    state' = {
      lastError: UnsupportedFeature,
      ...state
    },
  }

  // Caller-authorized force=true is terminal for the Community refinement.
  // It creates no DBSP checkpoint. Model the materialized state and connector
  // continuity as lost so startRuntime cannot pretend to retain them; a later
  // rebuild must establish new snapshot/WAL boundaries.
  action forceStopCommunity = all {
    state.deployed,
    state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.status.in(Set(Running, Paused)),
    state' = {
      status: Stopped,
      initialized: false,
      engine: EMPTY_DATABASE,
      viewTotals: ZERO_TOTALS,
      sourceQueues: EMPTY_SOURCE_QUEUES,
      connectorCursor: TABLES.mapBy(_ => -1),
      connectorWalAvailable: TABLES.mapBy(_ => false),
      snapshotRequired: TABLES.mapBy(_ => true),
      snapshotInProgress: TABLES.mapBy(_ => false),
      snapshotCaptured: TABLES.mapBy(_ => false),
      hasLastApplied: TABLES.mapBy(_ => false),
      subscriberActive: NO_ACTIVE_SUBSCRIBERS,
      subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
      subscriberNeedsResync: SUBSCRIBERS.mapBy(_ => true),
      subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
      upstreamSenderActive: false,
      upstreamSenderOwner: -1,
      upstreamSenderMaxBatches: 0,
      upstreamSenderBatches: 0,
      upstreamTerminalEmitted: false,
      upstreamTerminalKind: End,
      upstreamTerminalLossless: false,
      upstreamTerminationCause: CleanEof,
      upstreamCompletedByLimit: false,
      upstreamConcurrentSenderRejected: false,
      queryOK: CLIENTS.mapBy(_ => false),
      queryCustomerCursor: CLIENTS.mapBy(_ => -1),
      queryOrderCursor: CLIENTS.mapBy(_ => -1),
      queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
      queryAfterKey: CLIENTS.mapBy(_ => -1),
      queryKeys: CLIENTS.mapBy(_ => List()),
      queryLookaheadKeys: CLIENTS.mapBy(_ => List()),
      queryDuplicateViewKeyObserved:
        CLIENTS.mapBy(_ => false),
      queryDuplicateViewKeyRejected:
        CLIENTS.mapBy(_ => false),
      lastError: NoError,
      ...state
    },
  }

  // This abstract stop transition serves two refinements: an explicitly
  // checkpoint-capable stop in a future supportable runtime, plus generic
  // lower-layer lifecycle exploration. It is not the Community force-stop
  // refinement above.
  action stopRuntime = all {
    state.deployed,
    state.status != Stopped,
    state.status != Stopping,
    state.status != NotFound,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      status: Stopping,
      outputSequence: state.outputSequence + 1,
      subscriberEnding:
        SUBSCRIBERS.mapBy(subscriber =>
          state.subscriberActive.get(subscriber)
        ),
      subscriberQueues: activeControlQueues(
        state,
        state.outputSequence + 1,
        End
      ),
      lastError: NoError,
      ...state
    },
  }

  action finishStopping = all {
    state.deployed,
    state.status == Stopping,
    state' = {
      status: Stopped,
      subscriberActive: NO_ACTIVE_SUBSCRIBERS,
      subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
      subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
      upstreamSenderActive: false,
      upstreamSenderOwner: -1,
      upstreamSenderMaxBatches: 0,
      upstreamSenderBatches: 0,
      upstreamTerminalEmitted: false,
      upstreamTerminalKind: End,
      upstreamTerminalLossless: false,
      upstreamTerminationCause: CleanEof,
      upstreamCompletedByLimit: false,
      upstreamConcurrentSenderRejected: false,
      lastError: NoError,
      ...state
    },
  }

  action deleteProgram = all {
    state.deployed,
    state.status == Stopped,
    state' = {
      status: NotFound,
      deployed: false,
      deployedExecutableContentIdentity: 0,
      deployedExecutableObservationAtomic: false,
      deployedNormalizedRuntimeConfigIdentity: 0,
      deployedBackendPipelineUuid: 0,
      deployedBackendCoreVersion: 0,
      deploymentEnabled: false,
      initialized: false,
      deleted: true,
      engine: EMPTY_DATABASE,
      viewTotals: ZERO_TOTALS,
      sourceQueues: EMPTY_SOURCE_QUEUES,
      connectorCursor: TABLES.mapBy(_ => -1),
      connectorWalAvailable: TABLES.mapBy(_ => false),
      snapshotRequired: TABLES.mapBy(_ => true),
      snapshotInProgress: TABLES.mapBy(_ => false),
      snapshotCaptured: TABLES.mapBy(_ => false),
      snapshotBoundary: TABLES.mapBy(_ => -1),
      hasLastApplied: TABLES.mapBy(_ => false),
      subscriberActive: NO_ACTIVE_SUBSCRIBERS,
      subscriberEnding: SUBSCRIBERS.mapBy(_ => false),
      subscriberMode: SUBSCRIBERS.mapBy(_ => Reliable),
      subscriberSurface:
        SUBSCRIBERS.mapBy(_ => InternalService),
      subscriberNeedsResync: SUBSCRIBERS.mapBy(_ => false),
      subscriberCursor: SUBSCRIBERS.mapBy(_ => -1),
      subscriberQueues: EMPTY_SUBSCRIBER_QUEUES,
      queryOK: CLIENTS.mapBy(_ => false),
      queryCustomerCursor: CLIENTS.mapBy(_ => -1),
      queryOrderCursor: CLIENTS.mapBy(_ => -1),
      queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
      queryAfterKey: CLIENTS.mapBy(_ => -1),
      queryKeys: CLIENTS.mapBy(_ => List()),
      queryLookaheadKeys: CLIENTS.mapBy(_ => List()),
      queryDuplicateViewKeyObserved:
        CLIENTS.mapBy(_ => false),
      queryDuplicateViewKeyRejected:
        CLIENTS.mapBy(_ => false),
      lastError: NoError,
      ...state
    },
  }

  action markUnavailable = all {
    state.deployed,
    state.status != Unavailable,
    state' = {
      status: Unavailable,
      lastError: BackendUnavailable,
      ...state
    },
  }

  action markFailed = all {
    state.deployed,
    state.status != Failed,
    state' = {
      status: Failed,
      lastError: BackendUnavailable,
      ...state
    },
  }

  action loseStatus = all {
    state.status != Unknown,
    not(state.deleted),
    state' = { status: Unknown, ...state },
  }

  action resolveUnknown = all {
    state.status == Unknown,
    state' = {
      status:
        if (state.deployed and state.initialized)
          Paused
        else if (state.deployed)
          Initializing
        else
          NotFound,
      lastError: NoError,
      ...state
    },
  }

  action observeStandby = all {
    state.deployed,
    state' = { status: Standby, ...state },
  }

  action observeAwaitingApproval = all {
    state.deployed,
    state' = { status: AwaitingApproval, ...state },
  }

  action observeBootstrapping = all {
    state.deployed,
    state' = { status: Bootstrapping, ...state },
  }

  action observeConcurrentBootstrapping = all {
    state.deployed,
    state' = {
      status: ConcurrentBootstrapping,
      ...state
    },
  }

  action observeSynchronizing = all {
    state.deployed,
    state' = { status: Synchronizing, ...state },
  }

  action observeReplaying = all {
    state.deployed,
    state' = { status: Replaying, ...state },
  }

  action observeSuspended = all {
    state.deployed,
    state.initialized,
    state' = { status: Suspended, ...state },
  }

  action continueInitialization = all {
    state.deployed,
    state.connectorStateStore == StoreReady,
    state.status.in(Set(
      Standby,
      AwaitingApproval,
      Bootstrapping,
      ConcurrentBootstrapping,
      Synchronizing,
      Replaying
    )),
    state' = {
      status: Initializing,
      ...state
    },
  }

  action recoverRuntime = all {
    state.deployed,
    state.initialized,
    state.status.in(Set(Unavailable, Failed)),
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    TABLES.forall(table =>
      not(state.snapshotRequired.get(table))
    ),
    state' = {
      status: Running,
      lastError: NoError,
      ...state
    },
  }

  action beginTransaction(client) = all {
    client.in(CLIENTS),
    not(state.txOpen.get(client)),
    state' = {
      txOpen: state.txOpen.set(client, true),
      txFailed: state.txFailed.set(client, false),
      txStaged: state.txStaged.set(client, List()),
      lastError: NoError,
      ...state
    },
  }

  action stageChange(client, change) = all {
    client.in(CLIENTS),
    changeShapeOK(change),
    state.txOpen.get(client),
    not(state.txFailed.get(client)),
    state.txStaged.get(client).length()
      < MAX_TX_CHANGES,
    state' = {
      txStaged: state.txStaged.set(
        client,
        state.txStaged.get(client).append(change)
      ),
      ...state
    },
  }

  // PostgreSQL applies staged rows atomically. CDC exposure is intentionally
  // split into independent table queues carrying the same txid.
  action commitTransaction(client) = all {
    client.in(CLIENTS),
    state.txOpen.get(client),
    not(state.txFailed.get(client)),
    state.txStaged.get(client).length() > 0,
    state.committedTxid < MAX_POSITION,
    commitCanBeBuffered(
      state,
      CUSTOMERS,
      state.txStaged.get(client)
    ),
    commitCanBeBuffered(
      state,
      ORDERS,
      state.txStaged.get(client)
    ),
    postgresConstraintsOK(applyBatch(
      state.pg,
      state.txStaged.get(client)
    )),
    state' = {
      pg: applyBatch(
        state.pg,
        state.txStaged.get(client)
      ),
      committedTxid: state.committedTxid + 1,
      sourcePosition: TABLES.mapBy(table =>
        positionAfterCommit(
          state,
          table,
          state.committedTxid + 1,
          state.txStaged.get(client)
        )
      ),
      sourceQueues: TABLES.mapBy(table =>
        queueAfterCommit(
          state,
          table,
          state.committedTxid + 1,
          state.txStaged.get(client)
        )
      ),
      txOpen: state.txOpen.set(client, false),
      txFailed: state.txFailed.set(client, false),
      txStaged: state.txStaged.set(client, List()),
      lastError: NoError,
      ...state
    },
  }

  action rejectInvalidCommit(client) = all {
    client.in(CLIENTS),
    state.txOpen.get(client),
    not(state.txFailed.get(client)),
    state.txStaged.get(client).length() > 0,
    not(postgresConstraintsOK(applyBatch(
      state.pg,
      state.txStaged.get(client)
    ))),
    state' = {
      txFailed: state.txFailed.set(client, true),
      lastError: ConstraintViolation,
      ...state
    },
  }

  action rollbackTransaction(client) = all {
    client.in(CLIENTS),
    state.txOpen.get(client),
    state' = {
      txOpen: state.txOpen.set(client, false),
      txFailed: state.txFailed.set(client, false),
      txStaged: state.txStaged.set(client, List()),
      lastError: NoError,
      ...state
    },
  }

  action applyNextTableBatch(table) = all {
    table.in(TABLES),
    state.status == Running,
    state.sourceQueues.get(table).length() > 0,
    state.sourceQueues.get(table).head().position
      > state.connectorCursor.get(table),
    reliableSubscribersCanAccept(state),
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      engine: engineAfterTableHead(state, table),
      viewTotals: evaluateView(
        engineAfterTableHead(state, table)
      ),
      connectorCursor: state.connectorCursor.set(
        table,
        state.sourceQueues.get(table).head().position
      ),
      sourceQueues: state.sourceQueues.set(
        table,
        state.sourceQueues.get(table).tail()
      ),
      hasLastApplied:
        state.hasLastApplied.set(table, true),
      lastApplied: state.lastApplied.set(
        table,
        state.sourceQueues.get(table).head()
      ),
      outputSequence: state.outputSequence + 1,
      subscriberQueues: publishDataQueues(
        state,
        state.outputSequence + 1,
        table,
        state.sourceQueues.get(table).head().position,
        evaluateView(engineAfterTableHead(state, table))
      ),
      subscriberNeedsResync:
        publishDataResyncFlags(state),
      lastError: NoError,
      ...state
    },
  }

  // Duplicate delivery is expected. The process-local cursor discards a
  // duplicate within a run, but v1 does not promise a durable, exactly-once
  // checkpoint across arbitrary backend loss.
  action redeliverLastTableBatch(table) = all {
    table.in(TABLES),
    state.hasLastApplied.get(table),
    state.sourceQueues.get(table).length()
      < MAX_SOURCE_QUEUE,
    or {
      state.sourceQueues.get(table).length() == 0,
      state.lastApplied.get(table).position
        < state.sourceQueues.get(table).head().position,
    },
    state' = {
      sourceQueues: state.sourceQueues.set(
        table,
        List(state.lastApplied.get(table))
          .concat(state.sourceQueues.get(table))
      ),
      ...state
    },
  }

  action discardReplayedTableBatch(table) = all {
    table.in(TABLES),
    state.status == Running,
    state.sourceQueues.get(table).length() > 0,
    state.sourceQueues.get(table).head().position
      <= state.connectorCursor.get(table),
    state' = {
      sourceQueues: state.sourceQueues.set(
        table,
        state.sourceQueues.get(table).tail()
      ),
      lastError: NoError,
      ...state
    },
  }

  // Retained WAL can disappear independently for either connector. The model
  // clears the uncertain queue and requires a fresh snapshot for that table.
  action loseTableWal(table) = all {
    table.in(TABLES),
    state.deployed,
    state.snapshotCaptured.get(table),
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      status: Failed,
      initialized: false,
      connectorWalAvailable:
        state.connectorWalAvailable.set(table, false),
      sourceQueues:
        state.sourceQueues.set(table, List()),
      snapshotRequired:
        state.snapshotRequired.set(table, true),
      snapshotInProgress:
        state.snapshotInProgress.set(table, false),
      snapshotCaptured:
        state.snapshotCaptured.set(table, false),
      outputSequence: state.outputSequence + 1,
      subscriberQueues: activeControlQueues(
        state,
        state.outputSequence + 1,
        ResyncRequired
      ),
      subscriberNeedsResync: activeResyncFlags(state),
      lastError: WalUnavailable,
      ...state
    },
  }

  // A missing or untrusted connector resume state has the same safe recovery
  // shape as WAL loss: fail closed and resnapshot only the affected table.
  action invalidateConnectorCursor(table) = all {
    table.in(TABLES),
    state.deployed,
    state.snapshotCaptured.get(table),
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      status: Failed,
      initialized: false,
      connectorWalAvailable:
        state.connectorWalAvailable.set(table, false),
      sourceQueues:
        state.sourceQueues.set(table, List()),
      snapshotRequired:
        state.snapshotRequired.set(table, true),
      snapshotInProgress:
        state.snapshotInProgress.set(table, false),
      snapshotCaptured:
        state.snapshotCaptured.set(table, false),
      outputSequence: state.outputSequence + 1,
      subscriberQueues: activeControlQueues(
        state,
        state.outputSequence + 1,
        ResyncRequired
      ),
      subscriberNeedsResync: activeResyncFlags(state),
      lastError: CursorUncertain,
      ...state
    },
  }

  action changeSourceSchema(compatibility) = all {
    state.sourceSchemaVersion == 0,
    state.outputSequence < MAX_SEQUENCE,
    state.controlObservationRevision < MAX_POSITION,
    compatibility.in(Set(
      ContractRecompile,
      ContractRebuildResnapshot
    )),
    state' = {
      sourceSchemaVersion: 1,
      sourceContractCompatibility: compatibility,
      sourceContractChangePending: true,
      sourceContractGenerationFloor:
        if (
          state.ledgerGeneration > state.desiredGeneration
        )
          state.ledgerGeneration
        else
          state.desiredGeneration,
      destructiveResnapshotOutstanding:
        compatibility == ContractRebuildResnapshot,
      controlObservationRevision:
        state.controlObservationRevision + 1,
      preflightRevalidated: false,
      deploymentEnabled:
        if (state.deployed)
          false
        else
          state.deploymentEnabled,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestIdentity: 0,
      status:
        if (state.deployed)
          Failed
        else
          state.status,
      initialized:
        if (state.deployed)
          false
        else
          state.initialized,
      sourceQueues:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          EMPTY_SOURCE_QUEUES
        else
          state.sourceQueues,
      connectorWalAvailable:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          TABLES.mapBy(_ => false)
        else
          state.connectorWalAvailable,
      snapshotRequired:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          TABLES.mapBy(_ => true)
        else
          state.snapshotRequired,
      snapshotInProgress:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          TABLES.mapBy(_ => false)
        else
          state.snapshotInProgress,
      snapshotCaptured:
        if (
          state.deployed
            and compatibility
              == ContractRebuildResnapshot
        )
          TABLES.mapBy(_ => false)
        else
          state.snapshotCaptured,
      outputSequence:
        if (state.deployed)
          state.outputSequence + 1
        else
          state.outputSequence,
      subscriberQueues:
        if (state.deployed)
          activeControlQueues(
            state,
            state.outputSequence + 1,
            ResyncRequired
          )
        else
          state.subscriberQueues,
      subscriberNeedsResync:
        if (state.deployed)
          activeResyncFlags(state)
        else
          state.subscriberNeedsResync,
      lastError:
        if (state.deployed)
          SchemaMismatch
        else
          NoError,
      ...state
    },
  }

  action reportBackpressure = all {
    backpressured,
    state' = {
      lastError: QueueFull,
      ...state
    },
  }

  pure def subscriptionAdmissible(s) = and {
    s.status == Running,
    s.initialized,
  }

  pure def subscriptionAdvanceAdmissible(s) =
    subscriptionAdmissible(s)

  action subscribe(subscriber, mode, surface) = all {
    subscriber.in(SUBSCRIBERS),
    subscriptionAdmissible(state),
    not(state.subscriberActive.get(subscriber)),
    state.outputSequence < MAX_SEQUENCE,
    or {
      surface == InternalService,
      mode == Lossy,
    },
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberActive:
        state.subscriberActive.set(subscriber, true),
      subscriberEnding:
        state.subscriberEnding.set(subscriber, false),
      subscriberMode:
        state.subscriberMode.set(subscriber, mode),
      subscriberSurface:
        state.subscriberSurface.set(subscriber, surface),
      subscriberNeedsResync:
        state.subscriberNeedsResync.set(
          subscriber,
          false
        ),
      subscriberCursor:
        state.subscriberCursor.set(subscriber, -1),
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        List(dataEnvelope(
          state.outputSequence + 1,
          CUSTOMERS,
          state.connectorCursor.get(CUSTOMERS),
          state.viewTotals
        ))
      ),
      lastError: NoError,
      ...state
    },
  }

  // The pinned HTTP endpoint has one sender for this modeled pipeline/view.
  // Multiple public consumers are fan-out subscribers and do not each acquire
  // an upstream sender.
  action openUpstreamSender(subscriber, maxBatches) = all {
    subscriber.in(SUBSCRIBERS),
    maxBatches.in(UPSTREAM_BATCH_LIMITS),
    subscriptionAdmissible(state),
    state.subscriberActive.get(subscriber),
    not(state.upstreamSenderActive),
    state' = {
      upstreamSenderActive: true,
      upstreamSenderOwner: subscriber,
      upstreamSenderMaxBatches: maxBatches,
      upstreamSenderBatches: 0,
      upstreamTerminalEmitted: false,
      upstreamTerminalKind: End,
      upstreamTerminalLossless: false,
      upstreamTerminationCause: CleanEof,
      upstreamCompletedByLimit: false,
      upstreamConcurrentSenderRejected: false,
      lastError: NoError,
      ...state
    },
  }

  action rejectConcurrentUpstreamSender = all {
    state.upstreamSenderActive,
    state' = {
      upstreamConcurrentSenderRejected: true,
      lastError: UpstreamSenderConflict,
      ...state
    },
  }

  action receiveUpstreamDataBatch = all {
    state.upstreamSenderActive,
    state.upstreamSenderBatches == 0,
    state' = {
      upstreamSenderBatches: 1,
      lastError: NoError,
      ...state
    },
  }

  // Reaching the caller's explicit positive max_batches count is the only
  // modeled normal HTTP iterator completion and adds no resync envelope.
  action completeUpstreamAtExplicitBatchLimit = all {
    state.upstreamSenderActive,
    state.upstreamSenderMaxBatches == 1,
    state.upstreamSenderBatches == 1,
    state' = {
      upstreamSenderActive: false,
      upstreamTerminalEmitted: false,
      upstreamCompletedByLimit: true,
      lastError: NoError,
      ...state
    },
  }

  // EOF, timeout, transport closure, and sender eviction are indistinguishable
  // continuity failures in the pinned SDK. An unbounded end is terminal,
  // explicitly non-lossless, and forces every active fan-out consumer to
  // resnapshot. The sender owner identifies the single upstream resource; it
  // is not the only downstream subscriber affected by its failure.
  action terminateUpstreamUnexpectedly(cause) = all {
    cause.in(Set(
      CleanEof,
      RequestsTimeout,
      TruncatedChunk,
      SenderEviction
    )),
    state.upstreamSenderActive,
    not(
      state.upstreamSenderMaxBatches == 1
        and state.upstreamSenderBatches == 1
    ),
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      upstreamSenderActive: false,
      upstreamTerminalEmitted: true,
      upstreamTerminalKind: ResyncRequired,
      upstreamTerminalLossless: false,
      upstreamTerminationCause: cause,
      upstreamCompletedByLimit: false,
      outputSequence: state.outputSequence + 1,
      subscriberEnding:
        SUBSCRIBERS.mapBy(subscriber =>
          state.subscriberActive.get(subscriber)
        ),
      subscriberNeedsResync: activeResyncFlags(state),
      subscriberQueues: activeControlQueues(
        state,
        state.outputSequence + 1,
        ResyncRequired
      ),
      lastError: CursorUncertain,
      ...state
    },
  }

  action acknowledgeSubscriber(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    state.subscriberQueues.get(subscriber).length() > 0,
    state' = {
      subscriberCursor: state.subscriberCursor.set(
        subscriber,
        state.subscriberQueues.get(subscriber)
          .head().sequence
      ),
      subscriberActive: state.subscriberActive.set(
        subscriber,
        not(
          state.subscriberQueues.get(subscriber)
            .head().kind == End
        )
      ),
      subscriberEnding: state.subscriberEnding.set(
        subscriber,
        false
      ),
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        if (
          state.subscriberQueues.get(subscriber)
            .head().kind == End
        )
          List()
        else
          state.subscriberQueues.get(subscriber).tail()
      ),
      lastError: NoError,
      ...state
    },
  }

  action signalResyncRequired(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    state.subscriberNeedsResync.get(subscriber),
    state.subscriberQueues.get(subscriber).length() == 0,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        List(controlEnvelope(
          state.outputSequence + 1,
          ResyncRequired,
          state.viewTotals
        ))
      ),
      lastError: NoError,
      ...state
    },
  }

  action completeSubscriberResync(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.status == Running,
    state.subscriberActive.get(subscriber),
    state.subscriberNeedsResync.get(subscriber),
    state.subscriberQueues.get(subscriber).length() == 0,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberNeedsResync:
        state.subscriberNeedsResync.set(
          subscriber,
          false
        ),
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        List(dataEnvelope(
          state.outputSequence + 1,
          CUSTOMERS,
          state.connectorCursor.get(CUSTOMERS),
          state.viewTotals
        ))
      ),
      lastError: NoError,
      ...state
    },
  }

  action emitHeartbeat(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    not(state.subscriberEnding.get(subscriber)),
    state.subscriberQueues.get(subscriber).length()
      < MAX_SUBSCRIBER_QUEUE,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        state.subscriberQueues.get(subscriber).append(
          controlEnvelope(
            state.outputSequence + 1,
            Heartbeat,
            state.viewTotals
          )
        )
      ),
      ...state
    },
  }

  action endSubscription(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    not(state.subscriberEnding.get(subscriber)),
    state.subscriberQueues.get(subscriber).length()
      < MAX_SUBSCRIBER_QUEUE,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      outputSequence: state.outputSequence + 1,
      subscriberEnding:
        state.subscriberEnding.set(subscriber, true),
      subscriberQueues: state.subscriberQueues.set(
        subscriber,
        state.subscriberQueues.get(subscriber).append(
          controlEnvelope(
            state.outputSequence + 1,
            End,
            state.viewTotals
          )
        )
      ),
      ...state
    },
  }

  action disconnectSubscriber(subscriber) = all {
    subscriber.in(SUBSCRIBERS),
    state.subscriberActive.get(subscriber),
    state' = {
      subscriberActive:
        state.subscriberActive.set(subscriber, false),
      subscriberEnding:
        state.subscriberEnding.set(subscriber, false),
      subscriberNeedsResync:
        state.subscriberNeedsResync.set(
          subscriber,
          false
        ),
      subscriberQueues:
        state.subscriberQueues.set(subscriber, List()),
      // Consumer cancellation also cancels that consumer's global upstream
      // sender. Leaving it active would let a later transport failure enqueue
      // a terminal envelope for an already inactive subscriber.
      upstreamSenderActive:
        if (state.upstreamSenderOwner == subscriber)
          false
        else
          state.upstreamSenderActive,
      upstreamSenderOwner:
        if (state.upstreamSenderOwner == subscriber)
          -1
        else
          state.upstreamSenderOwner,
      upstreamSenderMaxBatches:
        if (state.upstreamSenderOwner == subscriber)
          0
        else
          state.upstreamSenderMaxBatches,
      upstreamSenderBatches:
        if (state.upstreamSenderOwner == subscriber)
          0
        else
          state.upstreamSenderBatches,
      upstreamTerminalEmitted:
        if (state.upstreamSenderOwner == subscriber)
          false
        else
          state.upstreamTerminalEmitted,
      upstreamTerminalKind:
        if (state.upstreamSenderOwner == subscriber)
          End
        else
          state.upstreamTerminalKind,
      upstreamTerminalLossless:
        if (state.upstreamSenderOwner == subscriber)
          false
        else
          state.upstreamTerminalLossless,
      upstreamCompletedByLimit:
        if (state.upstreamSenderOwner == subscriber)
          false
        else
          state.upstreamCompletedByLimit,
      lastError: NoError,
      ...state
    },
  }

  action queryKeysetPage(client, afterKey) = all {
    client.in(CLIENTS),
    afterKey.in(QUERY_AFTER_KEYS),
    state.deployed,
    state.initialized,
    state.status.in(Set(Running, Paused)),
    state' = {
      queryOK: state.queryOK.set(client, true),
      queryCustomerCursor:
        state.queryCustomerCursor.set(
          client,
          state.connectorCursor.get(CUSTOMERS)
        ),
      queryOrderCursor:
        state.queryOrderCursor.set(
          client,
          state.connectorCursor.get(ORDERS)
        ),
      queryTotals:
        state.queryTotals.set(client, state.viewTotals),
      queryAfterKey:
        state.queryAfterKey.set(client, afterKey),
      queryKeys:
        state.queryKeys.set(
          client,
          keysetPage(afterKey)
        ),
      queryLookaheadKeys:
        state.queryLookaheadKeys.set(
          client,
          keysetLookahead(afterKey)
        ),
      queryDuplicateViewKeyObserved:
        state.queryDuplicateViewKeyObserved.set(
          client,
          false
        ),
      queryDuplicateViewKeyRejected:
        state.queryDuplicateViewKeyRejected.set(
          client,
          false
        ),
      lastError: NoError,
      ...state
    },
  }

  action querySnapshot(client) =
    queryKeysetPage(client, -1)

  action rejectQuery(client) = all {
    client.in(CLIENTS),
    not(
      state.deployed
        and state.initialized
        and state.status.in(Set(Running, Paused))
    ),
    state' = {
      queryOK: state.queryOK.set(client, false),
      queryKeys: state.queryKeys.set(client, List()),
      queryLookaheadKeys:
        state.queryLookaheadKeys.set(client, List()),
      queryDuplicateViewKeyObserved:
        state.queryDuplicateViewKeyObserved.set(
          client,
          false
        ),
      queryDuplicateViewKeyRejected:
        state.queryDuplicateViewKeyRejected.set(
          client,
          false
        ),
      lastError: BackendUnavailable,
      ...state
    },
  }

  // The backend's public page and one-row lookahead each contain the same
  // otherwise encodable key. The wrapper retains this attempted validation
  // window only for the proof state; it emits no snapshot result.
  action rejectDuplicateViewKeyAcrossBoundary(client) = all {
    client.in(CLIENTS),
    state.deployed,
    state.initialized,
    state.status.in(Set(Running, Paused)),
    state' = {
      queryOK: state.queryOK.set(client, false),
      queryAfterKey: state.queryAfterKey.set(client, -1),
      queryKeys: state.queryKeys.set(client, List(0)),
      queryLookaheadKeys:
        state.queryLookaheadKeys.set(client, List(0)),
      queryDuplicateViewKeyObserved:
        state.queryDuplicateViewKeyObserved.set(
          client,
          true
        ),
      queryDuplicateViewKeyRejected:
        state.queryDuplicateViewKeyRejected.set(
          client,
          true
        ),
      lastError: DuplicateViewKey,
      ...state
    },
  }

  pure val MODEL_CHANGES = Set(
    PutCustomer({ id: 0, country: 0 }),
    PutCustomer({ id: 0, country: 1 }),
    PutCustomer({ id: 1, country: 0 }),
    PutCustomer({ id: 1, country: 1 }),
    RemoveCustomer(0),
    RemoveCustomer(1),
    PutOrder({ id: 0, customerId: 0, amount: 5 }),
    PutOrder({ id: 0, customerId: 1, amount: 10 }),
    PutOrder({ id: 1, customerId: 0, amount: 15 }),
    PutOrder({ id: 1, customerId: 1, amount: 20 }),
    RemoveOrder(0),
    RemoveOrder(1),
  )

  action beginSomeTransaction = {
    nondet client = CLIENTS.oneOf()
    beginTransaction(client)
  }

  action stageSomeChange = {
    nondet client = CLIENTS.oneOf()
    nondet change = MODEL_CHANGES.oneOf()
    stageChange(client, change)
  }

  action commitSomeTransaction = {
    nondet client = CLIENTS.oneOf()
    commitTransaction(client)
  }

  action rejectSomeCommit = {
    nondet client = CLIENTS.oneOf()
    rejectInvalidCommit(client)
  }

  action rollbackSomeTransaction = {
    nondet client = CLIENTS.oneOf()
    rollbackTransaction(client)
  }

  action beginSomeTableSnapshot = {
    nondet table = TABLES.oneOf()
    beginTableSnapshot(table)
  }

  action finishSomeTableSnapshot = {
    nondet table = TABLES.oneOf()
    finishTableSnapshot(table)
  }

  action applySomeTableBatch = {
    nondet table = TABLES.oneOf()
    applyNextTableBatch(table)
  }

  action redeliverSomeTableBatch = {
    nondet table = TABLES.oneOf()
    redeliverLastTableBatch(table)
  }

  action discardSomeReplay = {
    nondet table = TABLES.oneOf()
    discardReplayedTableBatch(table)
  }

  action loseSomeTableWal = {
    nondet table = TABLES.oneOf()
    loseTableWal(table)
  }

  action invalidateSomeCursor = {
    nondet table = TABLES.oneOf()
    invalidateConnectorCursor(table)
  }

  action subscribeSomeClient = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    nondet mode = Set(Reliable, Lossy).oneOf()
    nondet surface =
      Set(InternalService, HttpSse, HttpWebSocket)
        .oneOf()
    subscribe(subscriber, mode, surface)
  }

  action acknowledgeSomeSubscriber = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    acknowledgeSubscriber(subscriber)
  }

  action signalSomeResync = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    signalResyncRequired(subscriber)
  }

  action completeSomeResync = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    completeSubscriberResync(subscriber)
  }

  action heartbeatSomeSubscriber = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    emitHeartbeat(subscriber)
  }

  action endSomeSubscription = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    endSubscription(subscriber)
  }

  action disconnectSomeSubscriber = {
    nondet subscriber = SUBSCRIBERS.oneOf()
    disconnectSubscriber(subscriber)
  }

  action querySomeClient = {
    nondet client = CLIENTS.oneOf()
    nondet afterKey = QUERY_AFTER_KEYS.oneOf()
    queryKeysetPage(client, afterKey)
  }

  action rejectSomeQuery = {
    nondet client = CLIENTS.oneOf()
    rejectQuery(client)
  }

  action rejectSomeDuplicateViewKeyAcrossBoundary = {
    nondet client = CLIENTS.oneOf()
    rejectDuplicateViewKeyAcrossBoundary(client)
  }

  action step = any {
    selectAsyncApi,
    supplyApplicationOwnedExecutionPool,
    rejectAsyncFacadeWithoutExecutionPool,
    selectSyncApi,
    rejectAsyncApiFromSyncMode,
    rejectSyncApiFromAsyncMode,
    admitBorrowedAsyncEngine,
    admitOwnedAsyncEngine,
    admitBorrowedIdleAsyncConnection,
    rejectBorrowedAsyncConnectionWithTransaction,
    closePreparedAsyncFacade,
    beginCooperativeAsyncObservation,
    expireCooperativeAsyncObservationDeadline,
    finishTimedOutAsyncObservationWorker,
    beginAsyncMutation,
    cancelAsyncMutationBeforeAcquire,
    acquireAsyncMutationLock,
    rejectSecondSameConnectableCheckout,
    requestAsyncCancellationAfterAcquire,
    dispatchAsyncFelderaMutation,
    completeAsyncFelderaMutation,
    completeAsyncFelderaMutationUncertain,
    completeAsyncPostVerification,
    finalizeAsyncLedger,
    cleanupAsyncMutation,
    closeOwnedAsyncEngine,
    reconcileUncertainAsyncMutation,
    admitAsyncServiceUnary,
    completeAsyncServiceUnary,
    admitAsyncServiceSubscription,
    reachAsyncSubscriptionProbe,
    reachAsyncSubscriptionPostNext,
    reachAsyncSubscriptionYield,
    suspendAsyncConsumerAtYield,
    resumeAsyncConsumerFromYield,
    beginAsyncServiceDrain,
    beginAsyncServiceClose,
    rejectNewAsyncServiceAdmission,
    timeoutAsyncServiceDrain,
    stopAsyncSubscriptionAtBoundary,
    finishAsyncServiceClose,
    awaitFastApiAsyncProvider,
    enterFastApiLifespan,
    raiseFastApiLifespanBodyError,
    beginFastApiLifespanShutdown,
    raiseFastApiServiceCloseError,
    finishFastApiLifespan,
    configureDurableV3Target(1, 1, Set(0)),
    configureDurableV3Target(2, 2, Set(1)),
    configureDurableV3Target(3, 3, Set(0, 1)),
    acquireExactDurableV3SourceLocks,
    beginDurableV3Operation(DurableApply, 1),
    beginDurableV3Operation(DurableApply, 2),
    beginDurableV3Operation(DurableResnapshot, 1),
    beginDurableV3Operation(DurableResnapshot, 2),
    beginDurableV3Operation(DurableDecommission, 1),
    beginDurableV3Operation(DurableDecommission, 2),
    inspectDurableV3RecoveryAuthority,
    establishFormerDurableV3WorkerTermination,
    explicitlyTakeOverDurableV3Operation,
    rejectStaleDurableV3RecoveryAuthority,
    recordDurableV3ResetVerified,
    resumeDurableV3ResnapshotApply,
    recordDurableV3BackendVerified,
    poisonDurableV3Operation,
    finalizeDurableV3ServingRevision,
    finalizeDurableV3Tombstone,
    recordIdempotentDurableV3ServingReceipt(1),
    recordIdempotentDurableV3ServingReceipt(2),
    retryExactDurableV3Completion(
      1,
      DurableApply,
      0,
      0,
      Set(),
      1,
      1,
      Set(0),
      DurableServingCompletion
    ),
    rejectConflictingDurableV3CompletionReuse(
      1,
      DurableApply,
      0,
      0,
      Set(),
      2,
      2,
      Set(1),
      DurableServingCompletion
    ),
    attemptDurableV3PreparedRead,
    recordDurableV3StructuralEvidence(true),
    recordDurableV3StructuralEvidence(false),
    expireDurableV3StructuralEvidence,
    detectDurableV3ContinuityLoss,
    observeFreshnessWithoutAuthenticatedFrontier,
    acquireSharedReadLease,
    releaseSharedReadLease,
    acquireExclusiveMutationLease,
    releaseExclusiveMutationLease,
    revalidateControlRuntimeUnderExclusiveLease,
    attemptPreparedRead(1),
    attemptPreparedRead(2),
    bufferPreparedDataCallbackResult(1),
    bufferPreparedDataCallbackResult(2),
    postVerifyPreparedDataCallback,
    configureInvalidHttpReadTimeout,
    configureInvalidHttpConnectTimeout,
    restoreFinitePositiveHttpTimeouts,
    beginSubscriptionHttpRead(1),
    beginSubscriptionHttpRead(2),
    completeSubscriptionHttpRead,
    postProbeSubscriptionHttpRead,
    configureDistinctLockAndLedgerConnectables,
    configureCustomOwnershipTable(1),
    configureCustomOwnershipTable(2),
    claimPhysicalIdForForeignPipeline(0),
    claimPhysicalIdForForeignPipeline(1),
    rotateDeploymentIdentityKeyWithoutMigration,
    restoreDeploymentIdentityKey,
    observeRuntimeVersionEnvironmentOverride,
    observePlatformCompilerEnvironmentOverride,
    clearRuntimeCompilerEnvironmentOverrides,
    omitExplicitPinnedRuntimeConfiguration,
    restoreExplicitPinnedRuntimeConfiguration,
    driftDeployedExecutableContentWithoutChangingTags,
    observeIncompleteDeployedExecutableContent,
    driftDeployedNormalizedRuntimeConfigRoot,
    deleteRecreateDeployedBackendWithSameContentAndTags,
    mutateRestoreDeployedBackendWithSameContentAndTags,
    observeLegacyLedgerWithoutBackendIdentity,
    driftControlExecutableContentWithoutChangingIdentity,
    observeIncompleteControlExecutableContent,
    driftControlNormalizedRuntimeConfigRoot,
    deleteRecreateControlBackendWithSameContentAndTags,
    mutateRestoreControlBackendWithSameContentAndTags,
    observeLegacyControlLedgerWithoutBackendIdentity,
    configureNextSameIdentityControlTarget,
    configureNextChangedIdentityControlTarget,
    configureCurrentGenerationControlReset,
    acknowledgeControlResetDestruction,
    acknowledgeControlStartResnapshot,
    acknowledgeControlDecommissionDestruction,
    makeTargetConnectorStateDirty(0),
    makeTargetConnectorStateDirty(1),
    failResetAfterNontransactionalSlotDrop,
    finishVerifiedControlReset,
    loseProcessLocalResnapshotToken,
    changeTargetIdentityAfterToken,
    tamperResnapshotTokenTargetBinding,
    tamperResnapshotTokenPriorCompiledProgram,
    deployControlTargetBackend,
    commitControlLedgerAndOwnership,
    requestControlStartRunning,
    requestControlStartPaused,
    startControlBackend,
    loseControlStartResponseAfterApplied,
    retryExactTargetControlStart,
    resumeControlBackend,
    forceStopControlBackend,
    deleteBackendBeforeTombstoneCommit,
    decommissionControlPipeline,
    loseCommittedDecommissionResult,
    retryCommittedDecommissionTombstone,
    planNativePostgresPipeline,
    acknowledgeGenerationResnapshot,
    inspectDeployment,
    observeOrphanInspectionOwnership,
    observeMissingInspectionOwnership,
    observeWrongPhysicalInspectionOwnership,
    observeMismatchedInspectionOwnershipIdentity,
    advanceInspectableState,
    failObserverCallback,
    raiseControllerBodyError,
    failControllerLifecycleCleanup,
    failControllerAdvisoryAcquireOrRelease,
    observeKnownControllerLockContention,
    bindRuntimeIdentity(STOCK_RUNTIME),
    bindRuntimeIdentity(CDC_RUNTIME),
    bindRuntimeIdentity(ATOMIC_CDC_RUNTIME),
    bindRuntimeIdentity(QUALIFIED_RUNTIME),
    bindRuntimeIdentity(UNATTESTED_RUNTIME),
    observeRuntimeIdentity(STOCK_RUNTIME),
    observeRuntimeIdentity(
      STOCK_RUNTIME_WITH_OBSERVED_DIGEST
    ),
    observeRuntimeIdentity(CDC_RUNTIME),
    observeRuntimeIdentity(ATOMIC_CDC_RUNTIME),
    observeRuntimeIdentity(QUALIFIED_RUNTIME),
    observeRuntimeIdentity(UNATTESTED_RUNTIME),
    configureDeploymentGeneration(1, 1),
    configureDeploymentGeneration(2, 2),
    configureDeploymentGeneration(3, 3),
    recompileChangedSourceContract,
    recordCompiledDeploymentContract(false, true),
    recordCompiledDeploymentContract(true, false),
    recordCompiledDeploymentContract(true, true),
    recordNativeCdcCapability(CdcUnknown),
    recordNativeCdcCapability(CdcAuthFailed),
    recordNativeCdcCapability(CdcUnsupported),
    recordNativeCdcCapability(CdcVerified),
    recordSessionIdentity(FactUnknown),
    recordSessionIdentity(FactFailed),
    recordSessionIdentity(FactVerified),
    recordPostgresObservedIdentity(
      CUSTOMERS,
      POSTGRES_IDENTITY_A
    ),
    recordPostgresObservedIdentity(
      ORDERS,
      POSTGRES_IDENTITY_A
    ),
    observePostgresIdentityUnavailable(CUSTOMERS),
    observePostgresIdentityUnavailable(ORDERS),
    observePostgresPhysicalIdentityDrift(CUSTOMERS),
    observePostgresPhysicalIdentityDrift(ORDERS),
    recordTableReplicationPreflight(
      CUSTOMERS,
      FactVerified,
      FactVerified
    ),
    recordTableReplicationPreflight(
      ORDERS,
      FactVerified,
      FactVerified
    ),
    recordTableReplicationPreflight(
      CUSTOMERS,
      FactFailed,
      FactVerified
    ),
    recordTableReplicationPreflight(
      ORDERS,
      FactVerified,
      FactFailed
    ),
    recordConnectorStateStore(StoreUnknown, DdlUnknown),
    recordConnectorStateStore(StoreMissing, DdlUnknown),
    recordConnectorStateStore(StoreMissing, DdlDenied),
    recordConnectorStateStore(StoreMissing, DdlGranted),
    recordConnectorStateStore(StoreSchemaPrepared, DdlDenied),
    recordConnectorStateStore(StoreSchemaPrepared, DdlGranted),
    recordConnectorStateStore(StoreReady, DdlDenied),
    bindPostgresPreflightEvidence,
    acceptAlphaRelease,
    executeReviewedStateStoreSetup,
    installTruncateGuard(CUSTOMERS),
    installTruncateGuard(ORDERS),
    attemptSourceTruncate(CUSTOMERS),
    attemptSourceTruncate(ORDERS),
    operatorProvisionE2eDatabaseSentinel(false),
    operatorProvisionE2eDatabaseSentinel(true),
    recordExactE2eDatabaseResetAck,
    beginSerializedE2eRun,
    attemptE2eDatabaseReset,
    finishSerializedE2eRun,
    validateProgram,
    requestPostgresOutputSink,
    beginLedgerAdmission,
    applyBackendUnderLedgerLock,
    commitGenerationLedger,
    abortBackendApplyUnderLedgerLock,
    failLedgerCommitAfterBackendSuccess,
    rejectLedgerAdmission,
    reuseAppliedGeneration,
    rejectIdempotentBackendDrift,
    connectorProvisionStateStore,
    finishProvisioning,
    finishInitialization,
    beginSomeTableSnapshot,
    finishSomeTableSnapshot,
    acknowledgeStartResnapshot,
    startRuntime,
    startPaused,
    resumeRuntime,
    pauseRuntime,
    rejectCommunityGracefulStop,
    forceStopCommunity,
    stopRuntime,
    finishStopping,
    deleteProgram,
    markUnavailable,
    markFailed,
    loseStatus,
    resolveUnknown,
    observeStandby,
    observeAwaitingApproval,
    observeBootstrapping,
    observeConcurrentBootstrapping,
    observeSynchronizing,
    observeReplaying,
    observeSuspended,
    continueInitialization,
    recoverRuntime,
    beginSomeTransaction,
    stageSomeChange,
    commitSomeTransaction,
    rejectSomeCommit,
    rollbackSomeTransaction,
    applySomeTableBatch,
    redeliverSomeTableBatch,
    discardSomeReplay,
    loseSomeTableWal,
    invalidateSomeCursor,
    changeSourceSchema(ContractRecompile),
    changeSourceSchema(ContractRebuildResnapshot),
    reportBackpressure,
    subscribeSomeClient,
    openUpstreamSender(0, 0),
    openUpstreamSender(0, 1),
    openUpstreamSender(1, 0),
    openUpstreamSender(1, 1),
    rejectConcurrentUpstreamSender,
    receiveUpstreamDataBatch,
    completeUpstreamAtExplicitBatchLimit,
    terminateUpstreamUnexpectedly(CleanEof),
    terminateUpstreamUnexpectedly(RequestsTimeout),
    terminateUpstreamUnexpectedly(TruncatedChunk),
    terminateUpstreamUnexpectedly(SenderEviction),
    acknowledgeSomeSubscriber,
    signalSomeResync,
    completeSomeResync,
    heartbeatSomeSubscriber,
    endSomeSubscription,
    disconnectSomeSubscriber,
    querySomeClient,
    rejectSomeQuery,
    rejectSomeDuplicateViewKeyAcrossBoundary,
  }

  // Under the fairness assumptions documented in the literate spec—no new
  // commits, retained WAL, a scheduled running worker, and reliable consumers
  // eventually acknowledging—the independently moving connectors converge.
  temporal eventuallyQuiescent =
    and {
      admittedDeployment(state),
      state.status == Running,
      TABLES.exists(table =>
        not(tableCaughtUp(state, table))
      ),
    }.leadsTo(caughtUp)
}
