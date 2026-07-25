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
  pure val MANIFEST_FINGERPRINTS = Set(0, 1, 2, 3)
  // Program hashes are interned separately from manifest fingerprints even
  // though deterministic scenarios reuse the same small integers.
  pure val PROGRAM_HASHES = Set(0, 1, 2, 3)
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

  // Feldera's public egress does not identify the last snapshot record. V1
  // therefore refuses to invent a true/false snapshot boundary marker.
  type SnapshotMarker =
    | SnapshotUnknown

  type ErrorCode =
    | NoError
    | UnsupportedFeature
    | NativeCdcUnknown
    | NativeCdcAuthFailed
    | NativeCdcUnsupported
    | SessionIdentityMismatch
    | ReplicaIdentityNotFull
    | PublicationNotDedicated
    | PreflightEvidenceMissing
    | PreflightRevalidationFailed
    | StateStoreUnknown
    | StateStoreMissing
    | StateStoreDdlDenied
    | GenerationConflict
    | DeploymentContractRejected
    | ControllerDrift
    | LedgerUpdateFailed
    | TruncateForbidden
    | DestructiveDatabaseRefused
    | AlphaGateClosed
    | ConstraintViolation
    | SchemaMismatch
    | QueueFull
    | BackendUnavailable
    | WalUnavailable
    | CursorUncertain

  type NativeCdcCapability =
    | CdcVerified
    | CdcAuthFailed
    | CdcUnsupported
    | CdcUnknown

  type PreflightFact =
    | FactVerified
    | FactFailed
    | FactUnknown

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

  // Validation is an observational, non-deploying phase. Blocked variants are
  // explicit so callers never mistake UNKNOWN for a transient success.
  type ProgramValidation =
    | ValidationNotRun
    | ValidationPassed
    | ValidationBlockedCdcUnknown
    | ValidationBlockedCdcAuthFailed
    | ValidationBlockedCdcUnsupported
    | ValidationBlockedDeploymentContract
    | ValidationBlockedSessionIdentity
    | ValidationBlockedReplicaIdentity
    | ValidationBlockedPublication
    | ValidationBlockedPreflightEvidence
    | ValidationBlockedStoreUnknown
    | ValidationBlockedStoreMissing
    | ValidationBlockedDdl
    | ValidationBlockedAlpha

  // Strings are interned as finite integers in the executable abstraction.
  // Version, revision, build ID, and platform are mandatory. A digest is
  // optional, but when present it participates in the immutable identity.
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
  // linux/arm64. Build IDs 324000 and 665201 distinguish the official stock
  // executable from the PR-6652 test overlay. Only the overlay's digest is
  // present here so the finite model also retains the API's digest-absent case.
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

  pure val RUNTIME_IDENTITIES =
    Set(STOCK_RUNTIME, CDC_RUNTIME)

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

  type System = {
    status: RuntimeStatus,
    deployed: bool,
    deploymentEnabled: bool,
    initialized: bool,
    deleted: bool,
    sourceSchemaVersion: int,
    compiledSchemaVersion: int,
    structuredRelationProvenance: bool,
    exactSourceConnectorContract: bool,

    runtimeIdentityBound: bool,
    runtimeIdentity: RuntimeIdentity,
    nativeCdcCapability: NativeCdcCapability,
    connectorStateStore: ConnectorStateStore,
    connectorDdlPrivilege: DdlPrivilege,
    preflightEvidenceBound: bool,
    preflightRevalidated: bool,
    alphaReleaseGate: AlphaReleaseGate,
    programValidation: ProgramValidation,
    validatedRuntimeIdentity: RuntimeIdentity,
    validatedSchemaVersion: int,
    desiredGeneration: int,
    desiredManifestFingerprint: int,
    desiredProgramHash: int,
    validatedGeneration: int,
    validatedManifestFingerprint: int,
    ledgerGeneration: int,
    ledgerManifestFingerprint: int,
    ledgerRuntimeIdentity: RuntimeIdentity,
    ledgerLockHeld: bool,
    pendingLedgerGeneration: int,
    pendingLedgerManifestFingerprint: int,
    pendingProgramHash: int,
    backendApplySucceeded: bool,
    deployedGeneration: int,
    deployedManifestFingerprint: int,
    deployedProgramHash: int,
    deployedRuntimeIdentity: RuntimeIdentity,

    sessionIdentity: PreflightFact,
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

    queryOK: int -> bool,
    queryCustomerCursor: int -> int,
    queryOrderCursor: int -> int,
    queryTotals: int -> (int -> int),
    queryAfterKey: int -> int,
    queryKeys: int -> List[int],
    lastError: ErrorCode,
  }

  pure val EMPTY_SOURCE_QUEUES =
    TABLES.mapBy(_ => List())

  pure val EMPTY_SUBSCRIBER_QUEUES =
    SUBSCRIBERS.mapBy(_ => List())

  pure val NO_ACTIVE_SUBSCRIBERS =
    SUBSCRIBERS.mapBy(_ => false)

  pure val INITIAL_SYSTEM: System = {
    status: NotFound,
    deployed: false,
    deploymentEnabled: false,
    initialized: false,
    deleted: false,
    sourceSchemaVersion: 0,
    compiledSchemaVersion: 0,
    structuredRelationProvenance: true,
    exactSourceConnectorContract: true,

    runtimeIdentityBound: false,
    runtimeIdentity: STOCK_RUNTIME,
    nativeCdcCapability: CdcUnknown,
    connectorStateStore: StoreUnknown,
    connectorDdlPrivilege: DdlUnknown,
    preflightEvidenceBound: false,
    preflightRevalidated: false,
    alphaReleaseGate: AlphaClosed,
    programValidation: ValidationNotRun,
    validatedRuntimeIdentity: STOCK_RUNTIME,
    validatedSchemaVersion: -1,
    desiredGeneration: 1,
    desiredManifestFingerprint: 1,
    desiredProgramHash: 1,
    validatedGeneration: 0,
    validatedManifestFingerprint: 0,
    ledgerGeneration: 0,
    ledgerManifestFingerprint: 0,
    ledgerRuntimeIdentity: STOCK_RUNTIME,
    ledgerLockHeld: false,
    pendingLedgerGeneration: 0,
    pendingLedgerManifestFingerprint: 0,
    pendingProgramHash: 0,
    backendApplySucceeded: false,
    deployedGeneration: 0,
    deployedManifestFingerprint: 0,
    deployedProgramHash: 0,
    deployedRuntimeIdentity: STOCK_RUNTIME,

    sessionIdentity: FactUnknown,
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

    queryOK: CLIENTS.mapBy(_ => false),
    queryCustomerCursor: CLIENTS.mapBy(_ => -1),
    queryOrderCursor: CLIENTS.mapBy(_ => -1),
    queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
    queryAfterKey: CLIENTS.mapBy(_ => -1),
    queryKeys: CLIENTS.mapBy(_ => List()),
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

  // The pinned official executable is the mandatory negative target. Only the
  // distinctly identified one-patch overlay may produce a verified positive
  // observation in this finite alpha-conformance model.
  pure def pinnedCapabilityObservationOK(identity, capability) =
    (capability == CdcVerified)
      .implies(identity == CDC_RUNTIME)

  pure def stateStoreAdmissible(s) = and {
    or {
      s.connectorStateStore == StoreReady,
      s.connectorStateStore == StoreSchemaPrepared,
      s.connectorStateStore == StoreMissing,
    },
    s.connectorDdlPrivilege == DdlGranted,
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

  // dedicatedPublication is the finite aggregate of the concrete facts:
  // source exists and is an ordinary table, schema USAGE/table SELECT/RLS are
  // safe, the publication exists, contains exactly this table, has no row
  // filter or column list, is not FOR ALL TABLES, and publishes
  // insert/update/delete. Unknown or failed component facts map to non-verified.
  pure def strictPostgresPreflightAdmissible(s) = and {
    s.sessionIdentity == FactVerified,
    TABLES.forall(table => and {
      s.replicaIdentityFull.get(table) == FactVerified,
      s.dedicatedPublication.get(table) == FactVerified,
    }),
  }

  // This boolean pair is the finite abstraction of immutable compiler
  // provenance plus exact connector admission: no raw source/view DDL or
  // prelude/epilogue SQL, exactly one uniquely named postgres_cdc_input
  // connector per source, unique bindings, and no view/output connector.
  pure def compiledDeploymentContractAdmissible(s) = and {
    s.structuredRelationProvenance,
    s.exactSourceConnectorContract,
  }

  pure def nativeCdcPrerequisites(s) = and {
    s.runtimeIdentityBound,
    pinnedCapabilityObservationOK(
      s.runtimeIdentity,
      s.nativeCdcCapability
    ),
    s.nativeCdcCapability == CdcVerified,
    strictPostgresPreflightAdmissible(s),
    stateStoreAdmissible(s),
  }

  pure def validationCanPass(s) = and {
    compiledDeploymentContractAdmissible(s),
    nativeCdcPrerequisites(s),
    s.preflightEvidenceBound,
    s.alphaReleaseGate == AlphaAccepted,
  }

  pure def expectedValidation(s) =
    if (not(compiledDeploymentContractAdmissible(s)))
      ValidationBlockedDeploymentContract
    else if (
      not(s.runtimeIdentityBound)
        or s.nativeCdcCapability == CdcUnknown
    )
      ValidationBlockedCdcUnknown
    else if (s.nativeCdcCapability == CdcAuthFailed)
      ValidationBlockedCdcAuthFailed
    else if (s.nativeCdcCapability == CdcUnsupported)
      ValidationBlockedCdcUnsupported
    else if (s.sessionIdentity != FactVerified)
      ValidationBlockedSessionIdentity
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
    else if (
      not(s.runtimeIdentityBound)
        or s.nativeCdcCapability == CdcUnknown
    )
      NativeCdcUnknown
    else if (s.nativeCdcCapability == CdcAuthFailed)
      NativeCdcAuthFailed
    else if (s.nativeCdcCapability == CdcUnsupported)
      NativeCdcUnsupported
    else if (s.sessionIdentity != FactVerified)
      SessionIdentityMismatch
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
    validationCanPass(s),
    s.validatedRuntimeIdentity == s.runtimeIdentity,
    s.validatedSchemaVersion == s.sourceSchemaVersion,
    s.validatedGeneration == s.desiredGeneration,
    s.validatedManifestFingerprint
      == s.desiredManifestFingerprint,
  }

  pure def admittedDeployment(s) = and {
    s.deployed,
    s.deploymentEnabled,
    s.preflightRevalidated,
    deploymentAdmitted(s),
  }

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
    s.deployedManifestFingerprint
      == s.ledgerManifestFingerprint,
    s.deployedRuntimeIdentity == s.ledgerRuntimeIdentity,
    s.deployedProgramHash == s.desiredProgramHash,
  }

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

  val TypeOK = and {
    state.sourceSchemaVersion.in(Set(0, 1)),
    state.compiledSchemaVersion.in(Set(0, 1)),
    state.validatedSchemaVersion.in(Set(-1, 0, 1)),
    state.committedTxid.in(POSITIONS),
    state.outputSequence.in(SEQUENCES),
    state.desiredGeneration.in(GENERATIONS),
    state.desiredGeneration > 0,
    state.desiredManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.desiredManifestFingerprint > 0,
    state.desiredProgramHash.in(PROGRAM_HASHES),
    state.desiredProgramHash > 0,
    state.validatedGeneration.in(GENERATIONS),
    state.validatedManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.ledgerGeneration.in(GENERATIONS),
    state.ledgerManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.deployedGeneration.in(GENERATIONS),
    state.deployedManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.deployedProgramHash.in(PROGRAM_HASHES),
    state.pendingLedgerGeneration.in(GENERATIONS),
    state.pendingLedgerManifestFingerprint.in(
      MANIFEST_FINGERPRINTS
    ),
    state.pendingProgramHash.in(PROGRAM_HASHES),
    runtimeIdentityOK(state.runtimeIdentity),
    runtimeIdentityOK(state.validatedRuntimeIdentity),
    runtimeIdentityOK(state.ledgerRuntimeIdentity),
    runtimeIdentityOK(state.deployedRuntimeIdentity),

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
        state.validatedRuntimeIdentity == state.runtimeIdentity,
        state.validatedSchemaVersion == state.sourceSchemaVersion,
        state.validatedGeneration == state.desiredGeneration,
        state.validatedManifestFingerprint
          == state.desiredManifestFingerprint,
      }),
    (state.programValidation == ValidationPassed)
      .implies(validationCanPass(state)),
    state.deploymentEnabled.implies(and {
      state.deployed,
      deploymentAdmitted(state),
      compiledDeploymentContractAdmissible(state),
      nativeCdcPrerequisites(state),
      state.preflightEvidenceBound,
      state.preflightRevalidated,
    }),
    (state.nativeCdcCapability == CdcUnknown)
      .implies(not(state.deploymentEnabled)),
    (state.nativeCdcCapability == CdcAuthFailed)
      .implies(not(state.deploymentEnabled)),
    (state.nativeCdcCapability == CdcUnsupported)
      .implies(not(state.deploymentEnabled)),
    pinnedCapabilityObservationOK(
      state.runtimeIdentity,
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
  }

  val generationLedgerInvariant = and {
    (state.ledgerGeneration == 0).implies(
      state.ledgerManifestFingerprint == 0
    ),
    (state.ledgerGeneration > 0).implies(
      state.ledgerManifestFingerprint > 0
    ),
    not(state.ledgerLockHeld).implies(and {
      not(state.backendApplySucceeded),
      state.pendingLedgerGeneration == 0,
      state.pendingLedgerManifestFingerprint == 0,
      state.pendingProgramHash == 0,
    }),
    state.ledgerLockHeld.implies(and {
      state.preflightRevalidated,
      state.pendingLedgerGeneration
        > state.ledgerGeneration,
      state.pendingLedgerManifestFingerprint > 0,
      state.pendingProgramHash > 0,
      not(state.deploymentEnabled),
    }),
    state.backendApplySucceeded.implies(and {
      state.ledgerLockHeld,
      state.deployed,
      state.status == Provisioning,
      state.deployedGeneration
        == state.pendingLedgerGeneration,
      state.deployedManifestFingerprint
        == state.pendingLedgerManifestFingerprint,
      state.deployedProgramHash
        == state.pendingProgramHash,
    }),
    state.deploymentEnabled.implies(and {
      not(state.ledgerLockHeld),
      state.deployed,
      state.ledgerGeneration > 0,
      state.deployedGeneration == state.ledgerGeneration,
      state.deployedManifestFingerprint
        == state.ledgerManifestFingerprint,
      state.deployedRuntimeIdentity
        == state.ledgerRuntimeIdentity,
      state.deployedProgramHash
        == state.desiredProgramHash,
    }),
    and {
      state.deploymentEnabled,
      state.programValidation == ValidationPassed,
    }.implies(and {
      state.deployedGeneration == state.desiredGeneration,
      state.deployedManifestFingerprint
        == state.desiredManifestFingerprint,
      state.deployedProgramHash == state.desiredProgramHash,
      state.deployedRuntimeIdentity == state.runtimeIdentity,
    }),
  }

  val sourceContractInvariant =
    not(state.sourceTruncateApplied)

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

  val subscriberInvariant =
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
    })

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
          keysetPageOK(
            state.queryAfterKey.get(client),
            state.queryKeys.get(client)
          ),
        }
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
    transactionInvariant,
    connectorInvariant,
    viewInvariant,
    runtimeAdmissionInvariant,
    generationLedgerInvariant,
    sourceContractInvariant,
    e2eDatabaseSafetyInvariant,
    lifecycleInvariant,
    subscriberInvariant,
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

  // Runtime identity is selected once for this manager/catalog entry. Version,
  // revision, build ID, and platform are mandatory; an optional digest, when
  // present, is part of the identity. Every deployed ledger record copies the
  // whole tuple.
  action bindRuntimeIdentity(identity) = all {
    runtimeIdentityOK(identity),
    state.status == NotFound,
    not(state.deployed),
    not(state.runtimeIdentityBound),
    state' = {
      runtimeIdentityBound: true,
      runtimeIdentity: identity,
      nativeCdcCapability: CdcUnknown,
      sessionIdentity: FactUnknown,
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
      validatedManifestFingerprint: 0,
      lastError: NoError,
      ...state
    },
  }

  action configureDeploymentGeneration(
    generation,
    manifestFingerprint
  ) = all {
    generation.in(GENERATIONS),
    generation > 0,
    manifestFingerprint.in(MANIFEST_FINGERPRINTS),
    manifestFingerprint > 0,
    state.status.in(Set(NotFound, Failed)),
    not(state.ledgerLockHeld),
    state' = {
      desiredGeneration: generation,
      desiredManifestFingerprint: manifestFingerprint,
      desiredProgramHash: manifestFingerprint,
      deploymentEnabled: false,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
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
      state.runtimeIdentity,
      capability
    ),
    state' = {
      nativeCdcCapability: capability,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
      lastError: NoError,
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
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
      lastError: NoError,
      ...state
    },
  }

  // This action represents constructing one complete, successful,
  // credential-free preflight evidence set in compiled connector order. The
  // desired manifest fingerprint cryptographically covers that evidence.
  action bindPostgresPreflightEvidence = all {
    state.runtimeIdentityBound,
    not(state.deployed),
    state.status == NotFound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    state' = {
      preflightEvidenceBound: true,
      preflightRevalidated: false,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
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
      validatedManifestFingerprint: 0,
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
      lastError: NoError,
      ...state
    },
  }

  // TRUNCATE has no successful transition. The optional guard records whether
  // PostgreSQL would reject this attempt defensively; the source contract
  // rejects it even when no guard is installed.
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
      validatedRuntimeIdentity: state.runtimeIdentity,
      validatedSchemaVersion: state.sourceSchemaVersion,
      validatedGeneration: state.desiredGeneration,
      validatedManifestFingerprint:
        state.desiredManifestFingerprint,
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
    state.desiredGeneration > state.ledgerGeneration,
    state' = {
      ledgerLockHeld: true,
      preflightRevalidated: true,
      pendingLedgerGeneration: state.desiredGeneration,
      pendingLedgerManifestFingerprint:
        state.desiredManifestFingerprint,
      pendingProgramHash: state.desiredProgramHash,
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
    state.pendingLedgerManifestFingerprint
      == state.desiredManifestFingerprint,
    state.pendingProgramHash == state.desiredProgramHash,
    state' = {
      status: Provisioning,
      deployed: true,
      deploymentEnabled: false,
      initialized: false,
      deleted: false,
      compiledSchemaVersion: state.sourceSchemaVersion,
      deployedGeneration: state.pendingLedgerGeneration,
      deployedManifestFingerprint:
        state.pendingLedgerManifestFingerprint,
      deployedProgramHash: state.pendingProgramHash,
      deployedRuntimeIdentity: state.runtimeIdentity,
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
      ledgerManifestFingerprint:
        state.pendingLedgerManifestFingerprint,
      ledgerRuntimeIdentity: state.deployedRuntimeIdentity,
      ledgerLockHeld: false,
      pendingLedgerGeneration: 0,
      pendingLedgerManifestFingerprint: 0,
      pendingProgramHash: 0,
      backendApplySucceeded: false,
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
      pendingLedgerManifestFingerprint: 0,
      pendingProgramHash: 0,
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
      pendingLedgerManifestFingerprint: 0,
      pendingProgramHash: 0,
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
        state.desiredManifestFingerprint
          != state.ledgerManifestFingerprint,
      },
    },
    state' = {
      preflightRevalidated: true,
      lastError: GenerationConflict,
      ...state
    },
  }

  // An exact generation/manifest retry still reruns strict preflight, then
  // returns a no-apply result only when backend status is usable and the
  // reconstructed two-part Feldera tag equals the full desired program hash.
  action reuseAppliedGeneration = all {
    deploymentAdmitted(state),
    state.preflightEvidenceBound,
    strictPostgresPreflightAdmissible(state),
    stateStoreAdmissible(state),
    not(state.ledgerLockHeld),
    state.desiredGeneration == state.ledgerGeneration,
    state.desiredManifestFingerprint
      == state.ledgerManifestFingerprint,
    backendUsableForIdempotentReuse(state),
    state' = {
      preflightRevalidated: true,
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
    state.desiredManifestFingerprint
      == state.ledgerManifestFingerprint,
    not(backendUsableForIdempotentReuse(state)),
    state' = {
      preflightRevalidated: true,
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
      hasLastApplied:
        state.hasLastApplied.set(table, false),
      lastError: NoError,
      ...state
    },
  }

  action startRuntime = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Running,
      lastError: NoError,
      ...state
    },
  }

  action startPaused = all {
    state.deployed,
    state.initialized,
    state.status == Stopped,
    state.compiledSchemaVersion
      == state.sourceSchemaVersion,
    state' = {
      status: Paused,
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
    state.deployedRuntimeIdentity == CDC_RUNTIME,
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
    state.deployedRuntimeIdentity == CDC_RUNTIME,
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
      queryOK: CLIENTS.mapBy(_ => false),
      queryCustomerCursor: CLIENTS.mapBy(_ => -1),
      queryOrderCursor: CLIENTS.mapBy(_ => -1),
      queryTotals: CLIENTS.mapBy(_ => ZERO_TOTALS),
      queryAfterKey: CLIENTS.mapBy(_ => -1),
      queryKeys: CLIENTS.mapBy(_ => List()),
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

  action changeSourceSchema = all {
    state.sourceSchemaVersion == 0,
    state.outputSequence < MAX_SEQUENCE,
    state' = {
      sourceSchemaVersion: 1,
      preflightRevalidated: false,
      deploymentEnabled:
        if (state.deployed)
          false
        else
          state.deploymentEnabled,
      programValidation: ValidationNotRun,
      validatedSchemaVersion: -1,
      validatedGeneration: 0,
      validatedManifestFingerprint: 0,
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
        if (state.deployed)
          EMPTY_SOURCE_QUEUES
        else
          state.sourceQueues,
      connectorWalAvailable:
        if (state.deployed)
          TABLES.mapBy(_ => false)
        else
          state.connectorWalAvailable,
      snapshotRequired:
        if (state.deployed)
          TABLES.mapBy(_ => true)
        else
          state.snapshotRequired,
      snapshotInProgress:
        if (state.deployed)
          TABLES.mapBy(_ => false)
        else
          state.snapshotInProgress,
      snapshotCaptured:
        if (state.deployed)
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

  action subscribe(subscriber, mode, surface) = all {
    subscriber.in(SUBSCRIBERS),
    state.status == Running,
    state.initialized,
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
      lastError: BackendUnavailable,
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

  action step = any {
    bindRuntimeIdentity(STOCK_RUNTIME),
    bindRuntimeIdentity(CDC_RUNTIME),
    configureDeploymentGeneration(1, 1),
    configureDeploymentGeneration(2, 2),
    configureDeploymentGeneration(3, 3),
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
    changeSourceSchema,
    reportBackpressure,
    subscribeSomeClient,
    acknowledgeSomeSubscriber,
    signalSomeResync,
    completeSomeResync,
    heartbeatSomeSubscriber,
    endSomeSubscription,
    disconnectSomeSubscriber,
    querySomeClient,
    rejectSomeQuery,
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
