module PgViewKitTests {
  import PgViewKit.* from "pgviewkit"

  action recordVerifiedPostgresPreflight =
    recordSessionIdentity(FactVerified)
      .then(recordTableReplicationPreflight(
        CUSTOMERS,
        FactVerified,
        FactVerified
      ))
      .then(recordTableReplicationPreflight(
        ORDERS,
        FactVerified,
        FactVerified
      ))

  action admitVerifiedNativeCdc =
    bindRuntimeIdentity(CDC_RUNTIME)
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)

  action bootstrapBothTables = admitVerifiedNativeCdc
    .then(compileDeploy)
    .then(finishProvisioning)
    .then(finishInitialization)
    .then(beginTableSnapshot(CUSTOMERS))
    .then(finishTableSnapshot(CUSTOMERS))
    .then(beginTableSnapshot(ORDERS))
    .then(finishTableSnapshot(ORDERS))

  action commitCustomerAndOrder(amount) =
    beginTransaction(0)
      .then(stageChange(
        0,
        PutCustomer({ id: 0, country: 0 })
      ))
      .then(stageChange(
        0,
        PutOrder({
          id: 0,
          customerId: 0,
          amount: amount,
        })
      ))
      .then(commitTransaction(0))

  run validationIsNonMutatingAndIdentityBoundTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.validatedRuntimeIdentity == CDC_RUNTIME,
        state.validatedRuntimeIdentity
          == state.runtimeIdentity,
        state.validatedSchemaVersion
          == state.sourceSchemaVersion,
        state.validatedGeneration == 1,
        state.validatedManifestFingerprint == 1,
        state.runtimeIdentity.version == 324,
        state.runtimeIdentity.revision == 79,
        state.runtimeIdentity.buildId == 665201,
        state.runtimeIdentity.platform == 64,
        state.runtimeIdentity.imageDigestPresent,
        state.status == NotFound,
        not(state.deployed),
        not(state.deploymentEnabled),
        state.pg == EMPTY_DATABASE,
        state.engine == EMPTY_DATABASE,
        state.sourceQueues == EMPTY_SOURCE_QUEUES,
        state.sourcePosition.get(CUSTOMERS) == 0,
        state.sourcePosition.get(ORDERS) == 0,
        state.connectorDdlPrivilege == DdlGranted,
        state.ledgerGeneration == 0,
        not(state.ledgerLockHeld),
        state.lastError == NoError,
        safety,
      }))

  run runtimeBuildAndPlatformAreIdentityDimensionsTest =
    init
      .then(check(and {
        STOCK_RUNTIME.version == CDC_RUNTIME.version,
        STOCK_RUNTIME.revision == CDC_RUNTIME.revision,
        STOCK_RUNTIME.platform == CDC_RUNTIME.platform,
        STOCK_RUNTIME.buildId != CDC_RUNTIME.buildId,
        STOCK_RUNTIME != CDC_RUNTIME,
        runtimeIdentityOK(STOCK_RUNTIME),
        runtimeIdentityOK(CDC_RUNTIME),
        not(pinnedCapabilityObservationOK(
          STOCK_RUNTIME,
          CdcVerified
        )),
        pinnedCapabilityObservationOK(
          CDC_RUNTIME,
          CdcVerified
        ),
        safety,
      }))

  run structuredExactSourceConnectorContractIsMandatoryTest =
    init
      .then(recordCompiledDeploymentContract(false, true))
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedDeploymentContract,
        state.lastError == DeploymentContractRejected,
        not(deploymentAdmitted(state)),
        not(state.deploymentEnabled),
        safety,
      }))
      .then(recordCompiledDeploymentContract(true, false))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedDeploymentContract,
        state.lastError == DeploymentContractRejected,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(recordCompiledDeploymentContract(true, true))
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.lastError == NoError,
        deploymentAdmitted(state),
        safety,
      }))

  run unknownNativeCdcCapabilityFailsClosedTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcUnknown))
      .then(recordConnectorStateStore(
        StoreReady,
        DdlDenied
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedCdcUnknown,
        state.lastError == NativeCdcUnknown,
        not(deploymentAdmitted(state)),
        not(connectorsCaughtUp),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.status == NotFound,
        safety,
      }))

  run authenticatedCapabilityProbeFailureIsDistinctTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcAuthFailed))
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedCdcAuthFailed,
        state.lastError == NativeCdcAuthFailed,
        state.nativeCdcCapability == CdcAuthFailed,
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.status == NotFound,
        safety,
      }))

  run unsupportedStockRuntimeCleanlyBlocksTest =
    init
      .then(bindRuntimeIdentity(STOCK_RUNTIME))
      .then(recordNativeCdcCapability(CdcUnsupported))
      .then(recordConnectorStateStore(
        StoreReady,
        DdlDenied
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.runtimeIdentity == STOCK_RUNTIME,
        state.runtimeIdentity.buildId == 324000,
        state.runtimeIdentity.platform == 64,
        not(state.runtimeIdentity.imageDigestPresent),
        state.runtimeIdentity.imageDigest == 0,
        state.programValidation
          == ValidationBlockedCdcUnsupported,
        state.lastError == NativeCdcUnsupported,
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.pg == EMPTY_DATABASE,
        safety,
      }))

  run strictPostgresPreflightFactsAreMandatoryTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedSessionIdentity,
        state.lastError == SessionIdentityMismatch,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(recordSessionIdentity(FactVerified))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedReplicaIdentity,
        state.lastError == ReplicaIdentityNotFull,
        safety,
      }))
      .then(recordTableReplicationPreflight(
        CUSTOMERS,
        FactVerified,
        FactVerified
      ))
      .then(recordTableReplicationPreflight(
        ORDERS,
        FactVerified,
        FactFailed
      ))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedPublication,
        state.lastError == PublicationNotDedicated,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(recordTableReplicationPreflight(
        ORDERS,
        FactVerified,
        FactVerified
      ))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedPreflightEvidence,
        state.lastError == PreflightEvidenceMissing,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(bindPostgresPreflightEvidence)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        strictPostgresPreflightAdmissible(state),
        deploymentAdmitted(state),
        safety,
      }))

  run preparedSchemaDoesNotBypassUnconditionalDdlTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordConnectorStateStore(
        StoreMissing,
        DdlGranted
      ))
      .then(executeReviewedStateStoreSetup)
      .then(check(and {
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlGranted,
        not(state.deployed),
        safety,
      }))
      .then(recordVerifiedPostgresPreflight)
      // Even after schema setup, revoked database CREATE or schema authority
      // remains a hard preflight failure.
      .then(recordConnectorStateStore(
        StoreSchemaPrepared,
        DdlDenied
      ))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationBlockedDdl,
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlDenied,
        state.lastError == StateStoreDdlDenied,
        not(deploymentAdmitted(state)),
        not(state.deployed),
        safety,
      }))
      .then(recordConnectorStateStore(
        StoreSchemaPrepared,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlGranted,
        deploymentAdmitted(state),
        safety,
      }))

  run reviewedSetupAllowsConnectorOwnedProvisioningTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordConnectorStateStore(
        StoreMissing,
        DdlGranted
      ))
      .then(executeReviewedStateStoreSetup)
      .then(check(and {
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlGranted,
        state.programValidation == ValidationNotRun,
        not(state.deployed),
        safety,
      }))
      .then(recordVerifiedPostgresPreflight)
      .then(bindPostgresPreflightEvidence)
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.connectorStateStore == StoreSchemaPrepared,
        state.connectorDdlPrivilege == DdlGranted,
        state.lastError == NoError,
        deploymentAdmitted(state),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.status == NotFound,
        state.pg == EMPTY_DATABASE,
        state.engine == EMPTY_DATABASE,
        safety,
      }))
      .then(compileDeploy)
      .then(check(and {
        state.status == Provisioning,
        state.deployed,
        state.deploymentEnabled,
        state.programValidation == ValidationPassed,
        state.connectorStateStore == StoreSchemaPrepared,
        state.ledgerGeneration == 1,
        state.ledgerManifestFingerprint == 1,
        state.ledgerRuntimeIdentity == CDC_RUNTIME,
        state.deployedRuntimeIdentity == CDC_RUNTIME,
        admittedDeployment(state),
        safety,
      }))
      .then(connectorProvisionStateStore)
      .then(check(and {
        state.status == Provisioning,
        state.connectorStateStore == StoreReady,
        state.programValidation == ValidationPassed,
        admittedDeployment(state),
        safety,
      }))
      .then(finishProvisioning)
      .then(check(and {
        state.status == Initializing,
        state.connectorStateStore == StoreReady,
        safety,
      }))

  run alphaGateRequiresExplicitAcceptanceTest =
    init
      .then(bindRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(recordVerifiedPostgresPreflight)
      .then(recordConnectorStateStore(
        StoreReady,
        DdlGranted
      ))
      .then(bindPostgresPreflightEvidence)
      .then(validateProgram)
      .then(check(and {
        state.alphaReleaseGate == AlphaClosed,
        state.programValidation == ValidationBlockedAlpha,
        state.lastError == AlphaGateClosed,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(acceptAlphaRelease)
      .then(validateProgram)
      .then(check(and {
        state.alphaReleaseGate == AlphaAccepted,
        state.programValidation == ValidationPassed,
        deploymentAdmitted(state),
        not(state.deployed),
        safety,
      }))

  run lifecycleBootstrapsIndependentEmptySnapshotsTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(compileDeploy)
      .then(check(and {
        state.status == Provisioning,
        state.deployed,
        state.deploymentEnabled,
        admittedDeployment(state),
        state.runtimeIdentity == CDC_RUNTIME,
        state.programValidation == ValidationPassed,
        not(state.initialized),
      }))
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(check(and {
        state.status == Bootstrapping,
        not(state.initialized),
        state.snapshotRequired.get(CUSTOMERS),
        state.snapshotRequired.get(ORDERS),
      }))
      .then(beginTableSnapshot(CUSTOMERS))
      .then(check(and {
        state.status == Synchronizing,
        state.snapshotInProgress.get(CUSTOMERS),
        state.snapshotBoundary.get(CUSTOMERS) == 0,
      }))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(check(and {
        state.snapshotCaptured.get(CUSTOMERS),
        not(state.snapshotCaptured.get(ORDERS)),
        not(state.initialized),
      }))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(check(and {
        state.status == Running,
        state.initialized,
        state.connectorCursor.get(CUSTOMERS) == 0,
        state.connectorCursor.get(ORDERS) == 0,
        caughtUp,
        safety,
      }))

  run generationLedgerLocksApplyThenRecordsSuccessTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(beginLedgerAdmission)
      .then(check(and {
        state.ledgerLockHeld,
        state.pendingLedgerGeneration == 1,
        state.ledgerGeneration == 0,
        not(state.deployed),
        not(state.backendApplySucceeded),
        not(state.deploymentEnabled),
        state.status == NotFound,
        safety,
      }))
      .then(applyBackendUnderLedgerLock)
      .then(check(and {
        state.ledgerLockHeld,
        state.backendApplySucceeded,
        state.ledgerGeneration == 0,
        state.deployedGeneration == 1,
        state.status == Provisioning,
        not(state.deploymentEnabled),
        safety,
      }))
      .then(commitGenerationLedger)
      .then(check(and {
        not(state.ledgerLockHeld),
        not(state.backendApplySucceeded),
        state.ledgerGeneration == 1,
        state.ledgerManifestFingerprint == 1,
        state.deploymentEnabled,
        safety,
      }))
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(beginTableSnapshot(CUSTOMERS))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(reuseAppliedGeneration)
      .then(check(and {
        state.ledgerGeneration == 1,
        state.deployed,
        state.status == Running,
        state.deployedProgramHash == state.desiredProgramHash,
        state.lastError == NoError,
        safety,
      }))
      .then(stopRuntime)
      .then(finishStopping)
      .then(deleteProgram)
      .then(check(and {
        state.ledgerGeneration == 1,
        state.ledgerManifestFingerprint == 1,
        state.ledgerRuntimeIdentity == CDC_RUNTIME,
        not(state.deployed),
        state.status == NotFound,
        safety,
      }))
      .then(rejectIdempotentBackendDrift)
      .then(check(and {
        state.ledgerGeneration == 1,
        not(state.deployed),
        state.status == NotFound,
        state.lastError == ControllerDrift,
        safety,
      }))
      .then(configureDeploymentGeneration(1, 2))
      .then(validateProgram)
      .then(rejectLedgerAdmission)
      .then(check(and {
        state.lastError == GenerationConflict,
        state.ledgerGeneration == 1,
        state.ledgerManifestFingerprint == 1,
        not(state.deployed),
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(validateProgram)
      .then(beginLedgerAdmission)
      .then(check(and {
        state.ledgerLockHeld,
        state.ledgerGeneration == 1,
        state.pendingLedgerGeneration == 2,
        state.pendingLedgerManifestFingerprint == 2,
        safety,
      }))
      .then(applyBackendUnderLedgerLock)
      .then(check(and {
        state.ledgerLockHeld,
        state.backendApplySucceeded,
        state.ledgerGeneration == 1,
        state.deployedGeneration == 2,
        not(state.deploymentEnabled),
        safety,
      }))
      .then(failLedgerCommitAfterBackendSuccess)
      .then(check(and {
        not(state.ledgerLockHeld),
        state.ledgerGeneration == 1,
        state.deployedGeneration == 2,
        state.status == Failed,
        state.lastError == LedgerUpdateFailed,
        not(state.deploymentEnabled),
        safety,
      }))
      .then(beginLedgerAdmission)
      .then(applyBackendUnderLedgerLock)
      .then(commitGenerationLedger)
      .then(check(and {
        state.status == Provisioning,
        state.ledgerGeneration == 2,
        state.ledgerManifestFingerprint == 2,
        state.deployedGeneration == 2,
        state.deployedManifestFingerprint == 2,
        state.deployedRuntimeIdentity == CDC_RUNTIME,
        safety,
      }))
      .then(markFailed)
      .then(configureDeploymentGeneration(1, 1))
      .then(validateProgram)
      .then(rejectLedgerAdmission)
      .then(check(and {
        state.lastError == GenerationConflict,
        state.ledgerGeneration == 2,
        state.ledgerManifestFingerprint == 2,
        state.deployedGeneration == 2,
        not(state.deploymentEnabled),
        safety,
      }))

  run postgresOutputSinkIsExplicitlyUnsupportedTest =
    init
      .then(requestPostgresOutputSink)
      .then(check(and {
        state.status == NotFound,
        not(state.deployed),
        state.lastError == UnsupportedFeature,
        safety,
      }))
      .then(admitVerifiedNativeCdc)
      .then(compileDeploy)
      .then(check(and {
        state.status == Provisioning,
        state.deployed,
        state.lastError == NoError,
        safety,
      }))

  run truncateIsForbiddenWithOrWithoutOptionalGuardTest =
    init
      .then(attemptSourceTruncate(CUSTOMERS))
      .then(check(and {
        state.lastError == TruncateForbidden,
        not(state.lastTruncateAttemptGuarded),
        not(state.sourceTruncateApplied),
        state.pg == EMPTY_DATABASE,
        state.sourceQueues == EMPTY_SOURCE_QUEUES,
        safety,
      }))
      .then(installTruncateGuard(ORDERS))
      .then(attemptSourceTruncate(ORDERS))
      .then(check(and {
        state.truncateGuardInstalled.get(ORDERS),
        state.lastTruncateAttemptGuarded,
        state.lastError == TruncateForbidden,
        not(state.sourceTruncateApplied),
        state.pg == EMPTY_DATABASE,
        state.committedTxid == 0,
        safety,
      }))

  run databaseResetRequiresIndependentAckAndPreexistingSentinelTest =
    init
      // An acknowledgement alone cannot manufacture database evidence.
      .then(recordExactE2eDatabaseResetAck)
      .then(beginSerializedE2eRun)
      .then(attemptE2eDatabaseReset)
      .then(check(and {
        state.e2eDatabaseResetAckAccepted,
        not(state.e2eDatabaseSentinelPreexisting),
        not(state.e2eDatabaseSentinelMatches),
        not(state.e2eDatabaseResetAdmitted),
        state.lastError == DestructiveDatabaseRefused,
        state.pg == EMPTY_DATABASE,
        safety,
      }))
      .then(finishSerializedE2eRun)
      // A matching sentinel cannot substitute for the separate reset ack.
      .then(operatorProvisionE2eDatabaseSentinel(true))
      .then(beginSerializedE2eRun)
      .then(attemptE2eDatabaseReset)
      .then(check(and {
        state.e2eDatabaseSentinelPreexisting,
        state.e2eDatabaseSentinelMatches,
        not(state.e2eDatabaseResetAckAccepted),
        not(state.e2eDatabaseResetAdmitted),
        state.lastError == DestructiveDatabaseRefused,
        state.pg == EMPTY_DATABASE,
        safety,
      }))

  run matchingSentinelAdmitsOneSerializedDatabaseResetTest =
    init
      .then(operatorProvisionE2eDatabaseSentinel(false))
      .then(recordExactE2eDatabaseResetAck)
      .then(beginSerializedE2eRun)
      .then(attemptE2eDatabaseReset)
      .then(check(and {
        state.e2eDatabaseSentinelPreexisting,
        not(state.e2eDatabaseSentinelMatches),
        not(state.e2eDatabaseResetAdmitted),
        state.lastError == DestructiveDatabaseRefused,
        safety,
      }))
      .then(finishSerializedE2eRun)
      // The operator, not the harness, provisions the matching sentinel.
      .then(operatorProvisionE2eDatabaseSentinel(true))
      .then(recordExactE2eDatabaseResetAck)
      .then(beginSerializedE2eRun)
      .then(check(and {
        e2eDatabaseResetAdmissible(state),
        not(e2eRunCanBegin(state)),
        not(state.e2eDatabaseResetAdmitted),
        safety,
      }))
      .then(attemptE2eDatabaseReset)
      .then(check(and {
        state.e2eDatabaseResetAdmitted,
        state.e2eDatabaseSentinelPreexisting,
        state.e2eDatabaseSentinelMatches,
        state.e2eRunLeaseHeld,
        state.lastError == NoError,
        safety,
      }))
      .then(finishSerializedE2eRun)
      .then(check(and {
        e2eRunCanBegin(state),
        not(state.e2eDatabaseResetAdmitted),
        not(state.e2eDatabaseResetAckAccepted),
        state.e2eDatabaseSentinelPreexisting,
        state.e2eDatabaseSentinelMatches,
        safety,
      }))

  run crossTableCommitCanBePartiallyVisibleTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(10))
      .then(check(and {
        state.committedTxid == 1,
        state.pg.customerPresent.get(0),
        state.pg.orderPresent.get(0),
        state.sourceQueues.get(CUSTOMERS).length() == 1,
        state.sourceQueues.get(ORDERS).length() == 1,
        state.sourceQueues.get(CUSTOMERS).head().txid
          == state.sourceQueues.get(ORDERS).head().txid,
        not(connectorsCaughtUp),
        state.viewTotals == ZERO_TOTALS,
        safety,
      }))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        state.engine.orderPresent.get(0),
        not(state.engine.customerPresent.get(0)),
        state.connectorCursor.get(ORDERS) == 1,
        state.connectorCursor.get(CUSTOMERS) == 0,
        state.viewTotals == ZERO_TOTALS,
        state.engine != state.pg,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        caughtUp,
        state.engine == state.pg,
        state.viewTotals.get(0) == 10,
        state.viewTotals == evaluateView(state.pg),
        safety,
      }))

  run reverseConnectorOrderAlsoConvergesTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(5))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        state.engine.customerPresent.get(0),
        not(state.engine.orderPresent.get(0)),
        state.viewTotals == ZERO_TOTALS,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 5,
        safety,
      }))

  run rollbackNeverEntersEitherConnectorTest =
    init
      .then(bootstrapBothTables)
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutCustomer({ id: 0, country: 0 })
      ))
      .then(stageChange(
        0,
        PutOrder({
          id: 0,
          customerId: 0,
          amount: 10,
        })
      ))
      .then(rollbackTransaction(0))
      .then(check(and {
        not(state.pg.customerPresent.get(0)),
        not(state.pg.orderPresent.get(0)),
        state.committedTxid == 0,
        state.sourceQueues.get(CUSTOMERS).length() == 0,
        state.sourceQueues.get(ORDERS).length() == 0,
        caughtUp,
        safety,
      }))

  run postgresConstraintFailureRequiresRollbackTest =
    init
      .then(bootstrapBothTables)
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutOrder({
          id: 0,
          customerId: 1,
          amount: 10,
        })
      ))
      .then(rejectInvalidCommit(0))
      .then(check(and {
        state.txOpen.get(0),
        state.txFailed.get(0),
        not(state.pg.orderPresent.get(0)),
        state.sourceQueues.get(ORDERS).length() == 0,
        state.lastError == ConstraintViolation,
        safety,
      }))
      .then(rollbackTransaction(0))
      .then(check(and {
        not(state.txOpen.get(0)),
        not(state.txFailed.get(0)),
        state.txStaged.get(0).length() == 0,
        safety,
      }))

  run perTableCursorsAdvanceIndependentlyTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(15))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        state.sourcePosition.get(CUSTOMERS) == 1,
        state.sourcePosition.get(ORDERS) == 1,
        state.connectorCursor.get(CUSTOMERS) == 1,
        state.connectorCursor.get(ORDERS) == 0,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        state.connectorCursor.get(CUSTOMERS) == 1,
        state.connectorCursor.get(ORDERS) == 1,
        caughtUp,
        safety,
      }))

  run duplicateDeliveryIsDiscardedWithinTheRunTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(5))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 5,
      }))
      .then(redeliverLastTableBatch(ORDERS))
      .then(check(and {
        state.sourceQueues.get(ORDERS).length() == 1,
        state.sourceQueues.get(ORDERS).head().position
          == state.connectorCursor.get(ORDERS),
        not(connectorsCaughtUp),
      }))
      .then(discardReplayedTableBatch(ORDERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 5,
        safety,
      }))

  run snapshotWalBoundaryRetainsConcurrentCommitTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(compileDeploy)
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(beginTableSnapshot(CUSTOMERS))
      .then(commitCustomerAndOrder(10))
      .then(check(and {
        state.snapshotBoundary.get(CUSTOMERS) == 0,
        state.sourcePosition.get(CUSTOMERS) == 1,
        state.sourceQueues.get(CUSTOMERS).length() == 1,
        state.sourceQueues.get(ORDERS).length() == 0,
      }))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(beginTableSnapshot(ORDERS))
      .then(check(
        state.snapshotBoundary.get(ORDERS) == 1
      ))
      .then(finishTableSnapshot(ORDERS))
      .then(check(and {
        state.status == Running,
        state.connectorCursor.get(CUSTOMERS) == 0,
        state.connectorCursor.get(ORDERS) == 1,
        state.engine.orderPresent.get(0),
        not(state.engine.customerPresent.get(0)),
        state.viewTotals == ZERO_TOTALS,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 10,
        safety,
      }))

  run walLossRequiresTargetedTableResnapshotTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(10))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(loseTableWal(ORDERS))
      .then(check(and {
        state.status == Failed,
        not(state.initialized),
        state.snapshotCaptured.get(CUSTOMERS),
        not(state.snapshotCaptured.get(ORDERS)),
        state.snapshotRequired.get(ORDERS),
        state.lastError == WalUnavailable,
        safety,
      }))
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutOrder({
          id: 0,
          customerId: 0,
          amount: 15,
        })
      ))
      .then(commitTransaction(0))
      .then(check(and {
        state.sourcePosition.get(ORDERS) == 2,
        state.sourceQueues.get(ORDERS).length() == 0,
      }))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(check(and {
        state.status == Running,
        state.initialized,
        state.connectorCursor.get(CUSTOMERS) == 1,
        state.connectorCursor.get(ORDERS) == 2,
        state.viewTotals.get(0) == 15,
        caughtUp,
        safety,
      }))

  run uncertainResumeCursorFailsClosedTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(10))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(invalidateConnectorCursor(CUSTOMERS))
      .then(check(and {
        state.status == Failed,
        state.snapshotRequired.get(CUSTOMERS),
        not(state.snapshotCaptured.get(CUSTOMERS)),
        state.lastError == CursorUncertain,
        not(connectorsCaughtUp),
        safety,
      }))
      .then(beginTableSnapshot(CUSTOMERS))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(check(and {
        state.status == Running,
        caughtUp,
        safety,
      }))

  run reliableSubscriberBackpressuresTheWorkerTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(
        0,
        Reliable,
        InternalService
      ))
      .then(check(
        state.subscriberQueues.get(0).length() == 1
      ))
      .then(commitCustomerAndOrder(10))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(
        state.subscriberQueues.get(0).length()
          == MAX_SUBSCRIBER_QUEUE
      ))
      .then(reportBackpressure)
      .then(check(and {
        backpressured,
        state.connectorCursor.get(ORDERS) == 0,
        state.sourceQueues.get(ORDERS).length() == 1,
        state.lastError == QueueFull,
        safety,
      }))
      .then(acknowledgeSubscriber(0))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        state.connectorCursor.get(ORDERS) == 1,
        state.subscriberQueues.get(0).length() == 2,
        caughtUp,
        state.viewTotals.get(0) == 10,
        safety,
      }))

  run lossySubscriberOverflowsWithoutBlockingTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, InternalService))
      .then(commitCustomerAndOrder(20))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(
        state.subscriberQueues.get(0).length()
          == MAX_SUBSCRIBER_QUEUE
      ))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        caughtUp,
        state.viewTotals.get(0) == 20,
        state.subscriberNeedsResync.get(0),
        state.subscriberQueues.get(0).length() == 1,
        state.subscriberQueues.get(0).head().kind
          == Overflow,
        safety,
      }))
      .then(acknowledgeSubscriber(0))
      .then(signalResyncRequired(0))
      .then(check(
        state.subscriberQueues.get(0).head().kind
          == ResyncRequired
      ))
      .then(acknowledgeSubscriber(0))
      .then(completeSubscriberResync(0))
      .then(check(and {
        not(state.subscriberNeedsResync.get(0)),
        state.subscriberQueues.get(0).head().kind
          == Data,
        state.subscriberQueues.get(0).head().totals.get(0)
          == 20,
        safety,
      }))

  run httpSseAndWebSocketAreAlwaysBestEffortTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, HttpSse))
      .then(subscribe(1, Lossy, HttpWebSocket))
      .then(check(and {
        state.subscriberActive.get(0),
        state.subscriberSurface.get(0) == HttpSse,
        state.subscriberMode.get(0) == Lossy,
        state.subscriberActive.get(1),
        state.subscriberSurface.get(1)
          == HttpWebSocket,
        state.subscriberMode.get(1) == Lossy,
        safety,
      }))
      .then(disconnectSubscriber(0))
      .then(disconnectSubscriber(1))
      .then(check(and {
        not(state.subscriberActive.get(0)),
        not(state.subscriberActive.get(1)),
        safety,
      }))

  run heartbeatAndEndAreExplicitControlEventsTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(
        0,
        Reliable,
        InternalService
      ))
      .then(acknowledgeSubscriber(0))
      .then(emitHeartbeat(0))
      .then(check(
        state.subscriberQueues.get(0).head().kind
          == Heartbeat
      ))
      .then(acknowledgeSubscriber(0))
      .then(endSubscription(0))
      .then(check(and {
        state.subscriberEnding.get(0),
        state.subscriberQueues.get(0).head().kind == End,
      }))
      .then(acknowledgeSubscriber(0))
      .then(check(and {
        not(state.subscriberActive.get(0)),
        not(state.subscriberEnding.get(0)),
        state.subscriberQueues.get(0).length() == 0,
        safety,
      }))

  run deterministicKeysetPagesExposeOneEnginePrefixTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(20))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(queryKeysetPage(0, -1))
      .then(pauseRuntime)
      .then(queryKeysetPage(1, 0))
      .then(check(and {
        state.queryOK.get(0),
        state.queryOK.get(1),
        state.queryAfterKey.get(0) == -1,
        state.queryKeys.get(0) == List(0),
        state.queryAfterKey.get(1) == 0,
        state.queryKeys.get(1) == List(1),
        state.queryCustomerCursor.get(1) == 1,
        state.queryOrderCursor.get(1) == 1,
        state.queryTotals.get(1).get(0) == 20,
        safety,
      }))
      .then(queryKeysetPage(0, 1))
      .then(check(and {
        state.queryAfterKey.get(0) == 1,
        state.queryKeys.get(0) == List(),
        keysetPageOK(
          state.queryAfterKey.get(0),
          state.queryKeys.get(0)
        ),
        safety,
      }))
      .then(markUnavailable)
      .then(rejectQuery(0))
      .then(check(and {
        not(state.queryOK.get(0)),
        state.lastError == BackendUnavailable,
        safety,
      }))
      .then(recoverRuntime)
      .then(check(and {
        state.status == Running,
        caughtUp,
        safety,
      }))

  run updatesMoveGroupsAndDeletesRetractTest =
    init
      .then(bootstrapBothTables)
      .then(commitCustomerAndOrder(10))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(applyNextTableBatch(ORDERS))
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutCustomer({ id: 0, country: 1 })
      ))
      .then(commitTransaction(0))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(check(and {
        state.viewTotals.get(0) == 0,
        state.viewTotals.get(1) == 10,
      }))
      .then(beginTransaction(0))
      .then(stageChange(0, RemoveOrder(0)))
      .then(commitTransaction(0))
      .then(applyNextTableBatch(ORDERS))
      .then(check(and {
        state.viewTotals == ZERO_TOTALS,
        caughtUp,
        safety,
      }))

  run schemaDriftFailsClosedUntilRecompiledTest =
    init
      .then(bootstrapBothTables)
      .then(changeSourceSchema)
      .then(check(and {
        state.status == Failed,
        not(state.initialized),
        state.sourceSchemaVersion == 1,
        state.compiledSchemaVersion == 0,
        state.snapshotRequired.get(CUSTOMERS),
        state.snapshotRequired.get(ORDERS),
        state.lastError == SchemaMismatch,
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(validateProgram)
      .then(compileDeploy)
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(beginTableSnapshot(CUSTOMERS))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(check(and {
        state.status == Running,
        state.compiledSchemaVersion == 1,
        state.compiledSchemaVersion
          == state.sourceSchemaVersion,
        state.deployedGeneration == 2,
        state.ledgerGeneration == 2,
        caughtUp,
        safety,
      }))

  run communityGracefulStopIsRejectedAndForcedStopIsTerminalTest =
    init
      .then(bootstrapBothTables)
      .then(rejectCommunityGracefulStop)
      .then(check(and {
        state.status == Running,
        state.lastError == UnsupportedFeature,
        state.deployed,
        state.initialized,
        safety,
      }))
      .then(forceStopCommunity)
      .then(check(and {
        state.status == Stopped,
        state.deployed,
        not(state.initialized),
        state.engine == EMPTY_DATABASE,
        state.viewTotals == ZERO_TOTALS,
        TABLES.forall(table =>
          state.snapshotRequired.get(table)
        ),
        state.lastError == NoError,
        safety,
      }))

  run stopDeleteDoesNotMutatePostgresTest =
    init
      .then(bootstrapBothTables)
      .then(beginTransaction(0))
      .then(stageChange(
        0,
        PutCustomer({ id: 0, country: 0 })
      ))
      .then(commitTransaction(0))
      .then(applyNextTableBatch(CUSTOMERS))
      .then(forceStopCommunity)
      .then(deleteProgram)
      .then(check(and {
        state.deleted,
        not(state.deployed),
        not(state.deploymentEnabled),
        not(state.initialized),
        state.status == NotFound,
        state.pg.customerPresent.get(0),
        state.committedTxid == 1,
        state.connectorCursor.get(CUSTOMERS) == -1,
        state.connectorCursor.get(ORDERS) == -1,
        safety,
      }))
}
