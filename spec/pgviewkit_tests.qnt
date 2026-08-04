module PgViewKitTests {
  import PgViewKit.* from "pgviewkit"

  action recordVerifiedPostgresPreflight =
    recordSessionIdentity(FactVerified)
      .then(recordPostgresObservedIdentity(
        CUSTOMERS,
        POSTGRES_IDENTITY_A
      ))
      .then(recordPostgresObservedIdentity(
        ORDERS,
        POSTGRES_IDENTITY_A
      ))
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
      .then(installTruncateGuard(CUSTOMERS))
      .then(installTruncateGuard(ORDERS))

  action admitVerifiedNativeCdc =
    selectFutureQualifiedRuntimeFixture
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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

  action deployControlGenerationOneStopped =
    acquireExclusiveMutationLease
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(deployControlTargetBackend)
      .then(commitControlLedgerAndOwnership)
      .then(releaseExclusiveMutationLease)

  action startThenForceStopControlGenerationOne =
    acquireExclusiveMutationLease
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(forceStopControlBackend)
      .then(releaseExclusiveMutationLease)

  action startControlGenerationOneRunning =
    deployControlGenerationOneStopped
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(requestControlStartRunning)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(releaseExclusiveMutationLease)

  action startControlGenerationOnePaused =
    deployControlGenerationOneStopped
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(requestControlStartPaused)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(releaseExclusiveMutationLease)

  action deployDurableV3GenerationOne =
    acquireExactDurableV3SourceLocks
      .then(beginDurableV3Operation(DurableApply, 1))
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3BackendVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(finalizeDurableV3ServingRevision)

  action resnapshotDurableV3GenerationTwo =
    configureDurableV3Target(2, 2, Set(1))
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(
        DurableResnapshot,
        2
      ))
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3ResetVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(establishFormerDurableV3WorkerTermination)
      .then(acquireExactDurableV3SourceLocks)
      .then(resumeDurableV3ResnapshotApply)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3BackendVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(finalizeDurableV3ServingRevision)

  run asyncFacadeRequiresApplicationOwnedExecutionPoolTest =
    init
      .then(selectAsyncApi)
      .then(rejectAsyncFacadeWithoutExecutionPool)
      .then(check(and {
        state.asyncSystem.executionPoolMissingRejected,
        state.asyncSystem.executionPoolOwnership
          == ExecutionPoolNotSupplied,
        not(state.asyncSystem.connectableAdmitted),
        state.asyncSystem.executionPoolLeases == 0,
        safety,
      }))

  run preparedFacadeReleasesButDoesNotCloseSharedExecutionPoolTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedAsyncEngine)
      .then(closePreparedAsyncFacade)
      .then(check(and {
        state.asyncSystem.executionPoolOwnership
          == ExecutionPoolApplicationOwned,
        state.asyncSystem.executionPoolLifecycle
          == ExecutionPoolOpen,
        state.asyncSystem.executionPoolLeases == 0,
        not(state.asyncSystem.preparedFacadeClosedPool),
        safety,
      }))

  run cooperativeObservationDeadlineRetainsWorkerPermitTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedAsyncEngine)
      .then(beginCooperativeAsyncObservation)
      .then(expireCooperativeAsyncObservationDeadline)
      .then(check(and {
        state.asyncSystem.observationDeadlineExpired,
        state.asyncSystem.observationCallerReturned,
        state.asyncSystem.observationWorkerActive,
        state.asyncSystem.observationPermitHeld,
        not(state.asyncSystem.observationWorkerCompleted),
        safety,
      }))
      .then(finishTimedOutAsyncObservationWorker)
      .then(check(and {
        state.asyncSystem.observationWorkerCompleted,
        not(state.asyncSystem.observationWorkerActive),
        not(state.asyncSystem.observationPermitHeld),
        safety,
      }))

  run durableV3ApplyAppendsRevisionAndServesWithoutOperationTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(attemptDurableV3PreparedRead)
      .then(check(and {
        state.durableV3.revisionGenerations == List(1),
        state.durableV3.revisionManifestIdentities
          == List(1),
        state.durableV3.headState == HeadServing,
        not(state.durableV3.operationPresent),
        state.durableV3.readAdmitted,
        durableControlV3Invariant,
        safety,
      }))

  run durableV3CompletionReceiptMakesRetryIdempotentAndRejectsReuseTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(retryExactDurableV3Completion(
        1,
        DurableApply,
        0,
        0,
        Set(),
        1,
        1,
        Set(0),
        DurableServingCompletion
      ))
      .then(check(and {
        state.durableV3.completionRetryMatched,
        not(state.durableV3.completionConflictRejected),
        state.durableV3.completionPresent.get(1),
        not(state.durableV3.operationPresent),
        state.durableV3.revisionGenerations == List(1),
        safety,
      }))
      .then(rejectConflictingDurableV3CompletionReuse(
        1,
        DurableApply,
        0,
        0,
        Set(),
        2,
        2,
        Set(1),
        DurableServingCompletion
      ))
      .then(check(and {
        state.durableV3.completionConflictRejected,
        not(state.durableV3.completionRetryMatched),
        state.durableV3.revisionGenerations == List(1),
        state.durableV3.headGeneration == 1,
        safety,
      }))

  run durableV3ServingNoopReceiptUsesAdmissionTransactionTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordIdempotentDurableV3ServingReceipt(2))
      .then(check(and {
        state.durableV3.headState == HeadServing,
        state.durableV3.headGeneration == 1,
        state.durableV3.revisionGenerations == List(1),
        not(state.durableV3.operationPresent),
        state.durableV3.completionPresent.get(2),
        not(state.durableV3.sourceLocksHeld),
        durableControlV3Invariant,
        safety,
      }))
      .then(retryExactDurableV3Completion(
        2,
        DurableApply,
        1,
        1,
        Set(0),
        1,
        1,
        Set(0),
        DurableServingCompletion
      ))
      .then(check(and {
        state.durableV3.completionRetryMatched,
        state.durableV3.revisionGenerations == List(1),
        state.durableV3.headGeneration == 1,
        not(state.durableV3.operationPresent),
        safety,
      }))

  run durableV3ResetPoisonsAndExcludesReadsUntilExactResumeTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(configureDurableV3Target(2, 2, Set(1)))
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(
        DurableResnapshot,
        2
      ))
      .then(attemptDurableV3PreparedRead)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3ResetVerified)
      .then(check(and {
        state.durableV3.headState == HeadPoisoned,
        state.durableV3.operationPresent,
        state.durableV3.operationCheckpoint
          == DurableResetVerified,
        not(state.durableV3.readAdmitted),
        durableControlV3Invariant,
        safety,
      }))
      .then(inspectDurableV3RecoveryAuthority)
      .then(establishFormerDurableV3WorkerTermination)
      .then(acquireExactDurableV3SourceLocks)
      .then(resumeDurableV3ResnapshotApply)
      .then(check(and {
        state.durableV3.operationId == 2,
        state.durableV3.ownerEpoch == 2,
        state.durableV3.stateEpoch == 3,
        state.durableV3.operationPhase == DurableApplying,
        durableControlV3Invariant,
        safety,
      }))

  run durableV3UnknownFormerWorkerCannotAuthorizeTakeoverTest =
    init
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(DurableApply, 1))
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(check(and {
        not(state.durableV3.formerWorkerTerminationEstablished),
        not(v3CrossProcessTakeoverAdmissible(state)),
        state.durableV3.ownerEpoch == 1,
        state.durableV3.stateEpoch == 1,
        durableControlV3Invariant,
        safety,
      }))

  run durableV3TakeoverFencesStaleRecoveryAuthorityTest =
    init
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(DurableApply, 1))
      .then(inspectDurableV3RecoveryAuthority)
      .then(establishFormerDurableV3WorkerTermination)
      .then(acquireExactDurableV3SourceLocks)
      .then(explicitlyTakeOverDurableV3Operation)
      .then(rejectStaleDurableV3RecoveryAuthority)
      .then(check(and {
        state.durableV3.ownerEpoch == 2,
        state.durableV3.stateEpoch == 2,
        not(state.durableV3.formerWorkerTerminationEstablished),
        state.durableV3.staleRecoveryAuthorityRejected,
        not(v3RecoveryAuthorityCurrent(state)),
        durableControlV3Invariant,
        safety,
      }))

  run durableV3SourceLocksUseExactGlobalOrderAcrossSwapTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(configureDurableV3Target(2, 2, Set(1)))
      .then(acquireExactDurableV3SourceLocks)
      .then(check(and {
        state.durableV3.currentSourceIds == Set(0),
        state.durableV3.targetSourceIds == Set(1),
        state.durableV3.sourceLockOrder == List(0, 1),
        v3SourceLockOrderExact(state),
        v3SourceLocksStrictlyIncrease(state),
        durableControlV3Invariant,
        safety,
      }))

  run durableV3RevisionsRemainAppendOnlyAcrossResnapshotTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(resnapshotDurableV3GenerationTwo)
      .then(check(and {
        state.durableV3.revisionGenerations
          == List(1, 2),
        state.durableV3.revisionManifestIdentities
          == List(1, 2),
        state.durableV3.headGeneration == 2,
        state.durableV3.headManifestIdentity == 2,
        state.durableV3.headState == HeadServing,
        not(state.durableV3.operationPresent),
        durableControlV3Invariant,
        safety,
      }))

  run durableV3DecommissionFinalizesPermanentTombstoneTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(acquireExactDurableV3SourceLocks)
      .then(beginDurableV3Operation(
        DurableDecommission,
        2
      ))
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3ResetVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(recordDurableV3BackendVerified)
      .then(inspectDurableV3RecoveryAuthority)
      .then(acquireExactDurableV3SourceLocks)
      .then(finalizeDurableV3Tombstone)
      .then(attemptDurableV3PreparedRead)
      .then(check(and {
        state.durableV3.headState == HeadTombstoned,
        not(state.durableV3.operationPresent),
        state.durableV3.currentSourceIds.size() == 0,
        state.durableV3.revisionGenerations == List(1),
        not(state.durableV3.readAdmitted),
        durableControlV3Invariant,
        safety,
      }))

  run structuralReadyNeverInventsEndToEndFreshnessTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(recordDurableV3StructuralEvidence(true))
      .then(observeFreshnessWithoutAuthenticatedFrontier)
      .then(check(and {
        state.durableV3.structuralReadiness
          == StructuralReady,
        not(state.durableV3.authenticatedSourceFrontier),
        state.durableV3.freshnessReadiness
          == FreshnessUnknown,
        durableControlV3Invariant,
        safety,
      }))
      .then(expireDurableV3StructuralEvidence)
      .then(check(and {
        state.durableV3.structuralReadiness
          == StructuralUnknown,
        state.durableV3.freshnessReadiness
          == FreshnessUnknown,
        safety,
      }))

  run continuityLossIsStickyUntilCompletedResnapshotTest =
    init
      .then(deployDurableV3GenerationOne)
      .then(detectDurableV3ContinuityLoss)
      .then(recordDurableV3StructuralEvidence(true))
      .then(attemptDurableV3PreparedRead)
      .then(check(and {
        state.durableV3.sourceContinuity
          == ResnapshotRequired,
        state.durableV3.structuralReadiness
          == StructuralUnknown,
        not(state.durableV3.readAdmitted),
        state.durableV3.freshnessReadiness
          == FreshnessUnknown,
        safety,
      }))
      .then(resnapshotDurableV3GenerationTwo)
      .then(check(and {
        state.durableV3.sourceContinuity
          == NoLossDetected,
        state.durableV3.headState == HeadServing,
        state.durableV3.revisionGenerations
          == List(1, 2),
        state.durableV3.freshnessReadiness
          == FreshnessUnknown,
        safety,
      }))

  run syncAndAsyncPublicModesCannotMixTest =
    init
      .then(selectSyncApi)
      .then(rejectAsyncApiFromSyncMode)
      .then(check(and {
        state.asyncSystem.apiMode == ApiSync,
        state.asyncSystem.mixedModeRejected,
        not(state.asyncSystem.connectableAdmitted),
        state.asyncSystem.felderaMutationDispatches == 0,
        state.asyncSystem.databaseWorkerThreads == 0,
        safety,
      }))

  run asyncModeRejectsSynchronousCounterpartsTest =
    init
      .then(selectAsyncApi)
      .then(rejectSyncApiFromAsyncMode)
      .then(check(and {
        state.asyncSystem.apiMode == ApiAsync,
        state.asyncSystem.mixedModeRejected,
        state.asyncSystem.felderaMutationDispatches == 0,
        safety,
      }))

  run borrowedActiveAsyncConnectionTransactionFailsBeforeIoTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(rejectBorrowedAsyncConnectionWithTransaction)
      .then(check(and {
        state.asyncSystem.connectableOwnership
          == BorrowedAsyncConnection,
        state.asyncSystem.callerTransactionPresent,
        state.asyncSystem.callerTransactionRejected,
        not(state.asyncSystem.connectableAdmitted),
        not(state.asyncSystem.nativeAsyncDbAwaited),
        state.asyncSystem.controlCheckouts == 0,
        not(state.asyncSystem.connectableClosedByWrapper),
        safety,
      }))

  run nativeAsyncControlUsesOneSessionAndCleansBorrowedConnectionTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedIdleAsyncConnection)
      .then(beginAsyncMutation)
      .then(acquireAsyncMutationLock)
      .then(rejectSecondSameConnectableCheckout)
      .then(check(and {
        state.asyncSystem.nativeAsyncDbAwaited,
        state.asyncSystem.databaseWorkerThreads == 0,
        state.asyncSystem.controlCheckouts == 1,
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
        state.asyncSystem.secondCheckoutRejected,
        not(state.asyncSystem.poolDeadlocked),
        safety,
      }))
      .then(dispatchAsyncFelderaMutation)
      .then(completeAsyncFelderaMutation)
      .then(completeAsyncPostVerification)
      .then(finalizeAsyncLedger)
      .then(cleanupAsyncMutation)
      .then(check(and {
        state.asyncSystem.phase == AsyncCompleted,
        state.asyncSystem.unlockCompleted,
        state.asyncSystem.implicitTransactionCleaned,
        not(state.asyncSystem.implicitTransactionOpen),
        state.asyncSystem.controlCheckouts == 0,
        not(state.asyncSystem.connectableClosedByWrapper),
        state.asyncSystem.felderaMutationDispatches == 1,
        safety,
      }))

  run cancellationBeforeAsyncAcquireDispatchesNothingTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedAsyncEngine)
      .then(beginAsyncMutation)
      .then(cancelAsyncMutationBeforeAcquire)
      .then(check(and {
        state.asyncSystem.phase
          == AsyncCancellationSurfaced,
        state.asyncSystem.cancellationSurfaced,
        not(state.asyncSystem.cancellationAfterAcquire),
        not(state.asyncSystem.advisoryLockHeld),
        state.asyncSystem.felderaMutationDispatches == 0,
        state.asyncSystem.felderaWorkers == 0,
        state.asyncSystem.implicitTransactionCleaned,
        safety,
      }))

  run cancellationAfterAcquireWaitsForWorkerLedgerAndUnlockTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitBorrowedAsyncEngine)
      .then(beginAsyncMutation)
      .then(acquireAsyncMutationLock)
      .then(requestAsyncCancellationAfterAcquire)
      .then(dispatchAsyncFelderaMutation)
      .then(check(and {
        state.asyncSystem.felderaWorkers == 1,
        state.asyncSystem.cancellationRequested,
        not(state.asyncSystem.cancellationSurfaced),
        state.asyncSystem.advisoryLockHeld,
        safety,
      }))
      .then(completeAsyncFelderaMutation)
      .then(completeAsyncPostVerification)
      .then(finalizeAsyncLedger)
      .then(check(and {
        state.asyncSystem.ledgerFinalized,
        not(state.asyncSystem.cancellationSurfaced),
        state.asyncSystem.advisoryLockHeld,
        state.asyncSystem.implicitTransactionOpen,
        safety,
      }))
      .then(cleanupAsyncMutation)
      .then(check(and {
        state.asyncSystem.phase
          == AsyncCancellationSurfaced,
        state.asyncSystem.cancellationSurfaced,
        state.asyncSystem.felderaWorkerCompleted,
        state.asyncSystem.postVerificationCompleted,
        state.asyncSystem.ledgerFinalized,
        state.asyncSystem.unlockCompleted,
        not(state.asyncSystem.advisoryLockHeld),
        not(state.asyncSystem.implicitTransactionOpen),
        state.asyncSystem.felderaWorkers == 0,
        safety,
      }))

  run uncertainAsyncMutationReconcilesWithoutSecondDispatchTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(admitOwnedAsyncEngine)
      .then(beginAsyncMutation)
      .then(acquireAsyncMutationLock)
      .then(dispatchAsyncFelderaMutation)
      .then(requestAsyncCancellationAfterAcquire)
      .then(completeAsyncFelderaMutationUncertain)
      .then(completeAsyncPostVerification)
      .then(finalizeAsyncLedger)
      .then(cleanupAsyncMutation)
      .then(reconcileUncertainAsyncMutation)
      .then(check(and {
        state.asyncSystem.externalMutationUncertain,
        state.asyncSystem.reconciliationCompleted,
        state.asyncSystem.felderaMutationDispatches == 1,
        state.asyncSystem.nativeAsyncDbAwaited,
        not(state.asyncSystem.advisoryLockHeld),
        state.asyncSystem.cancellationSurfaced,
        safety,
      }))
      .then(closeOwnedAsyncEngine)
      .then(check(and {
        state.asyncSystem.connectableOwnership
          == OwnedAsyncEngine,
        state.asyncSystem.connectableClosedByWrapper,
        safety,
      }))

  run serviceDrainTimeoutStaysDrainingAndRejectsNewWorkTest =
    init
      .then(admitAsyncServiceUnary)
      .then(admitAsyncServiceSubscription)
      .then(reachAsyncSubscriptionProbe)
      .then(beginAsyncServiceDrain)
      .then(rejectNewAsyncServiceAdmission)
      .then(timeoutAsyncServiceDrain)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceDraining,
        state.asyncSystem.newAdmissionRejected,
        state.asyncSystem.subscriptionStopSignalled,
        state.asyncSystem.drainTimedOut,
        state.asyncSystem.unaryActive == 1,
        state.asyncSystem.subscriptionsActive == 1,
        safety,
      }))
      .then(completeAsyncServiceUnary)
      .then(stopAsyncSubscriptionAtBoundary)
      .then(beginAsyncServiceClose)
      .then(finishAsyncServiceClose)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        state.asyncSystem.unaryActive == 0,
        state.asyncSystem.subscriptionsActive == 0,
        not(state.asyncSystem.subscriptionWorkerActive),
        safety,
      }))

  run consumerOwnedSuspendedYieldDelaysServiceCloseTest =
    init
      .then(admitAsyncServiceSubscription)
      .then(reachAsyncSubscriptionYield)
      .then(suspendAsyncConsumerAtYield)
      .then(beginAsyncServiceClose)
      .then(timeoutAsyncServiceDrain)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceDraining,
        state.asyncSystem.subscriptionBoundary
          == SubscriptionConsumerSuspendedYield,
        state.asyncSystem.subscriptionsActive == 1,
        state.asyncSystem.subscriptionWorkerActive,
        state.asyncSystem.drainTimedOut,
        safety,
      }))
      .then(resumeAsyncConsumerFromYield)
      .then(stopAsyncSubscriptionAtBoundary)
      .then(finishAsyncServiceClose)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        state.asyncSystem.subscriptionsActive == 0,
        safety,
      }))

  run serviceStopSignalIsObservedAtPermitBoundaryTest =
    init
      .then(admitAsyncServiceSubscription)
      .then(beginAsyncServiceClose)
      .then(stopAsyncSubscriptionAtBoundary)
      .then(finishAsyncServiceClose)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        state.asyncSystem.subscriptionStopSignalled,
        state.asyncSystem.subscriptionsActive == 0,
        not(state.asyncSystem.subscriptionWorkerActive),
        safety,
      }))

  run serviceStopSignalIsObservedAfterBlockingNextTest =
    init
      .then(admitAsyncServiceSubscription)
      .then(reachAsyncSubscriptionPostNext)
      .then(beginAsyncServiceClose)
      .then(stopAsyncSubscriptionAtBoundary)
      .then(finishAsyncServiceClose)
      .then(check(and {
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        state.asyncSystem.subscriptionStopSignalled,
        state.asyncSystem.subscriptionsActive == 0,
        not(state.asyncSystem.subscriptionWorkerActive),
        safety,
      }))

  run fastApiAwaitsAsyncProviderAndPreservesPrimaryLifespanErrorTest =
    init
      .then(selectAsyncApi)
      .then(supplyApplicationOwnedExecutionPool)
      .then(awaitFastApiAsyncProvider)
      .then(enterFastApiLifespan)
      .then(raiseFastApiLifespanBodyError)
      .then(beginFastApiLifespanShutdown)
      .then(finishAsyncServiceClose)
      .then(raiseFastApiServiceCloseError)
      .then(finishFastApiLifespan)
      .then(check(and {
        state.asyncSystem.fastApiAsyncProviderAwaited,
        not(state.asyncSystem.fastApiProviderWorkerUsed),
        state.asyncSystem.lifespanPhase == LifespanExited,
        state.asyncSystem.lifespanPrimaryError,
        state.asyncSystem.lifespanCloseError,
        state.asyncSystem.lifespanPrimaryErrorPreserved,
        state.asyncSystem.serviceLifecycle == ServiceClosed,
        safety,
      }))

  run customOwnershipTableIsForwardedToInspectionReaderTest =
    init
      .then(configureCustomOwnershipTable(2))
      .then(check(and {
        state.ledgerOwnershipTableId == 2,
        state.inspectionReaderOwnershipTableId == 2,
        state.inspectionReaderOwnershipTableId
          == state.ledgerOwnershipTableId,
        safety,
      }))

  run exclusiveControlRequiresInFenceRuntimeRevalidationTest =
    init
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        state.controlLiveValidationRevision == -1,
        not(controlApplyAdmissible(state)),
        safety,
      }))
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(check(and {
        state.controlLiveValidationRevision
          == state.controlObservationRevision,
        controlApplyAdmissible(state),
        safety,
      }))

  run postgresPhysicalIdentityDriftBlocksFencedMutationTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(observePostgresPhysicalIdentityDrift(CUSTOMERS))
      .then(acquireExclusiveMutationLease)
      .then(acknowledgeControlDecommissionDestruction)
      .then(check(and {
        not(postgresObservedIdentityMatchesManifest(state)),
        not(controlLiveRevalidationAdmissible(state)),
        state.controlLiveValidationRevision == -1,
        not(controlApplyAdmissible(state)),
        not(resetForResnapshotAdmissible(state)),
        not(controlStartAdmissible(state)),
        not(controlDecommissionAdmissible(state)),
        state.controlBackendIdentity == ControlBackendPrior,
        not(state.pipelineNameTombstoned),
        state.physicalOwner.get(0)
          == PhysicalOwnedByCurrent,
        safety,
      }))

  run postgresPhysicalIdentityDriftBlocksFencedResumeTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(requestControlStartPaused)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(releaseExclusiveMutationLease)
      .then(observePostgresPhysicalIdentityDrift(ORDERS))
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        state.controlBackendPaused,
        not(state.controlBackendRunning),
        not(postgresObservedIdentityMatchesManifest(state)),
        not(controlLiveRevalidationAdmissible(state)),
        not(controlResumeAdmissible(state)),
        state.controlLiveValidationRevision == -1,
        safety,
      }))

  run uncertainPausedStartRetryReconcilesWithoutCleanStateTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(requestControlStartPaused)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(loseControlStartResponseAfterApplied)
      .then(check(and {
        state.controlBackendPaused,
        not(state.controlBackendRunning),
        state.controlStartResponseUncertain,
        not(physicalIdsClean(
          state,
          state.controlPriorPhysicalIds
        )),
        safety,
      }))
      .then(acknowledgeControlStartResnapshot)
      .then(retryExactTargetControlStart)
      .then(check(and {
        state.controlBackendPaused,
        state.controlStartRetryRecovered,
        not(state.controlStartResponseUncertain),
        safety,
      }))

  run keyedDeploymentIdentityFailsClosedOnRotationTest =
    init
      .then(check(and {
        deploymentIdentitiesAdmissible(state),
        not(state.rawCompilerHashPersisted),
        safety,
      }))
      .then(rotateDeploymentIdentityKeyWithoutMigration)
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        not(deploymentIdentitiesAdmissible(state)),
        not(controlApplyAdmissible(state)),
        state.controlDurableGeneration == 0,
        state.controlBackendIdentity == ControlBackendMissing,
        safety,
      }))
      .then(releaseExclusiveMutationLease)
      .then(restoreDeploymentIdentityKey)
      .then(check(and {
        deploymentIdentitiesAdmissible(state),
        safety,
      }))

  run globalPhysicalOwnershipConflictFailsBeforeApplyTest =
    init
      .then(claimPhysicalIdForForeignPipeline(0))
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        not(targetOwnershipAvailable(state)),
        not(controlApplyAdmissible(state)),
        state.physicalOwner.get(0)
          == PhysicalOwnedByForeign,
        state.controlBackendIdentity == ControlBackendMissing,
        state.controlDurableGeneration == 0,
        safety,
      }))

  run firstCreateUncertainRetryCausallyReassertsBeforeCommitTest =
    init
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(deployControlTargetBackend)
      .then(check(and {
        state.controlBackendIdentity == ControlBackendTarget,
        state.controlDurableGeneration == 0,
        not(state.pendingTargetBackendObservedBeforeReassert),
        state.controlDeployResponseCausal,
        state.controlDesiredBodyCausallyReasserted,
        state.controlBackendPipelineUuid == 1,
        state.controlBackendCoreVersion == 1,
        safety,
      }))
      // A controller crash releases the session lease but leaves the exact
      // stopped target backend.
      .then(releaseExclusiveMutationLease)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(deployControlTargetBackend)
      .then(check(and {
        state.pendingTargetBackendObservedBeforeReassert,
        state.controlDeployResponseCausal,
        state.controlDesiredBodyCausallyReasserted,
        state.controlCausalPipelineUuid == 1,
        state.controlCausalCoreVersion == 2,
        state.controlDurableGeneration == 0,
        safety,
      }))
      .then(commitControlLedgerAndOwnership)
      .then(check(and {
        state.controlDurableGeneration == 1,
        state.controlDurableManifestIdentity == 1,
        state.controlBackendIdentity == ControlBackendPrior,
        state.controlDurableBackendIdentityTrusted,
        state.controlDurableBackendPipelineUuid == 1,
        state.controlDurableBackendCoreVersion == 2,
        state.physicalOwner.get(0)
          == PhysicalOwnedByCurrent,
        state.pendingTargetBackendObservedBeforeReassert,
        not(state.controlDeployResponseCausal),
        safety,
      }))

  run controlUuidAndCoreVersionBlockDeleteRecreateAbaTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(check(and {
        controlBackendIdentityMatchesDurable(state),
        state.controlDurableBackendIdentityTrusted,
        safety,
      }))
      .then(deleteRecreateControlBackendWithSameContentAndTags)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(1))
      .then(check(and {
        state.controlBackendExecutableContentIdentity
          == state.controlPriorProgramIdentity,
        not(controlBackendIdentityMatchesDurable(state)),
        not(state.lastPreparedReadAdmitted),
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlResetDestruction)
      .then(acknowledgeControlStartResnapshot)
      .then(acknowledgeControlDecommissionDestruction)
      .then(check(and {
        not(resetForResnapshotAdmissible(state)),
        not(controlApplyAdmissible(state)),
        not(controlStartAdmissible(state)),
        not(controlResumeAdmissible(state)),
        not(controlDecommissionAdmissible(state)),
        safety,
      }))

  run controlCoreVersionBlocksMutateRestorePostDataAbaTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(bufferPreparedDataCallbackResult(1))
      .then(mutateRestoreControlBackendWithSameContentAndTags)
      .then(postVerifyPreparedDataCallback)
      .then(check(and {
        state.controlBackendPipelineUuid
          == state.controlDurableBackendPipelineUuid,
        state.controlBackendCoreVersion
          != state.controlDurableBackendCoreVersion,
        state.preparedDataCallbackResultDiscarded,
        not(state.preparedDataCallbackResultDelivered),
        safety,
      }))

  run controlUuidBlocksDeleteRecreateSubscriptionAbaTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(beginSubscriptionHttpRead(1))
      .then(completeSubscriptionHttpRead)
      .then(deleteRecreateControlBackendWithSameContentAndTags)
      .then(acquireSharedReadLease)
      .then(postProbeSubscriptionHttpRead)
      .then(check(and {
        state.subscriptionReadBatchDiscarded,
        not(state.subscriptionReadBatchDelivered),
        not(controlBackendIdentityMatchesDurable(state)),
        safety,
      }))

  run legacyControlLedgerWithoutUuidVersionFailsClosedTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(observeLegacyControlLedgerWithoutBackendIdentity)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(1))
      .then(check(and {
        not(state.controlDurableBackendIdentityTrusted),
        state.controlDurableBackendPipelineUuid == 0,
        state.controlDurableBackendCoreVersion == 0,
        not(state.lastPreparedReadAdmitted),
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlResetDestruction)
      .then(acknowledgeControlStartResnapshot)
      .then(acknowledgeControlDecommissionDestruction)
      .then(check(and {
        not(resetForResnapshotAdmissible(state)),
        not(controlApplyAdmissible(state)),
        not(controlStartAdmissible(state)),
        not(controlResumeAdmissible(state)),
        not(controlDecommissionAdmissible(state)),
        safety,
      }))

  run forcedStopAcknowledgementWithoutResetIsForbiddenTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(startThenForceStopControlGenerationOne)
      .then(configureCurrentGenerationControlReset)
      .then(acknowledgeControlStartResnapshot)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(check(and {
        state.controlStartAcknowledged,
        not(physicalIdsClean(
          state,
          state.controlPriorPhysicalIds
        )),
        not(controlStartAdmissible(state)),
        not(state.resnapshotTokenPresent),
        safety,
      }))
      .then(acknowledgeControlResetDestruction)
      .then(finishVerifiedControlReset)
      .then(check(and {
        physicalIdsClean(
          state,
          state.controlPriorPhysicalIds
        ),
        resnapshotTokenMatchesTarget(state),
        controlStartAdmissible(state),
        safety,
      }))

  run staleResnapshotTokenCannotAuthorizeApplyTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(configureNextSameIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(check(and {
        resnapshotTokenMatchesTransition(state),
        state.tokenTargetProgramIdentity
          == state.controlTargetProgramIdentity,
        controlApplyAdmissible(state),
        safety,
      }))
      .then(changeTargetIdentityAfterToken)
      .then(check(and {
        state.resnapshotTokenPresent,
        state.tokenTargetProgramIdentity
          != state.controlTargetProgramIdentity,
        not(resnapshotTokenMatchesTransition(state)),
        not(controlApplyAdmissible(state)),
        state.controlBackendIdentity == ControlBackendPrior,
        state.controlDurableGeneration == 1,
        safety,
      }))

  run resnapshotTokenHmacRejectsBindingAndPriorProgramTamperingTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(configureNextSameIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(check(and {
        resnapshotTokenWellFormed(state),
        state.resnapshotTokenAuthenticationValid,
        state.tokenPriorProgramRevalidated,
        state.tokenPriorCompiledProgramIdentity
          == state.tokenPriorProgramIdentity,
        safety,
      }))
      .then(tamperResnapshotTokenTargetBinding)
      .then(check(and {
        state.resnapshotTokenPresent,
        not(state.resnapshotTokenAuthenticationValid),
        not(resnapshotTokenWellFormed(state)),
        not(controlApplyAdmissible(state)),
        safety,
      }))
      // Repeating the verified reset remints a fresh authenticated token.
      .then(finishVerifiedControlReset)
      .then(tamperResnapshotTokenPriorCompiledProgram)
      .then(check(and {
        state.resnapshotTokenPresent,
        not(state.resnapshotTokenAuthenticationValid),
        not(state.tokenPriorProgramRevalidated),
        state.tokenPriorCompiledProgramIdentity
          != state.tokenPriorProgramIdentity,
        not(resnapshotTokenWellFormed(state)),
        not(controlApplyAdmissible(state)),
        state.controlBackendIdentity == ControlBackendPrior,
        safety,
      }))

  run partialSlotDropAndTransitionCrashRetryAreRecoverableTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(startThenForceStopControlGenerationOne)
      .then(configureNextSameIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(failResetAfterNontransactionalSlotDrop)
      .then(check(and {
        state.resetMayBePartial,
        not(state.connectorSlotsPresent.get(0)),
        state.connectorRowsPresent.get(0),
        not(state.resnapshotTokenPresent),
        safety,
      }))
      .then(finishVerifiedControlReset)
      .then(deployControlTargetBackend)
      .then(loseProcessLocalResnapshotToken)
      .then(releaseExclusiveMutationLease)
      // The durable ledger is still prior. Exact stopped target is admissible
      // for a repeated reset that remints process-local authority.
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(deployControlTargetBackend)
      .then(check(and {
        state.pendingTargetBackendObservedBeforeReassert,
        state.controlDesiredBodyCausallyReasserted,
        state.controlDeployResponseCausal,
        state.controlCausalPipelineUuid
          == state.controlBackendPipelineUuid,
        resnapshotTokenMatchesTransition(state),
        state.controlDurableGeneration == 1,
        safety,
      }))
      .then(commitControlLedgerAndOwnership)
      .then(check(and {
        state.controlDurableGeneration == 2,
        state.controlBackendIdentity == ControlBackendPrior,
        state.controlDurableBackendIdentityTrusted,
        state.controlDurableBackendPipelineUuid
          == state.controlBackendPipelineUuid,
        state.controlDurableBackendCoreVersion
          == state.controlBackendCoreVersion,
        state.physicalOwner.get(0)
          == PhysicalOwnedByCurrent,
        safety,
      }))

  run sharedReadsExcludeMutationAndFenceOldGenerationTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireSharedReadLease)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(1))
      .then(check(and {
        state.sharedReadLeases == 2,
        state.lastPreparedReadAdmitted,
        state.lastPreparedReadUsedLockSession,
        not(state.exclusiveMutationLease),
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(releaseSharedReadLease)
      .then(configureNextSameIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(deployControlTargetBackend)
      .then(commitControlLedgerAndOwnership)
      .then(check(and {
        state.exclusiveMutationLease,
        state.sharedReadLeases == 0,
        not(preparedReadAdmissible(state, 1)),
        safety,
      }))
      .then(releaseExclusiveMutationLease)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(1))
      .then(check(and {
        not(state.lastPreparedReadAdmitted),
        not(state.lastPreparedReadUsedLockSession),
        not(preparedReadAdmissible(state, 1)),
        preparedReadAdmissible(state, 2),
        safety,
      }))
      .then(attemptPreparedRead(2))
      .then(check(and {
        state.lastPreparedReadAdmitted,
        state.lastPreparedReadUsedLockSession,
        state.lastPreparedReadGeneration == 2,
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(configureDistinctLockAndLedgerConnectables)
      .then(acquireSharedReadLease)
      .then(attemptPreparedRead(2))
      .then(check(and {
        state.lastPreparedReadAdmitted,
        not(state.sharedLockLedgerSameConnectable),
        not(state.lastPreparedReadUsedLockSession),
        safety,
      }))

  run subscriptionNetworkReadReleasesLeaseAndDeliversAfterExactPostProbeTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(beginSubscriptionHttpRead(1))
      .then(check(and {
        state.subscriptionReadInFlight,
        state.subscriptionReadPreProbeExact,
        state.sharedReadLeases == 0,
        not(state.subscriptionReadOwnsSharedLease),
        felderaHttpTimeoutsAdmissible(state),
        safety,
      }))
      .then(completeSubscriptionHttpRead)
      .then(acquireSharedReadLease)
      .then(postProbeSubscriptionHttpRead)
      .then(check(and {
        state.subscriptionReadPostProbeExact,
        state.subscriptionReadBatchDelivered,
        not(state.subscriptionReadBatchDiscarded),
        state.subscriptionReadExpectedGeneration == 1,
        safety,
      }))
      .then(releaseSharedReadLease)

  run preparedDataPostProbeAcceptsPausedServingStateTest =
    init
      .then(startControlGenerationOnePaused)
      .then(acquireSharedReadLease)
      .then(bufferPreparedDataCallbackResult(1))
      .then(postVerifyPreparedDataCallback)
      .then(check(and {
        state.controlBackendPaused,
        not(state.controlBackendRunning),
        state.preparedDataCallbackPostProbeExact,
        state.preparedDataCallbackResultDelivered,
        not(state.preparedDataCallbackResultDiscarded),
        safety,
      }))
      .then(releaseSharedReadLease)

  run preparedDataPostProbeDiscardsAfterOutOfBandStopTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(bufferPreparedDataCallbackResult(1))
      // This is an out-of-band backend stop, not a controller mutation: the
      // shared lease is still held and the post callback must detect it.
      .then(forceStopControlBackend)
      .then(postVerifyPreparedDataCallback)
      .then(check(and {
        not(state.controlBackendRunning),
        not(state.controlBackendPaused),
        not(state.preparedDataCallbackPostProbeExact),
        not(state.preparedDataCallbackResultDelivered),
        state.preparedDataCallbackResultDiscarded,
        safety,
      }))
      .then(releaseSharedReadLease)

  run mutationMayProceedDuringBlockedReadAndStaleBatchIsDiscardedTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(beginSubscriptionHttpRead(1))
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(forceStopControlBackend)
      .then(check(and {
        state.subscriptionReadInFlight,
        state.exclusiveMutationLease,
        not(state.controlBackendRunning),
        state.sharedReadLeases == 0,
        safety,
      }))
      .then(releaseExclusiveMutationLease)
      .then(completeSubscriptionHttpRead)
      .then(acquireSharedReadLease)
      .then(postProbeSubscriptionHttpRead)
      .then(check(and {
        not(state.subscriptionReadPostProbeExact),
        not(state.subscriptionReadBatchDelivered),
        state.subscriptionReadBatchDiscarded,
        safety,
      }))
      .then(releaseSharedReadLease)

  run tagStableExecutableDriftFailsPostDataProbeTest =
    init
      .then(startControlGenerationOneRunning)
      .then(acquireSharedReadLease)
      .then(beginSubscriptionHttpRead(1))
      .then(driftControlExecutableContentWithoutChangingIdentity)
      .then(completeSubscriptionHttpRead)
      .then(acquireSharedReadLease)
      .then(postProbeSubscriptionHttpRead)
      .then(check(and {
        state.controlBackendIdentity == ControlBackendPrior,
        state.controlBackendExecutableContentIdentity
          != state.controlPriorProgramIdentity,
        not(preparedReadAdmissible(state, 1)),
        state.subscriptionReadBatchDiscarded,
        not(state.subscriptionReadBatchDelivered),
        safety,
      }))
      .then(releaseSharedReadLease)

  run finitePositiveSdkTransportTimeoutsAreMandatoryTest =
    init
      .then(startControlGenerationOneRunning)
      .then(configureInvalidHttpReadTimeout)
      .then(acquireSharedReadLease)
      .then(check(and {
        not(felderaHttpTimeoutsAdmissible(state)),
        not(preparedSubscriptionReadAdmissible(state, 1)),
        state.lastError == HttpTimeoutInvalid,
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(restoreFinitePositiveHttpTimeouts)
      .then(configureInvalidHttpConnectTimeout)
      .then(acquireSharedReadLease)
      .then(check(and {
        not(felderaHttpTimeoutsAdmissible(state)),
        not(preparedSubscriptionReadAdmissible(state, 1)),
        safety,
      }))
      .then(releaseSharedReadLease)
      .then(restoreFinitePositiveHttpTimeouts)
      .then(check(and {
        felderaHttpTimeoutsAdmissible(state),
        safety,
      }))

  run changedTargetMustAlreadyBeCleanThenOwnershipMovesTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(configureNextChangedIdentityControlTarget)
      .then(makeTargetConnectorStateDirty(1))
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(check(and {
        not(resetForResnapshotAdmissible(state)),
        not(controlApplyAdmissible(state)),
        state.controlPriorPhysicalIds == Set(0),
        state.controlTargetPhysicalIds == Set(1),
        safety,
      }))

  run identityChangingTransitionClaimsNewAndReleasesOldTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(configureNextChangedIdentityControlTarget)
      .then(acknowledgeControlResetDestruction)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(finishVerifiedControlReset)
      .then(check(and {
        state.tokenPriorPhysicalIds == Set(0),
        state.tokenTargetPhysicalIds == Set(1),
        state.tokenTargetProgramIdentity
          == state.controlTargetProgramIdentity,
        resnapshotTokenMatchesTransition(state),
        safety,
      }))
      .then(deployControlTargetBackend)
      .then(commitControlLedgerAndOwnership)
      .then(check(and {
        state.controlDurableGeneration == 2,
        state.physicalOwner.get(0) == PhysicalUnowned,
        state.physicalOwner.get(1)
          == PhysicalOwnedByCurrent,
        state.controlPriorPhysicalIds == Set(1),
        safety,
      }))
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(check(and {
        state.controlBackendRunning,
        state.connectorRowsPresent.get(1),
        state.connectorSlotsPresent.get(1),
        safety,
      }))
      .then(loseControlStartResponseAfterApplied)
      .then(check(and {
        state.controlStartResponseUncertain,
        resnapshotTokenMatchesTarget(state),
        not(physicalIdsClean(
          state,
          state.controlPriorPhysicalIds
        )),
        safety,
      }))
      .then(acknowledgeControlStartResnapshot)
      .then(retryExactTargetControlStart)
      .then(check(and {
        state.controlBackendRunning,
        state.controlStartRetryRecovered,
        not(state.controlStartResponseUncertain),
        safety,
      }))

  run decommissionRetryReleasesIdsAndTombstoneBlocksRecreateTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(deleteBackendBeforeTombstoneCommit)
      .then(check(and {
        state.controlBackendIdentity == ControlBackendMissing,
        not(state.pipelineNameTombstoned),
        state.physicalOwner.get(0)
          == PhysicalOwnedByCurrent,
        not(state.decommissionDestructiveAcknowledged),
        not(controlDecommissionAdmissible(state)),
        safety,
      }))
      .then(acknowledgeControlDecommissionDestruction)
      .then(check(and {
        controlDecommissionAdmissible(state),
        safety,
      }))
      .then(decommissionControlPipeline)
      .then(check(and {
        state.pipelineNameTombstoned,
        state.controlDurableGeneration == 1,
        state.controlDurableManifestIdentity == 1,
        state.controlPriorPhysicalIds == Set(),
        state.physicalOwner.get(0) == PhysicalUnowned,
        state.controlBackendIdentity == ControlBackendMissing,
        not(controlApplyAdmissible(state)),
        not(preparedReadAdmissible(state, 1)),
        safety,
      }))

  run uncertainCommittedDecommissionRetryRecognizesExactTombstoneTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlDecommissionDestruction)
      .then(decommissionControlPipeline)
      .then(loseCommittedDecommissionResult)
      .then(check(and {
        state.decommissionCommitOutcomeUncertain,
        state.pipelineNameTombstoned,
        state.controlDurableGeneration == 1,
        state.controlDurableManifestIdentity == 1,
        state.controlPriorProgramIdentity == 1,
        state.controlPriorPhysicalIds == Set(),
        state.controlBackendIdentity == ControlBackendMissing,
        state.physicalOwner.get(0) == PhysicalUnowned,
        safety,
      }))
      .then(acknowledgeControlDecommissionDestruction)
      .then(retryCommittedDecommissionTombstone)
      .then(check(and {
        not(state.decommissionCommitOutcomeUncertain),
        state.decommissionRetryObservedCommittedTombstone,
        state.pipelineNameTombstoned,
        not(controlApplyAdmissible(state)),
        not(preparedReadAdmissible(state, 1)),
        safety,
      }))

  run validationIsNonMutatingAndIdentityBoundTest =
    init
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
        state.validatedRuntimeIdentity == QUALIFIED_RUNTIME,
        state.runtimeQualificationReason
          == QualificationQualified,
        state.validatedRuntimeIdentity
          == state.runtimeIdentity,
        state.validatedSchemaVersion
          == state.sourceSchemaVersion,
        state.validatedGeneration == 1,
        state.validatedManifestIdentity == 1,
        state.runtimeIdentity.version == 325,
        state.runtimeIdentity.revision == 80,
        state.runtimeIdentity.buildId == 325001,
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

  run planAndInspectionAreMutationFreeAndAdvisoryTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.planCompleted,
        state.planMutationFree,
        not(state.planExecutedSetupDdl),
        state.planObservedRevision == 0,
        state.inspectionCompleted,
        state.inspectionMutationFree,
        not(state.inspectionAuthoritative),
        state.inspectionDisposition == InspectionApply,
        state.inspectionReason == InspectionApplyAbsent,
        state.inspectionObservedRevision == 0,
        state.status == NotFound,
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        not(state.ledgerLockHeld),
        state.pg == EMPTY_DATABASE,
        state.engine == EMPTY_DATABASE,
        state.sourceQueues == EMPTY_SOURCE_QUEUES,
        safety,
      }))

  run planPrepareAndStartResnapshotAcknowledgementsAreIndependentTest =
    init
      .then(configureDeploymentGeneration(2, 2))
      .then(planNativePostgresPipeline)
      .then(check(and {
        state.generationResnapshotRequired,
        not(state.generationResnapshotAcknowledged),
        state.planCompleted,
        state.planResnapshotBlocked,
        state.planMutationFree,
        not(state.planExecutedSetupDdl),
        state.lastError
          == ResnapshotAcknowledgementRequired,
        not(state.deployed),
        not(state.deploymentEnabled),
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(acknowledgeGenerationResnapshot)
      .then(planNativePostgresPipeline)
      .then(check(and {
        state.generationResnapshotRequired,
        state.generationResnapshotAcknowledged,
        state.planCompleted,
        not(state.planResnapshotBlocked),
        state.lastError == NoError,
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(admitVerifiedNativeCdc)
      .then(compileDeploy)
      .then(finishProvisioning)
      .then(finishInitialization)
      .then(beginTableSnapshot(CUSTOMERS))
      .then(finishTableSnapshot(CUSTOMERS))
      .then(beginTableSnapshot(ORDERS))
      .then(finishTableSnapshot(ORDERS))
      .then(stopRuntime)
      .then(finishStopping)
      .then(check(and {
        state.status == Stopped,
        state.initialized,
        state.generationResnapshotAcknowledged,
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(acknowledgeStartResnapshot)
      .then(startPaused)
      .then(check(and {
        state.status == Paused,
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(resumeRuntime)
      .then(stopRuntime)
      .then(finishStopping)
      .then(check(and {
        state.status == Stopped,
        not(state.startResnapshotAcknowledged),
        safety,
      }))
      .then(acknowledgeStartResnapshot)
      .then(startRuntime)
      .then(check(and {
        state.status == Running,
        not(state.startResnapshotAcknowledged),
        safety,
      }))

  run blockedInspectionRetainsStableReasonTest =
    init
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionBlocked,
        state.inspectionReason == InspectionRuntimeBlocked,
        not(state.inspectionAuthoritative),
        not(state.deployed),
        safety,
      }))

  run postgresPhysicalIdentityDriftInspectsAsBlockedTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(observePostgresPhysicalIdentityDrift(CUSTOMERS))
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(
        state.inspectionDisposition == InspectionBlocked
      ))
      .then(check(
        state.inspectionReason == InspectionPreflightBlocked
      ))
      .then(check(
        inspectionOwnershipInternallyConsistent(state)
      ))
      .then(check(state.inspectionMutationFree))
      .then(check(not(state.inspectionAuthoritative)))
      .then(check(safety))

  run exactDeploymentInspectsAsNoopTest =
    init
      .then(bootstrapBothTables)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionNoop,
        state.inspectionReason
          == InspectionExactDeployment,
        state.ledgerGeneration == 1,
        state.ledgerPostgresPhysicalIds == List(0),
        inspectionOwnershipExact(state),
        state.deployedProgramIdentity == 1,
        safety,
      }))

  run tagStableLiveExecutableDriftBlocksReuseAndInspectsAsDriftTest =
    init
      .then(bootstrapBothTables)
      .then(driftDeployedExecutableContentWithoutChangingTags)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedProgramIdentity
          == state.desiredProgramIdentity,
        state.deployedExecutableContentIdentity
          != state.desiredProgramIdentity,
        state.deployedExecutableObservationAtomic,
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        safety,
      }))
      .then(rejectIdempotentBackendDrift)
      .then(check(and {
        state.lastError == ControllerDrift,
        state.deployed,
        safety,
      }))

  run pinnedRuntimeConfigRequiresExplicitFullRootAndExactEqualityTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(check(and {
        pinnedRuntimeConfigurationExact(state),
        state.runtimeConfigDerivedLocally,
        state.runtimeConfigSubmittedExplicitly,
        state.submittedNormalizedRuntimeConfigIdentity
          == PINNED_NORMALIZED_RUNTIME_CONFIG,
        safety,
      }))
      .then(omitExplicitPinnedRuntimeConfiguration)
      .then(validateProgram)
      .then(check(and {
        not(pinnedRuntimeConfigurationExact(state)),
        state.programValidation
          == ValidationBlockedDeploymentContract,
        not(validationCanPass(state)),
        not(deploymentIdentitiesAdmissible(state)),
        safety,
      }))
      .then(restoreExplicitPinnedRuntimeConfiguration)
      .then(validateProgram)
      .then(compileDeploy)
      .then(driftDeployedNormalizedRuntimeConfigRoot)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedExecutableContentIdentity
          == state.desiredProgramIdentity,
        state.deployedNormalizedRuntimeConfigIdentity
          != state.desiredNormalizedRuntimeConfigIdentity,
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        safety,
      }))

  run backendUuidBlocksDeleteRecreateAbaDespiteExactContentTest =
    init
      .then(bootstrapBothTables)
      .then(deleteRecreateDeployedBackendWithSameContentAndTags)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedExecutableContentIdentity
          == state.desiredProgramIdentity,
        deployedRuntimeConfigurationExact(state),
        state.deployedBackendPipelineUuid
          != state.ledgerBackendPipelineUuid,
        not(deployedBackendIdentityMatchesLedger(state)),
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        safety,
      }))

  run backendCoreVersionBlocksMutateRestoreAbaDespiteExactContentTest =
    init
      .then(bootstrapBothTables)
      .then(mutateRestoreDeployedBackendWithSameContentAndTags)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedBackendPipelineUuid
          == state.ledgerBackendPipelineUuid,
        state.deployedBackendCoreVersion
          != state.ledgerBackendCoreVersion,
        not(deployedBackendIdentityMatchesLedger(state)),
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        safety,
      }))

  run legacyLedgerWithoutUuidVersionCannotAuthorizeReuseTest =
    init
      .then(bootstrapBothTables)
      .then(observeLegacyLedgerWithoutBackendIdentity)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.ledgerGeneration == 1,
        not(state.ledgerBackendIdentityTrusted),
        state.ledgerBackendPipelineUuid == 0,
        state.ledgerBackendCoreVersion == 0,
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        safety,
      }))
      .then(rejectIdempotentBackendDrift)
      .then(check(and {
        state.lastError == ControllerDrift,
        state.deployed,
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(acknowledgeGenerationResnapshot)
      .then(validateProgram)
      .then(check(and {
        deploymentAdmitted(state),
        not(durableLedgerBackendIdentityAdmissible(state)),
        state.ledgerGeneration == 1,
        not(state.ledgerLockHeld),
        safety,
      }))

  run incompleteLiveExecutableObservationCannotAuthorizeBackendTest =
    init
      .then(bootstrapBothTables)
      .then(observeIncompleteDeployedExecutableContent)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.deployedProgramIdentity
          == state.desiredProgramIdentity,
        not(state.deployedExecutableObservationAtomic),
        not(backendUsableForIdempotentReuse(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        safety,
      }))

  run runtimeAndPlatformCompilerEnvironmentOverridesAreRejectedTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(observeRuntimeVersionEnvironmentOverride)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedRuntimeOverride,
        state.lastError == RuntimeOverrideRejected,
        not(validationCanPass(state)),
        not(state.deploymentEnabled),
        safety,
      }))
      .then(clearRuntimeCompilerEnvironmentOverrides)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        validationCanPass(state),
        safety,
      }))
      .then(observePlatformCompilerEnvironmentOverride)
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedRuntimeOverride,
        state.lastError == RuntimeOverrideRejected,
        not(validationCanPass(state)),
        safety,
      }))

  run orphanOwnershipInspectsAsCdcDriftTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(planNativePostgresPipeline)
      .then(observeOrphanInspectionOwnership)
      .then(inspectDeployment)
      .then(check(and {
        state.ledgerGeneration == 0,
        state.ledgerPostgresPhysicalIds == List(0),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason
          == InspectionCdcOwnershipDrift,
        safety,
      }))

  run missingOwnershipInspectsAsCdcDriftTest =
    init
      .then(bootstrapBothTables)
      .then(planNativePostgresPipeline)
      .then(observeMissingInspectionOwnership)
      .then(inspectDeployment)
      .then(check(and {
        state.ledgerGeneration == 1,
        state.ledgerPostgresPhysicalIds == List(),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason
          == InspectionCdcOwnershipDrift,
        safety,
      }))

  run wrongPhysicalOwnershipInspectsAsCdcDriftTest =
    init
      .then(bootstrapBothTables)
      .then(planNativePostgresPipeline)
      .then(observeWrongPhysicalInspectionOwnership)
      .then(inspectDeployment)
      .then(check(and {
        state.ledgerPostgresPhysicalIds == List(1),
        not(inspectionOwnershipExact(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason
          == InspectionCdcOwnershipDrift,
        safety,
      }))

  run mismatchedOwnershipIdentityInspectsAsCdcDriftTest =
    init
      .then(bootstrapBothTables)
      .then(planNativePostgresPipeline)
      .then(observeMismatchedInspectionOwnershipIdentity)
      .then(inspectDeployment)
      .then(check(and {
        not(state.ledgerOwnershipRowsConsistent),
        not(inspectionOwnershipInternallyConsistent(state)),
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason
          == InspectionCdcOwnershipDrift,
        safety,
      }))

  run untrackedBackendInspectsAsDriftTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(planNativePostgresPipeline)
      .then(beginLedgerAdmission)
      .then(applyBackendUnderLedgerLock)
      .then(failLedgerCommitAfterBackendSuccess)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionDrift,
        state.inspectionReason == InspectionBackendDrift,
        state.deployed,
        state.ledgerGeneration == 0,
        not(state.deploymentEnabled),
        safety,
      }))

  run lowerGenerationInspectsAsStaleTest =
    init
      .then(bootstrapBothTables)
      .then(markFailed)
      .then(configureDeploymentGeneration(2, 2))
      .then(acknowledgeGenerationResnapshot)
      .then(validateProgram)
      .then(compileDeploy)
      .then(finishProvisioning)
      .then(markFailed)
      .then(configureDeploymentGeneration(1, 1))
      .then(validateProgram)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionStale,
        state.inspectionReason
          == InspectionGenerationStale,
        state.desiredGeneration == 1,
        state.ledgerGeneration == 2,
        safety,
      }))

  run sameGenerationDifferentManifestInspectsAsConflictTest =
    init
      .then(bootstrapBothTables)
      .then(markFailed)
      .then(configureDeploymentGeneration(1, 2))
      .then(validateProgram)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(check(and {
        state.inspectionDisposition == InspectionConflict,
        state.inspectionReason
          == InspectionGenerationConflict,
        state.desiredGeneration == state.ledgerGeneration,
        state.desiredManifestIdentity
          != state.ledgerManifestIdentity,
        safety,
      }))

  run staleInspectionCannotBypassApplyRevalidationTest =
    init
      .then(admitVerifiedNativeCdc)
      .then(planNativePostgresPipeline)
      .then(inspectDeployment)
      .then(advanceInspectableState)
      .then(beginLedgerAdmission)
      .then(check(and {
        state.inspectionObservedRevision == 0,
        state.controlObservationRevision == 1,
        state.inspectionDisposition == InspectionApply,
        not(state.inspectionAuthoritative),
        state.ledgerLockHeld,
        state.preflightRevalidated,
        state.applyRevalidationObservedRevision == 1,
        state.applyRevalidationObservedRevision
          != state.inspectionObservedRevision,
        not(state.deployed),
        state.ledgerGeneration == 0,
        safety,
      }))
      .then(applyBackendUnderLedgerLock)
      .then(commitGenerationLedger)
      .then(check(and {
        state.deployed,
        state.deploymentEnabled,
        state.ledgerGeneration == 1,
        safety,
      }))

  // Readiness is a serving-state/control-plane signal, not a continuous source
  // freshness proof. V1 needs an explicit periodic inspection or an
  // independent freshness monitor to observe this out-of-band change.
  run preparedDataReadDoesNotContinuouslyDetectLiveSourceDriftTest =
    init
      .then(deployControlGenerationOneStopped)
      .then(acquireExclusiveMutationLease)
      .then(revalidateControlRuntimeUnderExclusiveLease)
      .then(acknowledgeControlStartResnapshot)
      .then(startControlBackend)
      .then(releaseExclusiveMutationLease)
      .then(advanceInspectableState)
      .then(acquireSharedReadLease)
      .then(check(and {
        state.controlBackendRunning,
        state.controlObservationRevision == 1,
        state.controlLiveValidationRevision == -1,
        not(state.preflightRevalidated),
        preparedReadAdmissible(state, 1),
        preparedDataReadAdmissible(state, 1),
        safety,
      }))

  run observerFailureCannotChangeOperationOutcomeTest =
    init
      .then(failObserverCallback)
      .then(check(and {
        state.observerFailureObserved,
        not(state.observerChangedOperationOutcome),
        state.status == NotFound,
        not(state.deployed),
        state.ledgerGeneration == 0,
        state.pg == EMPTY_DATABASE,
        state.engine == EMPTY_DATABASE,
        state.lastError == NoError,
        safety,
      }))

  run controllerCleanupFailureCannotMaskBodyErrorTest =
    init
      .then(raiseControllerBodyError)
      .then(failControllerLifecycleCleanup)
      .then(check(and {
        state.controllerBodyErrorActive,
        state.controllerCleanupErrorObserved,
        state.controllerPrimaryBodyErrorPreserved,
        state.controllerLifecycleErrorDetached,
        not(state.controllerDriverDetailExposed),
        safety,
      }))

  run uncertainAdvisoryProtocolInvalidatesSessionAndPreservesBodyTest =
    init
      .then(raiseControllerBodyError)
      .then(failControllerAdvisoryAcquireOrRelease)
      .then(check(and {
        state.controllerAdvisoryStateUncertain,
        state.controllerConnectionInvalidated,
        state.controllerPrimaryBodyErrorPreserved,
        state.controllerLifecycleErrorDetached,
        not(state.controllerDriverDetailExposed),
        safety,
      }))

  run knownTryLockContentionDoesNotInvalidateSessionTest =
    init
      .then(observeKnownControllerLockContention)
      .then(check(and {
        state.controllerKnownLockContention,
        not(state.controllerAdvisoryStateUncertain),
        not(state.controllerConnectionInvalidated),
        state.controllerLifecycleErrorDetached,
        not(state.controllerDriverDetailExposed),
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
        CDC_RUNTIME.version == ATOMIC_CDC_RUNTIME.version,
        CDC_RUNTIME.revision == ATOMIC_CDC_RUNTIME.revision,
        CDC_RUNTIME.platform == ATOMIC_CDC_RUNTIME.platform,
        CDC_RUNTIME.buildId != ATOMIC_CDC_RUNTIME.buildId,
        CDC_RUNTIME != ATOMIC_CDC_RUNTIME,
        runtimeIdentityOK(STOCK_RUNTIME),
        runtimeIdentityOK(CDC_RUNTIME),
        runtimeIdentityOK(ATOMIC_CDC_RUNTIME),
        runtimeIdentityOK(QUALIFIED_RUNTIME),
        runtimeIdentityOK(UNATTESTED_RUNTIME),
        ALPHA_QUALIFIED_RUNTIME_IDENTITIES.size() == 0,
        STOCK_RUNTIME_WITH_OBSERVED_DIGEST
          .in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        CDC_RUNTIME.in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        ATOMIC_CDC_RUNTIME.in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        not(QUALIFIED_RUNTIME
          .in(KNOWN_BROKEN_RUNTIME_IDENTITIES)),
        not(pinnedCapabilityObservationOK(
          STOCK_RUNTIME,
          CdcVerified
        )),
        pinnedCapabilityObservationOK(
          CDC_RUNTIME,
          CdcVerified
        ),
        pinnedCapabilityObservationOK(
          ATOMIC_CDC_RUNTIME,
          CdcVerified
        ),
        pinnedCapabilityObservationOK(
          QUALIFIED_RUNTIME,
          CdcVerified
        ),
        pinnedCapabilityObservationOK(
          UNATTESTED_RUNTIME,
          CdcVerified
        ),
        safety,
      }))

  run verifiedProbeCannotBypassEmptyAlphaQualificationRegistryTest =
    init
      .then(check(and {
        expectedRuntimeQualification(state)
          == QualificationUnknownRuntime,
        state.runtimeQualificationRegistry
          == AlphaEmptyQualificationRegistry,
        ALPHA_QUALIFIED_RUNTIME_IDENTITIES.size() == 0,
        safety,
      }))
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
        state.nativeCdcCapability == CdcVerified,
        state.runtimeQualificationReason
          == QualificationUnqualifiedRuntime,
        expectedRuntimeQualification(state)
          == QualificationUnqualifiedRuntime,
        state.programValidation
          == ValidationBlockedRuntimeQualification,
        state.lastError == RuntimeCapabilityMissing,
        not(runtimeQualificationAdmits(state)),
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        state.status == NotFound,
        safety,
      }))

  run knownBrokenRuntimeCannotBeQualifiedByVerifiedProbeTest =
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
        state.nativeCdcCapability == CdcVerified,
        state.observedRuntimeIdentity
          .in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        state.runtimeQualificationReason
          == QualificationKnownBroken,
        state.programValidation
          == ValidationBlockedRuntimeQualification,
        state.lastError == RuntimeCapabilityMissing,
        not(runtimeQualificationAdmits(state)),
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        state.status == NotFound,
        safety,
      }))

  run atomicCompletionRuntimeRemainsKnownBrokenTest =
    init
      .then(bindRuntimeIdentity(ATOMIC_CDC_RUNTIME))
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
        state.nativeCdcCapability == CdcVerified,
        state.observedRuntimeIdentity == ATOMIC_CDC_RUNTIME,
        ATOMIC_CDC_RUNTIME
          .in(KNOWN_BROKEN_RUNTIME_IDENTITIES),
        ALPHA_QUALIFIED_RUNTIME_IDENTITIES.size() == 0,
        state.runtimeQualificationReason
          == QualificationKnownBroken,
        expectedRuntimeQualification(state)
          == QualificationKnownBroken,
        state.programValidation
          == ValidationBlockedRuntimeQualification,
        state.lastError == RuntimeCapabilityMissing,
        not(runtimeQualificationAdmits(state)),
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        state.status == NotFound,
        safety,
      }))

  run unattestedRuntimeIdentityFailsAsUnknownTest =
    init
      .then(bindRuntimeIdentity(UNATTESTED_RUNTIME))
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
        state.nativeCdcCapability == CdcVerified,
        not(state.observedRuntimeIdentity.imageDigestPresent),
        state.runtimeQualificationReason
          == QualificationUnknownRuntime,
        state.programValidation
          == ValidationBlockedRuntimeQualification,
        state.lastError == RuntimeCapabilityMissing,
        not(runtimeQualificationAdmits(state)),
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.ledgerGeneration == 0,
        state.status == NotFound,
        safety,
      }))

  run omittedExpectedDigestAcceptsObservedDigestTest =
    init
      .then(bindRuntimeIdentity(STOCK_RUNTIME))
      .then(observeRuntimeIdentity(
        STOCK_RUNTIME_WITH_OBSERVED_DIGEST
      ))
      .then(check(and {
        state.runtimeIdentity == STOCK_RUNTIME,
        state.observedRuntimeIdentity
          == STOCK_RUNTIME_WITH_OBSERVED_DIGEST,
        not(state.runtimeIdentity.imageDigestPresent),
        state.observedRuntimeIdentity.imageDigestPresent,
        runtimeIdentityMatchesExpected(
          state.runtimeIdentity,
          state.observedRuntimeIdentity
        ),
        not(runtimeIdentityMatchesExpected(
          CDC_RUNTIME,
          STOCK_RUNTIME_WITH_OBSERVED_DIGEST
        )),
        not(runtimeIdentityMatchesExpected(
          {
            imageDigest: 324003,
            ...CDC_RUNTIME
          },
          CDC_RUNTIME
        )),
        safety,
      }))

  run suppliedExpectedDigestMustMatchObservationTest =
    init
      .then(bindRuntimeIdentity(
        CDC_RUNTIME_WRONG_DIGEST_EXPECTATION
      ))
      .then(observeRuntimeIdentity(CDC_RUNTIME))
      .then(recordNativeCdcCapability(CdcVerified))
      .then(validateProgram)
      .then(check(and {
        not(runtimeIdentityMatchesExpected(
          state.runtimeIdentity,
          state.observedRuntimeIdentity
        )),
        state.programValidation
          == ValidationBlockedRuntimeIdentity,
        state.runtimeQualificationReason
          == QualificationIdentityMismatch,
        state.lastError == RuntimeIdentityMismatch,
        not(state.deploymentEnabled),
        safety,
      }))

  run structuredExactSourceConnectorContractIsMandatoryTest =
    init
      .then(recordCompiledDeploymentContract(false, true))
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
        state.runtimeQualificationReason
          == QualificationProbeFailed,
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
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
        state.runtimeQualificationReason
          == QualificationProbeFailed,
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
        state.runtimeQualificationReason
          == QualificationProbeFailed,
        state.lastError == NativeCdcUnsupported,
        not(deploymentAdmitted(state)),
        not(state.deployed),
        not(state.deploymentEnabled),
        state.pg == EMPTY_DATABASE,
        safety,
      }))

  run strictPostgresPreflightFactsAreMandatoryTest =
    init
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
          == ValidationBlockedPostgresPhysicalIdentity,
        state.lastError
          == PostgresPhysicalIdentityMismatch,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(recordPostgresObservedIdentity(
        CUSTOMERS,
        POSTGRES_IDENTITY_A
      ))
      .then(recordPostgresObservedIdentity(
        ORDERS,
        POSTGRES_IDENTITY_A
      ))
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
          == ValidationBlockedTruncateGuard,
        state.lastError == TruncateGuardMissing,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(installTruncateGuard(CUSTOMERS))
      .then(installTruncateGuard(ORDERS))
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
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
        state.ledgerManifestIdentity == 1,
        state.ledgerRuntimeIdentity == QUALIFIED_RUNTIME,
        state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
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
      .then(selectFutureQualifiedRuntimeFixture)
      .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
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
        state.runtimeIdentity == QUALIFIED_RUNTIME,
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
        state.ledgerManifestIdentity == 1,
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
        state.deployedProgramIdentity == state.desiredProgramIdentity,
        state.lastError == NoError,
        safety,
      }))
      .then(stopRuntime)
      .then(finishStopping)
      .then(deleteProgram)
      .then(check(and {
        state.ledgerGeneration == 1,
        state.ledgerManifestIdentity == 1,
        state.ledgerRuntimeIdentity == QUALIFIED_RUNTIME,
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
        state.ledgerManifestIdentity == 1,
        not(state.deployed),
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(acknowledgeGenerationResnapshot)
      .then(validateProgram)
      .then(beginLedgerAdmission)
      .then(check(and {
        state.ledgerLockHeld,
        state.ledgerGeneration == 1,
        state.pendingLedgerGeneration == 2,
        state.pendingLedgerManifestIdentity == 2,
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
        state.ledgerManifestIdentity == 2,
        state.deployedGeneration == 2,
        state.deployedManifestIdentity == 2,
        state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
        safety,
      }))
      .then(markFailed)
      .then(configureDeploymentGeneration(1, 1))
      .then(validateProgram)
      .then(rejectLedgerAdmission)
      .then(check(and {
        state.lastError == GenerationConflict,
        state.ledgerGeneration == 2,
        state.ledgerManifestIdentity == 2,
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

  run truncateIsForbiddenBeforeAndAfterMandatoryGuardInstallationTest =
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

  run pausedPipelineRejectsSubscriptionConstructionAndAdvanceTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, InternalService))
      .then(pauseRuntime)
      .then(check(and {
        state.status == Paused,
        state.subscriberActive.get(0),
        not(subscriptionAdmissible(state)),
        not(subscriptionAdvanceAdmissible(state)),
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

  run disconnectingUpstreamOwnerCancelsSenderTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, HttpSse))
      .then(openUpstreamSender(0, 0))
      .then(check(and {
        state.upstreamSenderActive,
        state.upstreamSenderOwner == 0,
        state.subscriberActive.get(0),
        safety,
      }))
      .then(disconnectSubscriber(0))
      .then(check(and {
        not(state.upstreamSenderActive),
        state.upstreamSenderOwner == -1,
        not(state.upstreamTerminalEmitted),
        not(state.upstreamCompletedByLimit),
        not(state.subscriberActive.get(0)),
        state.subscriberQueues.get(0).length() == 0,
        safety,
      }))

  run oneGlobalUpstreamSenderRejectsCompetitorAndEofRequiresResyncTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Lossy, HttpSse))
      .then(subscribe(1, Reliable, InternalService))
      .then(openUpstreamSender(0, 0))
      .then(rejectConcurrentUpstreamSender)
      .then(check(and {
        state.upstreamSenderActive,
        state.upstreamSenderOwner == 0,
        state.upstreamConcurrentSenderRejected,
        state.lastError == UpstreamSenderConflict,
        safety,
      }))
      .then(terminateUpstreamUnexpectedly(CleanEof))
      .then(check(and {
        not(state.upstreamSenderActive),
        state.upstreamTerminalEmitted,
        state.upstreamTerminalKind == ResyncRequired,
        state.upstreamTerminationCause == CleanEof,
        not(state.upstreamTerminalLossless),
        not(state.upstreamCompletedByLimit),
        state.subscriberNeedsResync.get(0),
        state.subscriberNeedsResync.get(1),
        state.subscriberEnding.get(0),
        state.subscriberEnding.get(1),
        state.subscriberQueues.get(0).head().kind
          == ResyncRequired,
        state.subscriberQueues.get(1).head().kind
          == ResyncRequired,
        safety,
      }))

  run requestsTimeoutBecomesTerminalResyncInsteadOfStreamErrorTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Reliable, InternalService))
      .then(openUpstreamSender(0, 0))
      .then(receiveUpstreamDataBatch)
      .then(terminateUpstreamUnexpectedly(RequestsTimeout))
      .then(check(and {
        state.upstreamTerminalEmitted,
        state.upstreamTerminationCause == RequestsTimeout,
        state.upstreamTerminalKind == ResyncRequired,
        not(state.upstreamTerminalLossless),
        state.subscriberNeedsResync.get(0),
        state.subscriberQueues.get(0).head().kind
          == ResyncRequired,
        safety,
      }))

  run truncatedChunkBecomesTerminalResyncInsteadOfStreamErrorTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Reliable, InternalService))
      .then(openUpstreamSender(0, 0))
      .then(terminateUpstreamUnexpectedly(TruncatedChunk))
      .then(check(and {
        state.upstreamTerminalEmitted,
        state.upstreamTerminationCause == TruncatedChunk,
        state.upstreamTerminalKind == ResyncRequired,
        not(state.upstreamTerminalLossless),
        state.subscriberNeedsResync.get(0),
        safety,
      }))

  run explicitMaxBatchesCompletionIsNormalWithoutResyncTest =
    init
      .then(bootstrapBothTables)
      .then(subscribe(0, Reliable, InternalService))
      .then(openUpstreamSender(0, 1))
      .then(receiveUpstreamDataBatch)
      .then(completeUpstreamAtExplicitBatchLimit)
      .then(check(and {
        not(state.upstreamSenderActive),
        state.upstreamSenderMaxBatches == 1,
        state.upstreamSenderBatches == 1,
        state.upstreamCompletedByLimit,
        not(state.upstreamTerminalEmitted),
        not(state.subscriberNeedsResync.get(0)),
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
        state.queryLookaheadKeys.get(0) == List(1),
        state.queryAfterKey.get(1) == 0,
        state.queryKeys.get(1) == List(1),
        state.queryLookaheadKeys.get(1) == List(),
        state.queryCustomerCursor.get(1) == 1,
        state.queryOrderCursor.get(1) == 1,
        state.queryTotals.get(1).get(0) == 20,
        safety,
      }))
      .then(queryKeysetPage(0, 1))
      .then(check(and {
        state.queryAfterKey.get(0) == 1,
        state.queryKeys.get(0) == List(),
        keysetPageAndLookaheadOK(
          state.queryAfterKey.get(0),
          state.queryKeys.get(0),
          state.queryLookaheadKeys.get(0)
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

  run duplicateViewKeySplitAcrossPageLookaheadFailsClosedTest =
    init
      .then(bootstrapBothTables)
      .then(rejectDuplicateViewKeyAcrossBoundary(0))
      .then(check(and {
        not(state.queryOK.get(0)),
        state.queryAfterKey.get(0) == -1,
        state.queryKeys.get(0) == List(0),
        state.queryLookaheadKeys.get(0) == List(0),
        state.queryDuplicateViewKeyObserved.get(0),
        state.queryDuplicateViewKeyRejected.get(0),
        not(viewKeysUnique(
          state.queryKeys.get(0).concat(
            state.queryLookaheadKeys.get(0)
          )
        )),
        state.lastError == DuplicateViewKey,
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
      .then(changeSourceSchema(
        ContractRebuildResnapshot
      ))
      .then(check(and {
        state.status == Failed,
        not(state.initialized),
        state.sourceSchemaVersion == 1,
        state.compiledSchemaVersion == 0,
        state.desiredCompiledSchemaVersion == 0,
        state.sourceContractChangePending,
        state.sourceContractCompatibility
          == ContractRebuildResnapshot,
        state.destructiveResnapshotOutstanding,
        state.snapshotRequired.get(CUSTOMERS),
        state.snapshotRequired.get(ORDERS),
        state.lastError == SchemaMismatch,
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedDeploymentContract,
        not(deploymentAdmitted(state)),
        state.desiredCompiledSchemaVersion == 0,
        state.sourceSchemaVersion == 1,
        safety,
      }))
      .then(acknowledgeGenerationResnapshot)
      .then(recompileChangedSourceContract)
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
        not(state.sourceContractChangePending),
        not(state.destructiveResnapshotOutstanding),
        caughtUp,
        safety,
      }))

  run additiveContractChangeStillNeedsNewerGenerationTest =
    init
      .then(bootstrapBothTables)
      .then(changeSourceSchema(ContractRecompile))
      .then(check(and {
        state.status == Failed,
        state.sourceContractChangePending,
        state.sourceContractCompatibility
          == ContractRecompile,
        not(state.destructiveResnapshotOutstanding),
        state.desiredCompiledSchemaVersion == 0,
        state.sourceSchemaVersion == 1,
        not(state.snapshotRequired.get(CUSTOMERS)),
        not(state.snapshotRequired.get(ORDERS)),
        safety,
      }))
      .then(validateProgram)
      .then(check(and {
        state.programValidation
          == ValidationBlockedDeploymentContract,
        not(deploymentAdmitted(state)),
        safety,
      }))
      .then(configureDeploymentGeneration(2, 2))
      .then(acknowledgeGenerationResnapshot)
      .then(recompileChangedSourceContract)
      .then(validateProgram)
      .then(check(and {
        state.programValidation == ValidationPassed,
        state.desiredGeneration == 2,
        state.sourceContractGenerationFloor == 1,
        state.desiredCompiledSchemaVersion
          == state.sourceSchemaVersion,
        deploymentAdmitted(state),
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

// This module is a formal-test harness, not a production admission path. Its
// initializer explicitly selects the hypothetical future qualification
// registry, admits that exact fixture, deploys it, snapshots both connectors,
// and commits one cross-table PostgreSQL transaction. Randomized steps then
// explore lifecycle, independent connector delivery, query, and subscription
// behavior from a genuinely deployed state. PgViewKit.step does not import or
// invoke this initializer or step, so the alpha model remains fail closed.
module PgViewKitQualifiedSimulation {
  import PgViewKit.* from "pgviewkit"

  action recordQualifiedSimulationPreflight =
    recordSessionIdentity(FactVerified)
      .then(recordPostgresObservedIdentity(
        CUSTOMERS,
        POSTGRES_IDENTITY_A
      ))
      .then(recordPostgresObservedIdentity(
        ORDERS,
        POSTGRES_IDENTITY_A
      ))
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
      .then(installTruncateGuard(CUSTOMERS))
      .then(installTruncateGuard(ORDERS))

  action qualifiedSimulationInit = init
    .then(selectFutureQualifiedRuntimeFixture)
    .then(bindRuntimeIdentity(QUALIFIED_RUNTIME))
    .then(recordNativeCdcCapability(CdcVerified))
    .then(recordQualifiedSimulationPreflight)
    .then(recordConnectorStateStore(
      StoreReady,
      DdlGranted
    ))
    .then(bindPostgresPreflightEvidence)
    .then(acceptAlphaRelease)
    .then(validateProgram)
    .then(compileDeploy)
    .then(finishProvisioning)
    .then(finishInitialization)
    .then(beginTableSnapshot(CUSTOMERS))
    .then(finishTableSnapshot(CUSTOMERS))
    .then(beginTableSnapshot(ORDERS))
    .then(finishTableSnapshot(ORDERS))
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
    .then(commitTransaction(0))

  // These invariants make the second randomized lane non-vacuous: every
  // sampled state is downstream of exact qualification and deployment, and
  // starts with a real committed transaction awaiting two independent CDC
  // deliveries. The randomized transitions never delete that source data or
  // expose the fixture registry to the production step relation.
  val qualifiedFixtureAdmissionInvariant = and {
    state.runtimeQualificationRegistry
      == FutureQualifiedFixtureRegistry,
    state.runtimeIdentity == QUALIFIED_RUNTIME,
    state.observedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.validatedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.deployedRuntimeIdentity == QUALIFIED_RUNTIME,
    state.runtimeQualificationReason
      == QualificationQualified,
    expectedRuntimeQualification(state)
      == QualificationQualified,
    runtimeQualificationAdmits(state),
    state.programValidation == ValidationPassed,
    admittedDeployment(state),
  }

  val qualifiedDataPlaneSeedInvariant = and {
    state.initialized,
    state.committedTxid == 1,
    state.pg.customerPresent.get(0),
    state.pg.orderPresent.get(0),
    state.sourcePosition.get(CUSTOMERS) == 1,
    state.sourcePosition.get(ORDERS) == 1,
  }

  val qualifiedConnectorAdvanced =
    TABLES.exists(table =>
      state.connectorCursor.get(table) == 1
    )

  val qualifiedDataPlaneConverged = and {
    caughtUp,
    state.committedTxid == 1,
  }

  val qualifiedLifecycleMoved =
    state.status != Running

  val qualifiedQueryServed =
    CLIENTS.exists(client => state.queryOK.get(client))

  val qualifiedSubscriptionOpened =
    SUBSCRIBERS.exists(subscriber =>
      state.subscriberActive.get(subscriber)
        or state.subscriberCursor.get(subscriber) >= 0
    )

  action qualifiedSimulationStep = any {
    applySomeTableBatch,
    redeliverSomeTableBatch,
    discardSomeReplay,
    reportBackpressure,
    pauseRuntime,
    resumeRuntime,
    rejectCommunityGracefulStop,
    stopRuntime,
    finishStopping,
    acknowledgeStartResnapshot,
    startRuntime,
    startPaused,
    markUnavailable,
    markFailed,
    recoverRuntime,
    loseStatus,
    resolveUnknown,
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
}
