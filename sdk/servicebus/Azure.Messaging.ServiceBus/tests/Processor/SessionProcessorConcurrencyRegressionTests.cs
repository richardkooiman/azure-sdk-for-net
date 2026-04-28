// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Azure.Core;
using Azure.Messaging.ServiceBus.Core;
using Moq;
using NUnit.Framework;

namespace Azure.Messaging.ServiceBus.Tests.Processor
{
    public class SessionProcessorConcurrencyRegressionTests
    {
        [Test]
        [Timeout(15000)]
        public async Task SessionProcessorShouldRecoverConcurrencyAfterLowVolumeTimeouts()
        {
            const int maxConcurrentCallsPerSession = 5;
            const int backlogMessages = 10;
            TimeSpan sessionIdleTimeout = TimeSpan.FromMilliseconds(100);
            TimeSpan sparseProcessingDelay = sessionIdleTimeout.Add(TimeSpan.FromMilliseconds(50));

            var scriptedState = new ScriptedSessionReceiverState(
                initialMessages: maxConcurrentCallsPerSession,
                backlogMessages: backlogMessages,
                expectedTimeouts: maxConcurrentCallsPerSession - 1);

            var connection = ServiceBusTestUtilities.CreateMockConnection();
            connection
                .Setup(connection => connection.CreateTransportReceiver(
                    It.IsAny<string>(),
                    It.IsAny<ServiceBusRetryPolicy>(),
                    It.IsAny<ServiceBusReceiveMode>(),
                    It.IsAny<uint>(),
                    It.IsAny<string>(),
                    It.IsAny<string>(),
                    It.IsAny<bool>(),
                    It.IsAny<bool>(),
                    It.IsAny<CancellationToken>()))
                .Returns(() => new ScriptedSessionTransportReceiver(scriptedState));

            await using var processor = new ServiceBusSessionProcessor(
                connection.Object,
                "queue",
                new ServiceBusSessionProcessorOptions
                {
                    AutoCompleteMessages = false,
                    MaxConcurrentSessions = 1,
                    MaxConcurrentCallsPerSession = maxConcurrentCallsPerSession,
                    MaxAutoLockRenewalDuration = TimeSpan.Zero,
                    SessionIdleTimeout = sessionIdleTimeout
                });

            var releaseInitialBurst = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var initialConcurrencyReached = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var sparseMessageStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var backlogProcessed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            int activeHandlers = 0;
            int maxInitialConcurrency = 0;
            int maxBacklogConcurrency = 0;
            int backlogProcessedCount = 0;

            processor.ProcessMessageAsync += async args =>
            {
                int currentHandlers = Interlocked.Increment(ref activeHandlers);
                try
                {
                    if (args.Message.MessageId.StartsWith("initial-", StringComparison.Ordinal))
                    {
                        UpdateMax(ref maxInitialConcurrency, currentHandlers);
                        if (Volatile.Read(ref maxInitialConcurrency) == maxConcurrentCallsPerSession)
                        {
                            initialConcurrencyReached.TrySetResult(true);
                        }

                        await releaseInitialBurst.Task.ConfigureAwait(false);
                    }
                    else if (args.Message.MessageId.StartsWith("sparse-", StringComparison.Ordinal))
                    {
                        sparseMessageStarted.TrySetResult(true);
                        await Task.Delay(sparseProcessingDelay, args.CancellationToken).ConfigureAwait(false);
                    }
                    else if (args.Message.MessageId.StartsWith("backlog-", StringComparison.Ordinal))
                    {
                        UpdateMax(ref maxBacklogConcurrency, currentHandlers);
                        if (Interlocked.Increment(ref backlogProcessedCount) == backlogMessages)
                        {
                            backlogProcessed.TrySetResult(true);
                        }
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref activeHandlers);
                }
            };

            processor.ProcessErrorAsync += ServiceBusTestUtilities.ExceptionHandler;

            await processor.StartProcessingAsync().ConfigureAwait(false);
            await initialConcurrencyReached.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            scriptedState.SwitchToSparse();
            releaseInitialBurst.TrySetResult(true);

            await sparseMessageStarted.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            await scriptedState.TimeoutsReached.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            scriptedState.SwitchToBacklog();
            await backlogProcessed.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            await processor.StopProcessingAsync().ConfigureAwait(false);

            Assert.That(maxInitialConcurrency, Is.EqualTo(maxConcurrentCallsPerSession));
            Assert.That(
                maxBacklogConcurrency,
                Is.EqualTo(maxConcurrentCallsPerSession),
                "Per-session concurrency should recover when a previously active session receives a new backlog.");
        }

        private static void UpdateMax(ref int target, int current)
        {
            int initialValue;
            do
            {
                initialValue = Volatile.Read(ref target);
                if (initialValue >= current)
                {
                    return;
                }
            }
            while (Interlocked.CompareExchange(ref target, current, initialValue) != initialValue);
        }

        private enum ScriptedPhase
        {
            Initial,
            Sparse,
            Backlog
        }

        private sealed class ScriptedSessionReceiverState
        {
            private int _initialMessagesRemaining;
            private int _backlogMessagesRemaining;
            private int _messageCount;
            private int _timeoutCount;
            private int _phase;
            private int _sparseMessageIssued;
            private readonly int _expectedTimeouts;

            public ScriptedSessionReceiverState(int initialMessages, int backlogMessages, int expectedTimeouts)
            {
                _initialMessagesRemaining = initialMessages;
                _backlogMessagesRemaining = backlogMessages;
                _expectedTimeouts = expectedTimeouts;
            }

            public TaskCompletionSource<bool> TimeoutsReached { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            public void SwitchToSparse() => Volatile.Write(ref _phase, (int)ScriptedPhase.Sparse);

            public void SwitchToBacklog() => Volatile.Write(ref _phase, (int)ScriptedPhase.Backlog);

            public bool TryGetMessage(out ServiceBusReceivedMessage message)
            {
                switch ((ScriptedPhase)Volatile.Read(ref _phase))
                {
                    case ScriptedPhase.Initial:
                        if (Interlocked.Decrement(ref _initialMessagesRemaining) >= 0)
                        {
                            message = CreateMessage("initial");
                            return true;
                        }
                        break;

                    case ScriptedPhase.Sparse:
                        if (Interlocked.Exchange(ref _sparseMessageIssued, 1) == 0)
                        {
                            message = CreateMessage("sparse");
                            return true;
                        }
                        break;

                    case ScriptedPhase.Backlog:
                        if (Interlocked.Decrement(ref _backlogMessagesRemaining) >= 0)
                        {
                            message = CreateMessage("backlog");
                            return true;
                        }
                        break;
                }

                message = null;
                return false;
            }

            public void RecordTimeout()
            {
                if (Interlocked.Increment(ref _timeoutCount) >= _expectedTimeouts)
                {
                    TimeoutsReached.TrySetResult(true);
                }
            }

            private ServiceBusReceivedMessage CreateMessage(string prefix)
            {
                int count = Interlocked.Increment(ref _messageCount);
                return ServiceBusModelFactory.ServiceBusReceivedMessage(
                    messageId: $"{prefix}-{count}",
                    sessionId: "tenant",
                    lockTokenGuid: Guid.NewGuid(),
                    lockedUntil: DateTimeOffset.UtcNow.AddMinutes(5));
            }
        }

        private sealed class ScriptedSessionTransportReceiver : TransportReceiver
        {
            private readonly ScriptedSessionReceiverState _state;
            private bool _closed;

            public ScriptedSessionTransportReceiver(ScriptedSessionReceiverState state)
            {
                _state = state;
                SessionId = "tenant";
                SessionLockedUntil = DateTimeOffset.UtcNow.AddMinutes(5);
            }

            public override bool IsSessionLinkClosed => _closed;

            public override string SessionId { get; protected set; }

            public override DateTimeOffset SessionLockedUntil { get; protected set; }

            public override int PrefetchCount { get; set; }

            public override Task OpenLinkAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            public override Task CloseAsync(CancellationToken cancellationToken)
            {
                _closed = true;
                return Task.CompletedTask;
            }

            public override async Task<IReadOnlyList<ServiceBusReceivedMessage>> ReceiveMessagesAsync(
                int maximumMessageCount,
                TimeSpan? maxWaitTime,
                CancellationToken cancellationToken)
            {
                if (_state.TryGetMessage(out ServiceBusReceivedMessage message))
                {
                    return new[] { message };
                }

                await Task.Delay(maxWaitTime ?? TimeSpan.Zero, cancellationToken).ConfigureAwait(false);
                _state.RecordTimeout();
                return Array.Empty<ServiceBusReceivedMessage>();
            }

            public override Task CompleteAsync(Guid lockToken, CancellationToken cancellationToken) => Task.CompletedTask;

            public override Task DeferAsync(Guid lockToken, IDictionary<string, object> propertiesToModify = null, CancellationToken cancellationToken = default) => Task.CompletedTask;

            public override Task<IReadOnlyList<ServiceBusReceivedMessage>> PeekMessagesAsync(long? sequenceNumber, int messageCount = 1, CancellationToken cancellationToken = default) =>
                Task.FromResult<IReadOnlyList<ServiceBusReceivedMessage>>(Array.Empty<ServiceBusReceivedMessage>());

            public override Task AbandonAsync(Guid lockToken, IDictionary<string, object> propertiesToModify = null, CancellationToken cancellationToken = default) => Task.CompletedTask;

            public override Task<int> DeleteMessagesAsync(int messageCount, DateTimeOffset beforeEnqueueTimeUtc, CancellationToken cancellationToken = default) =>
                Task.FromResult(0);

            public override Task DeadLetterAsync(
                Guid lockToken,
                string deadLetterReason = default,
                string deadLetterErrorDescription = default,
                IDictionary<string, object> propertiesToModify = default,
                CancellationToken cancellationToken = default) => Task.CompletedTask;

            public override Task<IReadOnlyList<ServiceBusReceivedMessage>> ReceiveDeferredMessagesAsync(long[] sequenceNumbers, CancellationToken cancellationToken = default) =>
                Task.FromResult<IReadOnlyList<ServiceBusReceivedMessage>>(Array.Empty<ServiceBusReceivedMessage>());

            public override Task<DateTimeOffset> RenewMessageLockAsync(Guid lockToken, CancellationToken cancellationToken) =>
                Task.FromResult(DateTimeOffset.UtcNow.AddMinutes(5));

            public override Task RenewSessionLockAsync(CancellationToken cancellationToken)
            {
                SessionLockedUntil = DateTimeOffset.UtcNow.AddMinutes(5);
                return Task.CompletedTask;
            }

            public override Task<BinaryData> GetStateAsync(CancellationToken cancellationToken) =>
                Task.FromResult<BinaryData>(default);

            public override Task SetStateAsync(BinaryData sessionState, CancellationToken cancellationToken) => Task.CompletedTask;
        }
    }
}
