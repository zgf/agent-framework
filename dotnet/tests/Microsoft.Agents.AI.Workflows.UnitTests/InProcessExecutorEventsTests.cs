// Copyright (c) Microsoft. All rights reserved.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Agents.AI.Workflows.InProc;
using Microsoft.Extensions.AI;

namespace Microsoft.Agents.AI.Workflows.UnitTests;

public class InProcessExecutorEventsTests
{
    [SendsMessage(typeof(string[]))]
    private sealed class EventTrackingExecutor(bool forwardMessages, string id) : Executor<IEnumerable<string>>(id)
    {
        public List<IEnumerable<string>> ReceivedMessages { get; } = [];

        private int _checkpointingCalls;
        public int CheckpointingCalls => this._checkpointingCalls;

        private int _checkpointRestoredCalls;
        public int CheckpointRestoredCalls => this._checkpointRestoredCalls;

        private int _deliveryStartingCalls;
        public int DeliveryStartingCalls => this._deliveryStartingCalls;

        private int _deliveryFinishedAsyncCalls;
        public int DeliveryFinishedCalls => this._deliveryFinishedAsyncCalls;

        protected internal override ValueTask OnCheckpointingAsync(IWorkflowContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this._checkpointingCalls);
            return base.OnCheckpointingAsync(context, cancellationToken);
        }

        protected internal override ValueTask OnCheckpointRestoredAsync(IWorkflowContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this._checkpointRestoredCalls);
            return base.OnCheckpointRestoredAsync(context, cancellationToken);
        }

        protected internal override ValueTask OnMessageDeliveryStartingAsync(IWorkflowContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this._deliveryStartingCalls);
            return base.OnMessageDeliveryStartingAsync(context, cancellationToken);
        }

        protected internal override ValueTask OnMessageDeliveryFinishedAsync(IWorkflowContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this._deliveryFinishedAsyncCalls);
            return base.OnMessageDeliveryFinishedAsync(context, cancellationToken);
        }

        public override async ValueTask HandleAsync(IEnumerable<string> message, IWorkflowContext context, CancellationToken cancellationToken = default)
        {
            this.ReceivedMessages.Add(message);

            if (forwardMessages)
            {
                foreach (string packedMessage in message)
                {
                    await context.SendMessageAsync(new[] { packedMessage }, cancellationToken);
                }
            }
        }
    }

    private sealed class TestFixture
    {
        public EventTrackingExecutor StartingExecutor { get; } = new(true, nameof(StartingExecutor));
        public EventTrackingExecutor ReceivesMessage { get; } = new(false, nameof(ReceivesMessage));
        public EventTrackingExecutor UninvokedExecutor { get; } = new(false, nameof(UninvokedExecutor));

        public Workflow Workflow { get; }

        public TestFixture()
        {
            this.Workflow = new WorkflowBuilder(this.StartingExecutor)
                                .AddEdge(this.StartingExecutor, this.ReceivesMessage)
                                // The uninvoked executor remains uninvoked because ReceivesMessage does not forward its incoming message
                                .AddEdge(this.ReceivesMessage, this.UninvokedExecutor)
                                .Build();
        }

        public const int StepsPerInputBatch = 2;
    }

    [Theory]
    [InlineData(1, ExecutionEnvironment.InProcess_Lockstep)]
    [InlineData(1, ExecutionEnvironment.InProcess_OffThread)]
    internal async Task Test_InProcessExecution_InvokesDeliveryEventsOnceAsync(int messageCount, ExecutionEnvironment environment)
    {
        // Arrange
        TestFixture fixture = new();
        InProcessExecutionEnvironment executionEnvironment = environment.ToWorkflowExecutionEnvironment();

        // Act
        IEnumerable<string> batch = Enumerable.Range(1, messageCount).Select(i => $"Message_{i}");
        await using StreamingRun streamingRun = await executionEnvironment.OpenStreamingAsync(fixture.Workflow);

        await streamingRun.TrySendMessageAsync(batch);
        await streamingRun.RunToCompletionAsync(ThrowOnError);

        // Assert
        Assert.Equal(1, fixture.StartingExecutor.DeliveryStartingCalls);
        Assert.Equal(1, fixture.StartingExecutor.DeliveryFinishedCalls);

        Assert.Equal(1, fixture.ReceivesMessage.DeliveryStartingCalls);
        Assert.Equal(1, fixture.ReceivesMessage.DeliveryFinishedCalls);

        Assert.Equal(0, fixture.UninvokedExecutor.DeliveryStartingCalls);
        Assert.Equal(0, fixture.UninvokedExecutor.DeliveryFinishedCalls);

        ExternalResponse? ThrowOnError(WorkflowEvent workflowEvent)
        {
            switch (workflowEvent)
            {
                case WorkflowErrorEvent workflowError:
                    Assert.Fail(workflowError.Exception?.ToString() ?? "Unknown error occurred while executing workflow.");
                    break;

                case ExecutorFailedEvent executorFailed:
                    Assert.Fail(executorFailed.Data != null
                                ? $"Executor {executorFailed.ExecutorId} failed with exception: {executorFailed.Data}"
                                : $"Executor {executorFailed.ExecutorId} failed with unknown error");
                    break;
            }

            return null;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Test_InProcessExecution_InvokesCheckpointingEventIFFCheckpointingEnabledAsync(bool useCheckpointing)
    {
        // Arrange
        TestFixture fixture = new();

        InProcessExecutionEnvironment executionEnvironment = InProcessExecution.Default;

        if (useCheckpointing)
        {
            executionEnvironment = executionEnvironment.WithCheckpointing(CheckpointManager.CreateInMemory());
        }

        // Act
        string sessionId = Guid.NewGuid().ToString();
        await using Run run = await executionEnvironment.RunAsync<string[]>(fixture.Workflow, ["Message"], sessionId);

        // Assert
        Assert.Empty(run.OutgoingEvents.OfType<WorkflowErrorEvent>() ?? []);
        Assert.Empty(run.OutgoingEvents.OfType<ExecutorFailedEvent>() ?? []);

        const int ExpectedSteps = TestFixture.StepsPerInputBatch;
        Assert.Equal(ExpectedSteps, run.OutgoingEvents.OfType<SuperStepCompletedEvent>()?.Count());

        int expectedCheckpoints = useCheckpointing ? ExpectedSteps : 0;
        Assert.Equal(expectedCheckpoints, run.Checkpoints.Count);

        Assert.Equal(expectedCheckpoints, fixture.StartingExecutor.CheckpointingCalls);
        Assert.Equal(0, fixture.StartingExecutor.CheckpointRestoredCalls);

        Assert.Equal(expectedCheckpoints, fixture.ReceivesMessage.CheckpointingCalls);
        Assert.Equal(0, fixture.ReceivesMessage.CheckpointRestoredCalls);

        Assert.Equal(0, fixture.UninvokedExecutor.CheckpointingCalls); // Uninvoked executors don't get "instantiated" in the workflow context
        Assert.Equal(0, fixture.UninvokedExecutor.CheckpointRestoredCalls);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    //[InlineData(false, true)] - impossible to restore checkpoint with checkpointing disabled, will throw
    public async Task Test_InProcessExecution_InvokesRestoredEventIFFRestoringCheckpointAsync(bool restoreCheckpoint)
    {
        // Arrange
        TestFixture runFixture = new();
        InProcessExecutionEnvironment executionEnvironment = InProcessExecution.Default.WithCheckpointing(CheckpointManager.CreateInMemory());

        // Act
        string sessionId = Guid.NewGuid().ToString();
        Run run = await executionEnvironment.RunAsync<string[]>(runFixture.Workflow, ["Message"], sessionId);

        // Assert
        Assert.Empty(run.OutgoingEvents.OfType<WorkflowErrorEvent>() ?? []);
        Assert.Empty(run.OutgoingEvents.OfType<ExecutorFailedEvent>() ?? []);

        TestFixture validateFixture = runFixture;

        // Act 2
        int expectedCheckpoints = TestFixture.StepsPerInputBatch;

        if (restoreCheckpoint)
        {
            expectedCheckpoints--; // We are restoring from the first one, so skip one

            validateFixture = new();
            Assert.Equal(TestFixture.StepsPerInputBatch, run.Checkpoints.Count);

            CheckpointInfo firstCheckpoint = run.Checkpoints[0];

            await run.DisposeAsync();
            run = await executionEnvironment.ResumeAsync(validateFixture.Workflow, firstCheckpoint);
        }

        // Assert 2
        if (restoreCheckpoint)
        {
            // Make sure the second run did not have failures
            Assert.Empty(run.OutgoingEvents.OfType<WorkflowErrorEvent>() ?? []);
            Assert.Empty(run.OutgoingEvents.OfType<ExecutorFailedEvent>() ?? []);
        }

        int expectedRestoreCalls = restoreCheckpoint ? 1 : 0;

        Assert.Equal(expectedCheckpoints, validateFixture.StartingExecutor.CheckpointingCalls);
        Assert.Equal(expectedRestoreCalls, validateFixture.StartingExecutor.CheckpointRestoredCalls);

        Assert.Equal(expectedCheckpoints, validateFixture.ReceivesMessage.CheckpointingCalls);
        Assert.Equal(expectedRestoreCalls, validateFixture.ReceivesMessage.CheckpointRestoredCalls);

        Assert.Equal(0, validateFixture.UninvokedExecutor.CheckpointingCalls); // Uninvoked executors don't get "instantiated" in the workflow context
        Assert.Equal(0, validateFixture.UninvokedExecutor.CheckpointRestoredCalls);

        // Cleanup
        await run.DisposeAsync();
    }

    private sealed class CustomTelemetryEvent(string tag) : WorkflowEvent(tag)
    {
        public string Tag => tag;
    }

    private sealed class StatefulCustomEventExecutor(string id, string stateScope)
        : Executor<string, string>(id, declareCrossRunShareable: true)
    {
        public override async ValueTask<string> HandleAsync(string message, IWorkflowContext context, CancellationToken cancellationToken = default)
        {
            int previous = await context.ReadStateAsync<int>("count", stateScope, cancellationToken);
            int next = previous + 1;
            await context.QueueStateUpdateAsync("count", next, stateScope, cancellationToken);
            await context.AddEventAsync(new CustomTelemetryEvent($"{this.Id}:{message}:{next}"), cancellationToken);
            return $"{message}->{this.Id}:{next}";
        }
    }

    private sealed class FailingExecutor(string id) : Executor<string>(id, declareCrossRunShareable: true)
    {
        public override ValueTask HandleAsync(string message, IWorkflowContext context, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException($"boom:{message}");
    }

    [Theory]
    [InlineData(ExecutionEnvironment.InProcess_OffThread)]
    [InlineData(ExecutionEnvironment.InProcess_Lockstep)]
    [InlineData(ExecutionEnvironment.InProcess_Concurrent)]
    internal async Task WithLifecycleEvents_False_SuppressesLifecycleEventsAndPreservesCustomAndOutputEventsAsync(ExecutionEnvironment environment)
    {
        // Arrange
        StatefulCustomEventExecutor childStep = new("ChildStep", "shared");
        Workflow subworkflow = new WorkflowBuilder(childStep)
            .WithOutputFrom(childStep)
            .Build();
        SubworkflowBinding subworkflowBinding = new(subworkflow, "Subworkflow");

        StatefulCustomEventExecutor firstStep = new("FirstStep", "shared");
        StatefulCustomEventExecutor finalStep = new("FinalStep", "shared");
        Workflow workflow = new WorkflowBuilder(firstStep)
            .AddEdge(firstStep, subworkflowBinding)
            .AddEdge(subworkflowBinding, finalStep)
            .WithOutputFrom(finalStep)
            .Build();

        InProcessExecutionEnvironment executionEnvironment = environment.ToWorkflowExecutionEnvironment().WithLifecycleEvents(false);

        // Act
        List<WorkflowEvent> events = [];
        await using StreamingRun streamingRun = await executionEnvironment.RunStreamingAsync(workflow, "seed");
        await foreach (WorkflowEvent evt in streamingRun.WatchStreamAsync())
        {
            events.Add(evt);
        }

        // Assert
        Assert.Empty(events.OfType<ExecutorInvokedEvent>());
        Assert.Empty(events.OfType<ExecutorCompletedEvent>());
        Assert.Empty(events.OfType<SuperStepStartedEvent>());
        Assert.Empty(events.OfType<SuperStepCompletedEvent>());
        Assert.Empty(events.OfType<WorkflowErrorEvent>());
        Assert.Empty(events.OfType<ExecutorFailedEvent>());

        Assert.Single(events.OfType<WorkflowStartedEvent>());
        Assert.Equal(
            ["FirstStep:seed:1", "ChildStep:seed->FirstStep:1:1", "FinalStep:seed->FirstStep:1->ChildStep:1:2"],
            events.OfType<CustomTelemetryEvent>().Select(e => e.Tag).ToArray());

        WorkflowOutputEvent output = Assert.Single(events.OfType<WorkflowOutputEvent>());
        Assert.Equal("seed->FirstStep:1->ChildStep:1->FinalStep:2", output.Data);
    }

    [Fact]
    public async Task WithLifecycleEvents_FluentReconfiguration_ReEnablesEventsAsync()
    {
        // Arrange
        StatefulCustomEventExecutor firstStep = new("FirstStep", "shared");
        StatefulCustomEventExecutor secondStep = new("SecondStep", "shared");
        Workflow sharedWorkflow = new WorkflowBuilder(firstStep)
            .AddEdge(firstStep, secondStep)
            .WithOutputFrom(secondStep)
            .Build();
        InProcessExecutionEnvironment defaultEnv = InProcessExecution.Lockstep;

        // Act
        InProcessExecutionEnvironment suppressed = defaultEnv.WithLifecycleEvents(false);
        InProcessExecutionEnvironment reEnabled = suppressed.WithLifecycleEvents(true);

        WorkflowEvent[] suppressedEvents;
        await using (Run suppressedRun = await suppressed.RunAsync(sharedWorkflow, "msg"))
        {
            suppressedEvents = suppressedRun.OutgoingEvents.ToArray();
        }

        await using Run reEnabledRun = await reEnabled.RunAsync(sharedWorkflow, "msg");

        // Assert
        Assert.Empty(suppressedEvents.OfType<ExecutorInvokedEvent>());
        Assert.Empty(suppressedEvents.OfType<ExecutorCompletedEvent>());
        Assert.Empty(suppressedEvents.OfType<SuperStepStartedEvent>());
        Assert.Empty(suppressedEvents.OfType<SuperStepCompletedEvent>());

        Assert.Equal(2, reEnabledRun.OutgoingEvents.OfType<ExecutorInvokedEvent>().Count());
        Assert.Equal(2, reEnabledRun.OutgoingEvents.OfType<ExecutorCompletedEvent>().Count());
        Assert.Equal(2, reEnabledRun.OutgoingEvents.OfType<SuperStepStartedEvent>().Count());
        Assert.Equal(2, reEnabledRun.OutgoingEvents.OfType<SuperStepCompletedEvent>().Count());
    }

    [Theory]
    [InlineData(ExecutionEnvironment.InProcess_OffThread)]
    [InlineData(ExecutionEnvironment.InProcess_Lockstep)]
    internal async Task WithLifecycleEvents_False_PreservesRequestAndFailureEventsAsync(ExecutionEnvironment environment)
    {
        // Arrange
        InProcessExecutionEnvironment executionEnvironment = environment.ToWorkflowExecutionEnvironment().WithLifecycleEvents(false);

        RequestPort<string, string> port = RequestPort.Create<string, string>("ApprovePort");
        FunctionExecutor<string, string> finishStep = new("FinishStep", (string reply, IWorkflowContext _, CancellationToken _) => new ValueTask<string>($"approved:{reply}"));
        Workflow requestWorkflow = new WorkflowBuilder(port)
            .AddEdge(port, finishStep)
            .WithOutputFrom(finishStep)
            .Build();

        Workflow failingWorkflow = new WorkflowBuilder(new FailingExecutor("FailStep")).Build();

        // Act - external request/response roundtrip
        List<WorkflowEvent> requestEvents = [];
        await using (StreamingRun requestRun = await executionEnvironment.RunStreamingAsync(requestWorkflow, "ask"))
        {
            await foreach (WorkflowEvent evt in requestRun.WatchStreamAsync())
            {
                requestEvents.Add(evt);
                if (evt is RequestInfoEvent requestInfo)
                {
                    await requestRun.SendResponseAsync(requestInfo.Request.CreateResponse("ok"));
                }
            }
        }

        // Act - unhandled executor failure
        await using Run failedRun = await executionEnvironment.RunAsync(failingWorkflow, "bad");

        // Assert - request/output events preserved while lifecycle events are suppressed
        Assert.Empty(requestEvents.OfType<ExecutorInvokedEvent>());
        Assert.Empty(requestEvents.OfType<ExecutorCompletedEvent>());
        Assert.Empty(requestEvents.OfType<SuperStepStartedEvent>());
        Assert.Empty(requestEvents.OfType<SuperStepCompletedEvent>());
        Assert.Single(requestEvents.OfType<RequestInfoEvent>());
        WorkflowOutputEvent output = Assert.Single(requestEvents.OfType<WorkflowOutputEvent>());
        Assert.Equal("approved:ok", output.Data);

        // Assert - failure events preserved while non-failure lifecycle events are suppressed
        Assert.Empty(failedRun.OutgoingEvents.OfType<ExecutorInvokedEvent>());
        Assert.Empty(failedRun.OutgoingEvents.OfType<ExecutorCompletedEvent>());
        Assert.Empty(failedRun.OutgoingEvents.OfType<SuperStepStartedEvent>());
        Assert.Empty(failedRun.OutgoingEvents.OfType<SuperStepCompletedEvent>());
        ExecutorFailedEvent executorFailed = Assert.Single(failedRun.OutgoingEvents.OfType<ExecutorFailedEvent>());
        Assert.IsType<InvalidOperationException>(executorFailed.Data);
        Assert.Single(failedRun.OutgoingEvents.OfType<WorkflowErrorEvent>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WithLifecycleEvents_False_WithCheckpointing_RetainsLifecycleEventsUntilCheckpointingClearedAsync(bool disableLifecycleBeforeCheckpointing)
    {
        // Arrange
        CheckpointManager checkpointManager = CheckpointManager.CreateInMemory();
        InProcessExecutionEnvironment checkpointedEnv = disableLifecycleBeforeCheckpointing
            ? InProcessExecution.Lockstep.WithLifecycleEvents(false).WithCheckpointing(checkpointManager)
            : InProcessExecution.Lockstep.WithCheckpointing(checkpointManager).WithLifecycleEvents(false);

        TestFixture initialFixture = new();
        TestFixture resumedFixture = new();

        // Act
        await using Run initialRun = await checkpointedEnv.RunAsync<string[]>(initialFixture.Workflow, ["Message"]);
        CheckpointInfo firstCheckpoint = initialRun.Checkpoints[0];
        await using Run resumedRun = await checkpointedEnv.ResumeAsync(resumedFixture.Workflow, firstCheckpoint);

        InProcessExecutionEnvironment uncheckpointedAgain = checkpointedEnv.WithCheckpointing(null);
        TestFixture plainFixture = new();
        await using Run uncheckpointedRun = await uncheckpointedAgain.RunAsync<string[]>(plainFixture.Workflow, ["Message"]);

        // Assert - checkpointing overrides WithLifecycleEvents(false) for both initial and resumed runs
        Assert.Equal(TestFixture.StepsPerInputBatch, initialRun.Checkpoints.Count);
        Assert.Equal(2, initialRun.OutgoingEvents.OfType<ExecutorInvokedEvent>().Count());
        Assert.Equal(2, initialRun.OutgoingEvents.OfType<ExecutorCompletedEvent>().Count());
        Assert.Equal(TestFixture.StepsPerInputBatch, initialRun.OutgoingEvents.OfType<SuperStepStartedEvent>().Count());
        SuperStepCompletedEvent[] completedSteps = initialRun.OutgoingEvents.OfType<SuperStepCompletedEvent>().ToArray();
        Assert.Equal(TestFixture.StepsPerInputBatch, completedSteps.Length);
        Assert.All(completedSteps, step => Assert.NotNull(step.CompletionInfo?.Checkpoint));

        Assert.Single(resumedRun.OutgoingEvents.OfType<ExecutorInvokedEvent>());
        Assert.Single(resumedRun.OutgoingEvents.OfType<ExecutorCompletedEvent>());
        Assert.Single(resumedRun.OutgoingEvents.OfType<SuperStepCompletedEvent>());

        // Assert - detaching CheckpointManager restores the configured WithLifecycleEvents(false) suppression
        Assert.False(uncheckpointedAgain.IsCheckpointingEnabled);
        Assert.Empty(uncheckpointedRun.OutgoingEvents.OfType<ExecutorInvokedEvent>());
        Assert.Empty(uncheckpointedRun.OutgoingEvents.OfType<ExecutorCompletedEvent>());
        Assert.Empty(uncheckpointedRun.OutgoingEvents.OfType<SuperStepStartedEvent>());
        Assert.Empty(uncheckpointedRun.OutgoingEvents.OfType<SuperStepCompletedEvent>());
    }

    private sealed class SessionHistoryChatExecutor()
        : ChatProtocolExecutor("ChatStep", new() { AutoSendTurnToken = false }, declareCrossRunShareable: true)
    {
        protected override async ValueTask TakeTurnAsync(
            List<ChatMessage> messages,
            IWorkflowContext context,
            bool? emitEvents,
            CancellationToken cancellationToken = default)
        {
            List<string> history = await context.ReadOrInitStateAsync<List<string>>("history", () => [], cancellationToken: cancellationToken);
            history.AddRange(messages.Select(m => m.Text));
            await context.QueueStateUpdateAsync("history", history, cancellationToken: cancellationToken);
            await context.AddEventAsync(
                new AgentResponseUpdateEvent(this.Id, new AgentResponseUpdate(ChatRole.Assistant, string.Join("|", history))),
                cancellationToken);
        }
    }

    [Fact]
    public async Task WithLifecycleEvents_False_AsAIAgent_PreservesMultiTurnSessionStateAsync()
    {
        // Arrange
        Workflow workflow = new WorkflowBuilder(new SessionHistoryChatExecutor()).Build();
        AIAgent agent = workflow.AsAIAgent(executionEnvironment: InProcessExecution.Lockstep.WithLifecycleEvents(false));
        AgentSession session = await agent.CreateSessionAsync();

        // Act
        AgentResponse firstTurn = await agent.RunAsync("first", session);
        AgentResponse secondTurn = await agent.RunAsync("second", session);

        // Assert
        Assert.Equal("first", firstTurn.Text);
        Assert.Equal("first|second", secondTurn.Text);
    }
}
