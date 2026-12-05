// Copyright (c) Microsoft. All rights reserved.

using System;
using System.Collections.Generic;
using System.Reflection;
#if NET
using System.Reflection.Emit;
#endif
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Microsoft.Agents.AI.Workflows.Execution;
using Moq;

namespace Microsoft.Agents.AI.Workflows.UnitTests;

[CollectionDefinition("MessageRouterAndAttributeCacheSerial", DisableParallelization = true)]
public sealed class MessageRouterAndAttributeCacheSerialGroup;

[Collection("MessageRouterAndAttributeCacheSerial")]
public sealed partial class MessageRouterAndAttributeCacheTests
{
    public interface IPingPayload
    {
        string Value { get; }
    }

    public class BasePayload(string value) : IPingPayload
    {
        public string Value => value;
    }

    public sealed class DerivedPayload(string value, string detail = "default") : BasePayload(value)
    {
        public string Detail => detail;
    }

    [SendsMessage(typeof(BasePayload))]
    private abstract partial class AnnotatedIntermediateExecutor(string id) : Executor<int, DerivedPayload>(id)
    {
        [YieldsOutput(typeof(string))]
        public override ValueTask<DerivedPayload> HandleAsync(int message, IWorkflowContext context, CancellationToken cancellationToken = default) =>
            new(new DerivedPayload(this.Format(message)));

        protected abstract string Format(int value);
    }

    [SendsMessage(typeof(long))]
    private sealed partial class AnnotatedConcreteExecutor(string id) : AnnotatedIntermediateExecutor(id)
    {
        protected override string Format(int value) => $"{this.Id}:{value}";
    }

    private sealed class ObjectEchoExecutor(string id) : Executor<object, object>(id)
    {
        public override ValueTask<object> HandleAsync(object message, IWorkflowContext context, CancellationToken cancellationToken = default) =>
            new(message);
    }

    private sealed class DualBaseAndDerivedExecutor(string id) : Executor(id)
    {
        protected override ProtocolBuilder ConfigureProtocol(ProtocolBuilder protocolBuilder) =>
            protocolBuilder.ConfigureRoutes(routes =>
                routes.AddHandler<BasePayload, string>((msg, _, _) => new ValueTask<string>($"base:{msg.Value}"))
                      .AddHandler<DerivedPayload, string>((msg, _, _) => new ValueTask<string>($"derived:{msg.Value}:{msg.Detail}")));
    }

    private sealed class InterfaceAndPolymorphicExecutor(string id) : Executor(id)
    {
        private readonly byte[] _buffer = new byte[16 * 1024];

        public int TotalCount { get; private set; }

        protected override ProtocolBuilder ConfigureProtocol(ProtocolBuilder protocolBuilder) =>
            protocolBuilder.YieldsOutput<BasePayload>()
                           .ConfigureRoutes(routes => routes.AddHandler<IEnumerable<string>>(this.HandleBatchAsync));

        private ValueTask HandleBatchAsync(IEnumerable<string> items, IWorkflowContext context, CancellationToken cancellationToken)
        {
            foreach (string item in items)
            {
                this.TotalCount += item.Length + this._buffer[0];
            }

            return default;
        }
    }

    [SendsMessage(typeof(Guid))]
    [YieldsOutput(typeof(DateTimeOffset))]
    private static int AnnotatedStaticFunc(int value, IWorkflowContext context, CancellationToken cancellationToken) => value + 1;

    [Fact]
    public async Task MemberAttributeCache_CachesCollectionsAndPreservesHierarchyAndFunctionExecutorMetadataAsync()
    {
        // Arrange
        MethodInfo handleMethod = typeof(AnnotatedIntermediateExecutor).GetMethod(nameof(AnnotatedIntermediateExecutor.HandleAsync))!;
        AnnotatedConcreteExecutor first = new("first");
        AnnotatedConcreteExecutor second = new("second");
        FunctionExecutor<int, int> fnExec = new("fn", AnnotatedStaticFunc);

        // Act
        (IReadOnlyList<Type> methodSent1, IReadOnlyList<Type> methodYielded1) = handleMethod.GetAttributeTypes();
        (IReadOnlyList<Type> methodSent2, IReadOnlyList<Type> methodYielded2) = handleMethod.GetAttributeTypes();
        (IReadOnlyList<Type> classSent1, IReadOnlyList<Type> classYielded1) = typeof(AnnotatedConcreteExecutor).GetAttributeTypes();
        (IReadOnlyList<Type> classSent2, IReadOnlyList<Type> classYielded2) = typeof(AnnotatedConcreteExecutor).GetAttributeTypes();

        ProtocolDescriptor d1 = first.DescribeProtocol();
        ProtocolDescriptor d2 = second.DescribeProtocol();
        ProtocolDescriptor fnDesc = fnExec.DescribeProtocol();

        Workflow wf = new WorkflowBuilder(second).WithOutputFrom(second).Build();
        DerivedPayload? yielded = null;
        await using (StreamingRun run = await InProcessExecution.Lockstep.RunStreamingAsync(wf, 7))
        {
            await foreach (WorkflowEvent evt in run.WatchStreamAsync())
            {
                if (evt is WorkflowOutputEvent outEvt)
                {
                    yielded = outEvt.As<DerivedPayload>();
                }
            }
        }

        // Assert
        Assert.Same(methodSent1, methodSent2);
        Assert.Same(methodYielded1, methodYielded2);
        Assert.Same(classSent1, classSent2);
        Assert.Same(classYielded1, classYielded2);

        Assert.Contains(typeof(BasePayload), d1.Sends);
        Assert.Contains(typeof(long), d1.Sends);
        Assert.Contains(typeof(DerivedPayload), d1.Sends);
        Assert.Contains(typeof(string), d1.Yields);
        Assert.Contains(typeof(DerivedPayload), d1.Yields);
        Assert.Equal(d1.Sends, d2.Sends);
        Assert.Equal(d1.Yields, d2.Yields);

        Assert.Contains(typeof(Guid), fnDesc.Sends);
        Assert.Contains(typeof(DateTimeOffset), fnDesc.Yields);
        Assert.True(first.CanOutput(typeof(DerivedPayload)));
        Assert.False(first.CanOutput(typeof(int)));
        _ = Assert.Throws<ArgumentNullException>(() => first.CanOutput(null!));
        Assert.Equal("second:7", yielded?.Value);
    }

    [Fact]
    public async Task MessageRouter_PreservesExactDerivedInterfacePortableValueCatchAllAndNullParityAsync()
    {
        // Arrange
        IWorkflowContext mockContext = Mock.Of<IWorkflowContext>();
        ObjectEchoExecutor objectEcho = new("obj");
        InterfaceAndPolymorphicExecutor ifaceExec = new("iface");
        DualBaseAndDerivedExecutor dualExec = new("dual");

        RouteBuilder catchAllBuilder = new(null);
        List<PortableValue> caughtValues = [];
        _ = catchAllBuilder.AddHandler<int, int>((x, _, _) => x * 2)
                           .AddCatchAll((pv, _, ct) =>
                           {
                               ct.ThrowIfCancellationRequested();
                               caughtValues.Add(pv);
                               return default;
                           });
        MessageRouter catchAllRouter = catchAllBuilder.Build();

        RouteBuilder asyncFaultBuilder = new(null);
        _ = asyncFaultBuilder.AddHandler<string>(async (_, _, _) =>
        {
            await Task.Yield();
            throw new InvalidOperationException("async-boom");
        }).AddCatchAll(async (_, _, _) =>
        {
            await Task.Yield();
            return;
        });
        MessageRouter asyncFaultRouter = asyncFaultBuilder.Build();

        JsonMarshaller marshaller = new(new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() });
        PortableValue delayedDerived = marshaller.Marshal<PortableValue>(
            marshaller.Marshal(new PortableValue(new DerivedPayload("wire", "full-detail"))));

        // Pre-inspecting as BasePayload populates _deserializedValueCache with a BasePayload; router must still unwrap DerivedPayload
        Assert.True(delayedDerived.Is(out BasePayload? _));

        // Act & Assert - null & open-generic parity
        Assert.False(ifaceExec.Router.CanHandle(null!));
        Assert.False(ifaceExec.Router.CanHandle(typeof(List<>)));
        Assert.True(catchAllRouter.CanHandle(null!));

        ValueTask<CallResult?> nullTask = ifaceExec.Router.RouteMessageAsync(null!, mockContext);
        _ = await Assert.ThrowsAsync<ArgumentNullException>(async () => await nullTask);

        // Executor<object> receives PortableValue un-unwrapped as-is (exact main parity)
        PortableValue rawPv = new("wrapped-string");
        CallResult? objectResult = await objectEcho.Router.RouteMessageAsync(rawPv, mockContext);
        Assert.Same(rawPv, objectResult?.Result);

        // Interface routing + PortableValue unwrapping after warm
        CallResult? listDirect = await ifaceExec.Router.RouteMessageAsync(new List<string> { "abc", "de" }, mockContext);
        CallResult? listPortable = await ifaceExec.Router.RouteMessageAsync(new PortableValue(new List<string> { "f" }), mockContext);
        Assert.True(listDirect?.IsVoid);
        Assert.True(listPortable?.IsVoid);
        Assert.Equal(6, ifaceExec.TotalCount);

        // Delayed PortableValue pre-checked as BasePayload still unwraps full DerivedPayload
        CallResult? dualResult = await dualExec.Router.RouteMessageAsync(delayedDerived, mockContext);
        Assert.Equal("derived:wire:full-detail", dualResult?.Result);

        // CatchAll sync, cancellation exception capture, and async handler fault capture
        CallResult? catchOk = await catchAllRouter.RouteMessageAsync("unhandled", mockContext);
        Assert.True(catchOk?.IsVoid);
        Assert.Single(caughtValues);

        using CancellationTokenSource cts = new();
        cts.Cancel();
        CallResult? catchCancelled = await catchAllRouter.RouteMessageAsync("cancelled", mockContext, cancellationToken: cts.Token);
        Assert.False(catchCancelled?.IsSuccess);
        Assert.IsAssignableFrom<OperationCanceledException>(catchCancelled?.Exception);

        CallResult? asyncFault = await asyncFaultRouter.RouteMessageAsync("boom", mockContext);
        Assert.False(asyncFault?.IsSuccess);
        Assert.IsType<InvalidOperationException>(asyncFault?.Exception);

        CallResult? asyncCatchAll = await asyncFaultRouter.RouteMessageAsync(42, mockContext);
        Assert.True(asyncCatchAll?.IsVoid);
    }

    [Fact]
    public async Task ShortLivedInterfaceAndPolymorphicExecutor_CollectsInGen0WithoutFinalizersAsync()
    {
        // Arrange
        IWorkflowContext mockContext = Mock.Of<IWorkflowContext>();
        List<string> sample = ["alpha", "beta"];

        // Act - exercise short-lived interface/polymorphic executor & router without triggering a mid-call Gen0 collection
        WeakReference? weakExecutor = null;
        for (int attempt = 0; attempt < 5; attempt++)
        {
            GC.Collect(0, GCCollectionMode.Forced, blocking: true);
            int gen0Before = GC.CollectionCount(0);
            weakExecutor = await ExerciseShortLivedExecutorAsync(sample, mockContext);
            if (GC.CollectionCount(0) == gen0Before)
            {
                break;
            }
        }

        // Collect Gen0 ONLY without running finalizers or collecting Gen1/Gen2
        GC.Collect(0, GCCollectionMode.Forced, blocking: true);
        Assert.False(weakExecutor!.IsAlive);

        [MethodImpl(MethodImplOptions.NoInlining)]
        static async Task<WeakReference> ExerciseShortLivedExecutorAsync(List<string> input, IWorkflowContext context)
        {
            InterfaceAndPolymorphicExecutor exec = new("ephemeral");
            Assert.True(exec.CanOutput(typeof(DerivedPayload)));
            _ = await exec.Router.RouteMessageAsync(input, context);
            return new WeakReference(exec);
        }
    }

#if NET
    private sealed class PolymorphicVoidExecutor(string id) : Executor<BasePayload>(id)
    {
        public int HandledCount { get; private set; }

        public override ValueTask HandleAsync(BasePayload message, IWorkflowContext context, CancellationToken cancellationToken = default)
        {
            this.HandledCount++;
            return default;
        }
    }

    [Fact]
    public async Task WarmRouterAndProtocolOperations_AllocateZeroBytesOnCurrentThreadAsync()
    {
        // Arrange
        PolymorphicVoidExecutor voidExec = new("void");
        InterfaceAndPolymorphicExecutor polyOut = new("polyOut");
        MethodInfo handleMethod = typeof(AnnotatedIntermediateExecutor).GetMethod(nameof(AnnotatedIntermediateExecutor.HandleAsync))!;
        BasePayload exact = new("exact");
        DerivedPayload derived = new("derived");
        IWorkflowContext mockContext = Mock.Of<IWorkflowContext>();

        for (int i = 0; i < 50; i++)
        {
            _ = TypeId.FromType(typeof(DerivedPayload)).GetHashCode();
            _ = handleMethod.GetAttributeTypes();
            _ = CallResult.ReturnVoid();
            _ = polyOut.Protocol.SendTypeTranslator.GetDeclaredType(typeof(ExternalRequest));
            _ = polyOut.CanOutput(typeof(BasePayload));
            _ = polyOut.CanOutput(typeof(DerivedPayload));
            _ = voidExec.CanHandle(typeof(BasePayload));
            _ = voidExec.CanHandle(typeof(DerivedPayload));
            _ = await voidExec.Router.RouteMessageAsync(exact, mockContext);
            _ = await voidExec.Router.RouteMessageAsync(derived, mockContext);
        }

        // Act - measure synchronous lookup & cache hit paths (0 B in both Debug and Release)
        long beforeBytes = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 100; i++)
        {
            _ = TypeId.FromType(typeof(DerivedPayload)).GetHashCode();
            _ = handleMethod.GetAttributeTypes();
            _ = CallResult.ReturnVoid();
            _ = polyOut.Protocol.SendTypeTranslator.GetDeclaredType(typeof(ExternalRequest));
            _ = polyOut.CanOutput(typeof(BasePayload));
            _ = polyOut.CanOutput(typeof(DerivedPayload));
            _ = voidExec.CanHandle(typeof(BasePayload));
            _ = voidExec.CanHandle(typeof(DerivedPayload));
        }

        long allocatedBytes = GC.GetAllocatedBytesForCurrentThread() - beforeBytes;

        // Assert
        Assert.Equal(0L, allocatedBytes);
        Assert.Equal(100, voidExec.HandledCount);
    }

    [Fact]
    public async Task CollectibleAssemblies_UnloadCleanlyAndPreserveRuntimeTypeMapFirstWinsAsync()
    {
        // Arrange
        string sharedAssemblyName = $"CollectibleRouterAttrTest_{Guid.NewGuid():N}";
        IWorkflowContext mockContext = Mock.Of<IWorkflowContext>();

        // 1. Verify collectible executor + payload unload cleanly after caching TypeId and MemberAttributeExtensions
        (WeakReference weakExec1, WeakReference weakPayload1, TypeId typeId1) = await RunAndReleaseGenerationAsync(sharedAssemblyName, "g1");
        for (int i = 0; i < 10 && (weakExec1.IsAlive || weakPayload1.IsAlive); i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }

        Assert.False(weakExec1.IsAlive);
        Assert.False(weakPayload1.IsAlive);

        // 2. Reload with identical assembly & type name -> equal TypeId, and verify TryAdd first-wins on a single MessageRouter
        (WeakReference weakExec2, WeakReference weakPayload2, TypeId typeId2) = await RunAndReleaseGenerationAsync(sharedAssemblyName, "g2");
        Assert.Equal(typeId1, typeId2);
        await VerifyFirstWinsOnSingleRouterAsync(sharedAssemblyName, mockContext);

        for (int i = 0; i < 10 && (weakExec2.IsAlive || weakPayload2.IsAlive); i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }

        Assert.False(weakExec2.IsAlive);
        Assert.False(weakPayload2.IsAlive);

        [MethodImpl(MethodImplOptions.NoInlining)]
        static async Task VerifyFirstWinsOnSingleRouterAsync(string assemblyName, IWorkflowContext context)
        {
            (Type typeA, object instA) = EmitDerivedPayloadInCollectibleAssembly(assemblyName, "first");
            (Type typeB, object instB) = EmitDerivedPayloadInCollectibleAssembly(assemblyName, "second");

            RouteBuilder rb = new(null);
            _ = rb.AddHandler<BasePayload, Type>((msg, _, _) => msg.GetType());
            MessageRouter router = rb.Build();

            Assert.True(router.CanHandle(typeA));
            Assert.True(router.CanHandle(typeB));

            // PortableValue(instA) matches first-registered TypeId -> typeA; PortableValue(instB) fails AsType(typeA) and stays un-unwrapped
            CallResult? rA = await router.RouteMessageAsync(new PortableValue(instA), context);
            CallResult? rB = await router.RouteMessageAsync(new PortableValue(instB), context);
            Assert.Same(typeA, rA?.Result);
            Assert.Null(rB);
        }

        static (Type PayloadType, object Instance) EmitDerivedPayloadInCollectibleAssembly(string assemblyName, string value)
        {
            AssemblyBuilder asm = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName(assemblyName), AssemblyBuilderAccess.RunAndCollect);
            ModuleBuilder mod = asm.DefineDynamicModule("Main");
            TypeBuilder tb = mod.DefineType("DynamicDerived", TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class, typeof(BasePayload));
            ConstructorInfo baseCtor = typeof(BasePayload).GetConstructor([typeof(string)])!;
            ConstructorBuilder ctor = tb.DefineConstructor(MethodAttributes.Public, CallingConventions.Standard, [typeof(string)]);
            ILGenerator il = ctor.GetILGenerator();
            il.Emit(OpCodes.Ldarg_0);
            il.Emit(OpCodes.Ldarg_1);
            il.Emit(OpCodes.Call, baseCtor);
            il.Emit(OpCodes.Ret);
            Type created = tb.CreateType()!;
            return (created, Activator.CreateInstance(created, value)!);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        static (WeakReference ExecRef, WeakReference PayloadRef, TypeId PayloadId, Func<Task> RunAsync) CreateGeneration(string assemblyName, string tag)
        {
            AssemblyBuilder asm = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName(assemblyName), AssemblyBuilderAccess.RunAndCollect);
            ModuleBuilder mod = asm.DefineDynamicModule("Main");

            TypeBuilder payloadTb = mod.DefineType("DynamicDerived", TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class, typeof(BasePayload));
            ConstructorInfo payloadBaseCtor = typeof(BasePayload).GetConstructor([typeof(string)])!;
            ConstructorBuilder payloadCtor = payloadTb.DefineConstructor(MethodAttributes.Public, CallingConventions.Standard, [typeof(string)]);
            ILGenerator pIl = payloadCtor.GetILGenerator();
            pIl.Emit(OpCodes.Ldarg_0);
            pIl.Emit(OpCodes.Ldarg_1);
            pIl.Emit(OpCodes.Call, payloadBaseCtor);
            pIl.Emit(OpCodes.Ret);
            Type payloadType = payloadTb.CreateType()!;

            Type execBase = typeof(Executor<,>).MakeGenericType(payloadType, typeof(string));
            ConstructorInfo execBaseCtor = execBase.GetConstructor(
                BindingFlags.Instance | BindingFlags.NonPublic,
                binder: null,
                [typeof(string), typeof(ExecutorOptions), typeof(bool)],
                modifiers: null)!;
            MethodInfo baseHandle = execBase.GetMethod("HandleAsync")!;

            TypeBuilder execTb = mod.DefineType("DynamicExec", TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class, execBase);
            execTb.SetCustomAttribute(new CustomAttributeBuilder(typeof(SendsMessageAttribute).GetConstructor([typeof(Type)])!, [typeof(long)]));
            ConstructorBuilder execCtor = execTb.DefineConstructor(MethodAttributes.Public, CallingConventions.Standard, [typeof(string)]);
            ILGenerator eIl = execCtor.GetILGenerator();
            eIl.Emit(OpCodes.Ldarg_0);
            eIl.Emit(OpCodes.Ldarg_1);
            eIl.Emit(OpCodes.Ldnull);
            eIl.Emit(OpCodes.Ldc_I4_0);
            eIl.Emit(OpCodes.Call, execBaseCtor);
            eIl.Emit(OpCodes.Ret);

            MethodBuilder handle = execTb.DefineMethod(
                "HandleAsync",
                MethodAttributes.Public | MethodAttributes.Virtual | MethodAttributes.HideBySig,
                typeof(ValueTask<string>),
                [payloadType, typeof(IWorkflowContext), typeof(CancellationToken)]);
            handle.SetCustomAttribute(new CustomAttributeBuilder(typeof(YieldsOutputAttribute).GetConstructor([typeof(Type)])!, [typeof(Guid)]));
            ILGenerator hIl = handle.GetILGenerator();
            hIl.Emit(OpCodes.Ldarg_1);
            hIl.Emit(OpCodes.Callvirt, typeof(BasePayload).GetProperty(nameof(BasePayload.Value))!.GetGetMethod()!);
            hIl.Emit(OpCodes.Newobj, typeof(ValueTask<string>).GetConstructor([typeof(string)])!);
            hIl.Emit(OpCodes.Ret);
            execTb.DefineMethodOverride(handle, baseHandle);

            Type execType = execTb.CreateType()!;
            Executor exec = (Executor)Activator.CreateInstance(execType, "dyn")!;
            Assert.Contains(typeof(long), exec.DescribeProtocol().Sends);
            Assert.Contains(typeof(Guid), exec.DescribeProtocol().Yields);

            object payload = Activator.CreateInstance(payloadType, tag)!;
            TypeId typeId = TypeId.FromType(payloadType);
            Workflow wf = new WorkflowBuilder(exec).WithOutputFrom(exec).Build();

            return (new WeakReference(execType), new WeakReference(payloadType), typeId, async () =>
            {
                await using StreamingRun run = await InProcessExecution.Lockstep.OpenStreamingAsync(wf);
                Assert.True(await run.TrySendMessageUntypedAsync(payload));
                string? result = null;
                await foreach (WorkflowEvent evt in run.WatchStreamAsync())
                {
                    if (evt is WorkflowOutputEvent outEvt)
                    {
                        result = outEvt.As<string>();
                    }
                }

                Assert.Equal(tag, result);
            }
            );
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        static async Task<(WeakReference ExecRef, WeakReference PayloadRef, TypeId PayloadId)> RunAndReleaseGenerationAsync(string assemblyName, string tag)
        {
            (WeakReference execRef, WeakReference payloadRef, TypeId payloadId, Func<Task>? runAsync) = CreateGeneration(assemblyName, tag);
            await runAsync();
            runAsync = null;
            return (execRef, payloadRef, payloadId);
        }
    }
#endif
}
