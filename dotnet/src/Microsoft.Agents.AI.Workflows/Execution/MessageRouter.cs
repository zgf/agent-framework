// Copyright (c) Microsoft. All rights reserved.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Microsoft.Shared.Diagnostics;
using CatchAllF =
    System.Func<
        Microsoft.Agents.AI.Workflows.PortableValue, // message
        Microsoft.Agents.AI.Workflows.IWorkflowContext, // context
        System.Threading.CancellationToken, // cancellation
        System.Threading.Tasks.ValueTask<Microsoft.Agents.AI.Workflows.Execution.CallResult>
    >;
using MessageHandlerF =
    System.Func<
        object, // message
        Microsoft.Agents.AI.Workflows.IWorkflowContext, // context
        System.Threading.CancellationToken, // cancellation
        System.Threading.Tasks.ValueTask<Microsoft.Agents.AI.Workflows.Execution.CallResult>
    >;

namespace Microsoft.Agents.AI.Workflows.Execution;

internal sealed class MessageRouter
{
    private readonly Type[] _interfaceHandlers;
    private readonly ConcurrentDictionary<Type, MessageHandlerF> _typedHandlers;
    private readonly ConcurrentDictionary<TypeId, Type> _runtimeTypeMap;
    private readonly CatchAllF? _catchAllFunc;

    internal MessageRouter(Dictionary<Type, MessageHandlerF> handlers, HashSet<Type> outputTypes, CatchAllF? catchAllFunc)
    {
        Throw.IfNull(handlers);

        int capacity = Math.Max(4, handlers.Count);
        this._typedHandlers = new(concurrencyLevel: 1, capacity: capacity);
        this._runtimeTypeMap = new(concurrencyLevel: 1, capacity: capacity);

        List<Type>? interfaceHandlers = null;
        foreach (KeyValuePair<Type, MessageHandlerF> kvp in handlers)
        {
            Type type = kvp.Key;
            this._typedHandlers[type] = kvp.Value;
            this._runtimeTypeMap[TypeId.FromType(type)] = type;

            if (type.IsInterface)
            {
                (interfaceHandlers ??= []).Add(type);
            }
        }

        this._interfaceHandlers = interfaceHandlers?.ToArray() ?? [];
        this._catchAllFunc = catchAllFunc;

        this.IncomingTypes = [.. handlers.Keys];
        this.DefaultOutputTypes = outputTypes;
    }

    public HashSet<Type> IncomingTypes { get; }

    [MemberNotNullWhen(true, nameof(_catchAllFunc))]
    internal bool HasCatchAll => this._catchAllFunc is not null;

    public bool CanHandle(object message) => this.CanHandle(Throw.IfNull(message).GetType());
    public bool CanHandle(Type candidateType) => this.HasCatchAll || this.FindHandler(candidateType) is not null;

    public HashSet<Type> DefaultOutputTypes { get; }

    private MessageHandlerF? FindHandler(Type messageType)
    {
        if (messageType is null)
        {
            return null;
        }

        if (this._typedHandlers.TryGetValue(messageType, out MessageHandlerF? exact))
        {
            return exact;
        }

        for (Type? candidateType = messageType; candidateType is not null; candidateType = candidateType.BaseType)
        {
            if (candidateType != messageType &&
                this._typedHandlers.TryGetValue(candidateType, out MessageHandlerF? handler))
            {
                this.CacheDerivedHandler(messageType, handler);
                return handler;
            }

            foreach (Type interfaceType in this._interfaceHandlers)
            {
                if (interfaceType.IsAssignableFrom(candidateType) &&
                    this._typedHandlers.TryGetValue(interfaceType, out handler))
                {
                    this.CacheDerivedHandler(messageType, handler);
                    return handler;
                }
            }
        }

        return null;
    }

    private void CacheDerivedHandler(Type messageType, MessageHandlerF handler)
    {
        _ = this._typedHandlers.TryAdd(messageType, handler);
        if (!messageType.ContainsGenericParameters)
        {
            _ = this._runtimeTypeMap.TryAdd(TypeId.FromType(messageType), messageType);
        }
    }

    public async ValueTask<CallResult?> RouteMessageAsync(object message, IWorkflowContext context, bool requireRoute = false, CancellationToken cancellationToken = default)
    {
        Throw.IfNull(message);

        CallResult? result = null;

        PortableValue? portableValue = message as PortableValue;
        if (portableValue != null &&
            this._runtimeTypeMap.TryGetValue(portableValue.TypeId, out Type? runtimeType))
        {
            // If we found a runtime type, we can use it
            message = portableValue.AsType(runtimeType) ?? message;
        }

        try
        {
            MessageHandlerF? handler = this.FindHandler(message.GetType());
            if (handler != null)
            {
                result = await handler(message, context, cancellationToken).ConfigureAwait(false);
            }
            else if (this.HasCatchAll)
            {
                portableValue ??= new PortableValue(message);

                result = await this._catchAllFunc(portableValue, context, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception e)
        {
            result = CallResult.RaisedException(wasVoid: true, e);
        }

        return result;
    }
}
