# Microsoft.Agents.AI.Workflows.Unofficial (1.28.0.2)

> **Source Code:** <https://github.com/zgf/agent-framework/tree/release/1.28.0-protocol-cache> (tag [`v1.28.0.2-unofficial`](https://github.com/zgf/agent-framework/tree/v1.28.0.2-unofficial))
> **Upstream Base:** [`microsoft/agent-framework` tag `dotnet-1.28.0`](https://github.com/microsoft/agent-framework/releases/tag/dotnet-1.28.0) (`924a6e50ec0336f3c965ee8b1151c54085888b6e`)

Unofficial performance-patched build of `Microsoft.Agents.AI.Workflows` `1.28.0` (retaining identical `Microsoft.Agents.AI.Workflows` `1.28.0.0` assembly identity and `TypeId` serialization contracts) with `InProcessExecutionEnvironment.WithLifecycleEvents(bool)`, cached protocol member attributes, `Type`-keyed `MessageRouter` dispatch, cached `TypeId.FromType`, and fast-path `EnsureExecutorAsync`.

---

# About Microsoft Agent Framework

Microsoft Agent Framework is a comprehensive .NET library for building, orchestrating, and deploying AI agents and multi-agent workflows. The framework provides everything from simple chat agents to complex multi-agent systems with graph-based orchestration capabilities.

## Key Features

- **Multi-Agent Orchestration**: Coordinate multiple agents using sequential, concurrent, group chat, and handoff patterns
- **Graph-based Workflows**: Connect agents and functions with streaming, checkpointing, and human-in-the-loop capabilities, with both imperative or declarative workflow support
- **Multiple Provider Support**: Seamlessly integrate with various LLM providers with more being added continuously
- **Extensible Middleware**: Flexible request/response processing with custom pipelines and exception handling
- **Built-in Observability**: OpenTelemetry integration for distributed tracing, monitoring, and debugging
- **Cross-Platform**: Compatible with .NET 8.0, .NET Standard 2.0, and .NET Framework for broad deployment options

Whether you're building simple AI assistants or complex multi-agent systems, Microsoft Agent Framework provides the tools and abstractions needed to create robust, scalable AI applications in .NET.

# Getting Started ⚡

- Learn more at the [documentation site](https://learn.microsoft.com/agent-framework/overview/agent-framework-overview).
- Join the [Discord community](https://discord.gg/b5zjErwbQM).
- Follow the team on [Semantic Kernel blog](https://devblogs.microsoft.com/semantic-kernel/).
- Check out the [GitHub repository](https://github.com/microsoft/agent-framework) for the latest updates.
