rootProject.name = "durable-graph"

include("trace-langgraph4j")
include("testkit")
include("store-postgres")
include("checkpoint-saver")
include("runner")
// Sets up a runner on Postgres in one call.
include("runner-postgres")
// Protects the dangerous tools of LangGraph4j's stock agent.
include("agent-tools")
include("adk-session")
include("graph-context")
// Compact, exact context for LangGraph4j's stock agent, over an ADK session.
include("managed-context")
// Reports metrics and spans to OpenTelemetry.
include("otel")
// Keeps large payloads and archived logs in Amazon S3 (or S3-compatible object storage).
include("blob-s3")
// Opt-in tests against a real model: see model-tests/README.md.
include("model-tests")

// Phase 1 spikes: throwaway-grade code that answers a design question.
include("spikes:langgraph4j")
include("spikes:adk")
// Compares LangGraph4j's own Postgres savers with ours under the chaos scenarios.
include("spikes:postgres-saver")

// The program the README starts with.
include("examples:quickstart")

// A worked example: a shop's refund desk that uses the library's features in one story.
include("examples:refund-desk")

// A second worked example: a customer and a travel agent, from requirements to booked plans.
include("examples:trip-planner")
