rootProject.name = "durable-graph"

include("trace-langgraph4j")
include("testkit")
include("store-postgres")
include("checkpoint-saver")

// Phase 1 spikes: throwaway-grade code that answers a design question.
include("spikes:langgraph4j")
include("spikes:adk")
