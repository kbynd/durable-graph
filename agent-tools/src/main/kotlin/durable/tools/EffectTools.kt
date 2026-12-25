package durable.tools

import dev.langchain4j.agent.tool.ToolExecutionRequest
import dev.langchain4j.agent.tool.ToolSpecification
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.exception.ToolArgumentsException
import dev.langchain4j.exception.ToolExecutionException
import dev.langchain4j.invocation.InvocationContext
import dev.langchain4j.invocation.InvocationParameters
import dev.langchain4j.service.tool.DefaultToolExecutor
import dev.langchain4j.service.tool.ToolExecutionResult
import dev.langchain4j.service.tool.ToolExecutor
import durable.runner.Effect
import durable.runner.EffectNotPerformed
import durable.runner.EffectResolution
import durable.runner.effect
import durable.saver.EventLogCheckpointSaver
import durable.trace.TraceSteps
import durable.trace.langgraph4j.idempotencyKey
import durable.trace.langgraph4j.withIdempotencyKey
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.Command
import org.bsc.langgraph4j.agent.ToolResponseBuilder.COMMAND_RESULT
import org.bsc.langgraph4j.agentexecutor.AgentExecutor
import org.bsc.langgraph4j.hook.EdgeHook
import org.bsc.langgraph4j.langchain4j.tool.LC4jToolService
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.atomic.AtomicReference

private const val STEP = "durable.toolStep"
private const val KEY = "durable.idempotencyKey"

/** What a tool returned, as recorded: its text, and the state update and next node it asked for, if any. */
private const val RESULT = "result"
private const val UPDATE = "update"
private const val GOTO = "goto"

/**
 * Adds the `@Tool` methods of [tools] to the agent, each of which does something that must not be
 * done twice, such as paying or sending a message. Each call is written to the run's log before
 * and after it, as [effect] does for a node: a run that is taken over by another worker uses the
 * recorded result, and never repeats a call by itself when the log cannot say whether it happened.
 *
 * [effects] says how each tool is protected, by tool name. It must name every tool of [tools] and
 * no other, so that none is left unprotected by a misspelt name. Keep harmless tools, such as
 * searches, in another object and add them with `toolsFromObject`.
 *
 * **Errors.** LangGraph4j's agent tells the model of a tool that threw, and the model may then ask
 * for the same work again. A tool added here fails the run instead, as its [Effect] says, unless
 * it returned: so return what the model should hear, such as "the card was declined". Throw
 * [EffectNotPerformed] if nothing happened and the call is to be tried again by [Effect.retry].
 * Anything else that is thrown leaves the outcome unknown. Arguments the tool cannot take count
 * as nothing having happened.
 *
 * **The key.** Give the tool a parameter of type [InvocationParameters] and send its
 * [toolIdempotencyKey] to the system that does the work.
 *
 * **What it does not do.** The model can still ask for the same work twice, in one message or in
 * two: each is a call of its own. Limits such as "one refund per order" belong in the tool.
 *
 * The graph must be compiled with [saver] and run by a [durable.runner.Runner]. No tracing is
 * needed. Leave these tools out of [durable.runner.RunnerSettings.effects], which lists nodes.
 */
public fun AgentExecutor.Builder.effectTools(
    saver: EventLogCheckpointSaver<AgentExecutor.State>,
    tools: Any,
    effects: Map<String, Effect>,
): AgentExecutor.Builder {
    // LangGraph4j's own reading of the object, so that names and schemas are the same as with toolsFromObject.
    val found = LC4jToolService.builder().toolsFromObject(tools).toolMap()
    val names = found.keys.map { it.name() }.toSet()
    require(names.isNotEmpty()) { "${tools.javaClass.name} has no @Tool methods" }
    require(names == effects.keys) {
        "effects must name every tool of ${tools.javaClass.simpleName}: missing ${names - effects.keys}, unknown ${effects.keys - names}"
    }
    found.forEach { (specification, executor) ->
        val method = (executor as DefaultToolExecutor).originalMethod()
        // The stock executor turns what the tool throws into text; this one throws it.
        val throwing = DefaultToolExecutor.builder().`object`(tools).originalMethod(method).methodToInvoke(method)
            .wrapToolArgumentsExceptions(true).propagateToolExecutionExceptions(true).build()
        effectTool(saver, specification, throwing, effects.getValue(specification.name()))
    }
    return this
}

/**
 * Adds one tool that does something that must not be done twice, such as one of an MCP server:
 * see [effectTools]. An [executor] that reports an error (`isError`) without throwing leaves the
 * outcome unknown too. One that returns an error as ordinary text is taken to have succeeded.
 */
public fun AgentExecutor.Builder.effectTool(
    saver: EventLogCheckpointSaver<AgentExecutor.State>,
    specification: ToolSpecification,
    executor: ToolExecutor,
    effect: Effect,
): AgentExecutor.Builder {
    tool(specification, EffectTool(saver, specification.name(), executor, effect))
    // A tool is not told which run it is in, so the step is handed to it with the state it gets.
    addExecuteToolsHook(
        EdgeHook.WrapCall { _, state, config, action ->
            val step = ToolStep(config, state.messages().size, (state.lastMessage().orElse(null) as? AiMessage)?.toolExecutionRequests().orEmpty())
            try {
                action.apply(AgentExecutor.State(state.data() + (STEP to step)), config)
            } catch (e: Exception) {
                CompletableFuture.failedFuture(e)
            }
        },
    )
    return this
}

/** The key to send with a protected tool's work: the same each time this call is made again, and no other call's. */
public fun InvocationParameters.toolIdempotencyKey(): String =
    checkNotNull(get<String>(KEY)) { "no idempotency key: the tool was not added with effectTools or effectTool" }

/**
 * For [durable.runner.Runner.resolveEffect], when a person has found that a tool's work did happen:
 * the run goes on as if the tool had returned [result], which the model is told.
 */
public fun toolDone(result: String): EffectResolution.Done = EffectResolution.Done(mapOf(RESULT to result))

/** The agent's step that calls tools: [messages] is how many messages came before it, and [requests] what the model asked for. */
private class ToolStep(val config: RunnableConfig, val messages: Int, val requests: List<ToolExecutionRequest>) {
    /**
     * Not the model's own call id alone: some models leave it out or start again at each message,
     * and two payments must never share a key.
     */
    fun key(request: ToolExecutionRequest): String {
        val index = requests.indexOfFirst { it === request }
        check(index >= 0) { "tool ${request.name()} was called with a request the model did not make" }
        val run = config.threadId().orElseThrow { IllegalStateException("a protected tool needs a thread id") }
        val id = request.id()?.replace('\n', ' ').orEmpty()
        return TraceSteps.idempotencyKey(run, "tool:${request.name()}#$messages.$index:$id")
    }
}

private class EffectTool(
    private val saver: EventLogCheckpointSaver<AgentExecutor.State>,
    private val name: String,
    private val executor: ToolExecutor,
    private val effect: Effect,
) : ToolExecutor {
    override fun execute(request: ToolExecutionRequest, memoryId: Any?): String =
        throw UnsupportedOperationException("protected tool $name can only be called by the agent it was added to")

    override fun executeWithContext(request: ToolExecutionRequest, context: InvocationContext): ToolExecutionResult {
        val given = context.invocationParameters().asMap()
        val step = checkNotNull(given[STEP] as? ToolStep) { "protected tool $name can only be called by the agent it was added to" }
        @Suppress("UNCHECKED_CAST")
        val command = given[COMMAND_RESULT] as AtomicReference<Command?>

        val call = AsyncNodeActionWithConfig<AgentExecutor.State> { _, config ->
            val key: String = config.idempotencyKey().orElseThrow()
            val own: InvocationContext = InvocationContext.builder().chatMemoryId(context.chatMemoryId())
                .invocationParameters(InvocationParameters.from(given - STEP + (KEY to key))).build()
            val text = call(request, own)
            val asked = command.get()
            CompletableFuture.completedFuture(
                buildMap {
                    put(RESULT, text)
                    asked?.update()?.takeIf { it.isNotEmpty() }?.let { put(UPDATE, it) }
                    asked?.gotoNodeSafe()?.orElse(null)?.let { put(GOTO, it) }
                },
            )
        }
        val done = try {
            saver.effect(name, effect, call).apply(AgentExecutor.State(emptyMap()), step.config.withIdempotencyKey(step.key(request))).join()
        } catch (e: CompletionException) {
            throw e.cause ?: e
        }
        // Again when the call was made just now: the result is the same as the one a later worker reads.
        @Suppress("UNCHECKED_CAST")
        val update = done[UPDATE] as Map<String, Any>?
        if (update != null || GOTO in done) command.set(Command(done[GOTO] as String?, update))
        val text = checkNotNull(done[RESULT] as? String) { "the outcome of tool $name was given without its text: use toolDone(...)" }
        return ToolExecutionResult.builder().resultText(text).build()
    }

    private fun call(request: ToolExecutionRequest, context: InvocationContext): String {
        val result = try {
            executor.executeWithContext(request, context)
        } catch (e: ToolArgumentsException) {
            throw EffectNotPerformed("the model gave tool $name arguments it cannot take: ${e.message}", e)
        } catch (e: ToolExecutionException) {
            throw e.cause ?: e
        }
        check(!result.isError) { "tool $name reported an error: ${result.resultText()}" }
        return result.resultText().orEmpty()
    }
}
