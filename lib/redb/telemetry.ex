defmodule Redb.Telemetry do
  @moduledoc """
  Events emitted through `:telemetry`. Install a handler with
  `:telemetry.attach_many(id, Redb.Telemetry.events(), &MyHandler.handle/4, config)`.
  Handlers run in the calling process, including in the writer. Keep them
  short and avoid re-entering Redb. No reporter is installed by the library.
  Direct calls select handlers at entry and deliver results on completion.
  Writer events select handlers separately at each observation. Subscriptions
  can change between calls without restarting the writer.

  All times use monotonic native units. Convert durations with
  `System.convert_time_unit(duration, :native, :microsecond)`.
  Each completion carries `count: 1`, `duration`, and metadata with
  `status` (`:ok`, `:missing` or `:error`) and `reason` (nil or an error atom).

    * `[:redb, :operation, :stop]` — one direct call tagged by `operation`.
    * `[:redb, :writer, :request, :stop]` — one logical put, delete or write.
      Includes validation and waiting through the batch result, independent
      of when the ticket is awaited. Only admitted requests have
      `queue_duration`, measured from publication to native write start.
    * `[:redb, :writer, :batch, :stop]` — one native write attempt with
      `requests`, `operations` (including checks), binary payload `bytes`
      and a `conditional` flag in metadata. Duration covers the native call.
    * `[:redb, :writer, :queue]` — a `depth`, `capacity`, `monotonic_time`
      snapshot after `action` of `:accepted` or `:released`. Depth includes
      in-flight requests. Concurrent producers can report out of order.
    * `[:redb, :writer, :overload]` — one queue snapshot with `count: 1`
      per full-queue rejection, also included in request errors.
    * `[:redb, :writer, :lost_reply]` — `count: 1` and `reason: :commit_unknown`
      when an awaiting caller observes writer death. A crash can interrupt
      instrumentation before or after a commit. Never infer durability from events.

  Writer metadata uses the configured local name or nil, except lost replies.
  Request and direct operation events include `operation`. No event contains
  paths, table names, keys, values, database handles or tickets.
  """

  @operation [:redb, :operation, :stop]
  @request [:redb, :writer, :request, :stop]
  @batch [:redb, :writer, :batch, :stop]
  @queue [:redb, :writer, :queue]
  @overload [:redb, :writer, :overload]
  @lost_reply [:redb, :writer, :lost_reply]

  @doc "All event names for use with `:telemetry.attach_many/4`."
  @spec events() :: [[atom()]]
  def events, do: [@operation, @request, @batch, @queue, @overload, @lost_reply]

  # The isolated soak harness toggles this only between drained windows.
  # Handler selection is left to Telemetry on every enabled call.
  @doc false
  def enabled?, do: :persistent_term.get({__MODULE__, :enabled}, true)

  @doc false
  def operation(operation, fun) do
    if enabled?(), do: timed(operation, fun), else: fun.()
  end

  defp timed(operation, fun) do
    # Select handlers once. An observed result is tagged so the fallback can
    # never execute a mutation twice, even if its return value is :unobserved.
    case :telemetry.execute_lazy(@operation, :unobserved, fn ->
           start = System.monotonic_time()
           result = fun.()
           duration = System.monotonic_time() - start
           {status, reason} = outcome(result)
           metadata = %{operation: operation, status: status, reason: reason}
           {{:observed, result}, {%{count: 1, duration: duration}, metadata}}
         end) do
      :unobserved -> fun.()
      {:observed, result} -> result
    end
  end

  @doc false
  def request(writer, operation, result, duration, queue_duration \\ nil) do
    :telemetry.execute_lazy(@request, fn ->
      measurements =
        if queue_duration do
          %{count: 1, duration: duration, queue_duration: queue_duration}
        else
          %{count: 1, duration: duration}
        end

      {status, reason} = outcome(result)
      metadata = %{operation: operation, writer: writer, status: status, reason: reason}
      {:ok, {measurements, metadata}}
    end)
  end

  @doc false
  def batch(writer, result, duration, requests, operations, bytes, conditional) do
    :telemetry.execute_lazy(@batch, fn ->
      measurements = %{
        count: 1,
        duration: duration,
        requests: requests,
        operations: operations,
        bytes: bytes
      }

      {status, reason} = outcome(result)
      metadata = %{conditional: conditional, writer: writer, status: status, reason: reason}
      {:ok, {measurements, metadata}}
    end)
  end

  @doc false
  def queue(writer, action, slots, capacity) do
    event = if action == :overloaded, do: @overload, else: @queue

    :telemetry.execute_lazy(event, fn ->
      # Shutdown can destroy the table between publication and sampling.
      depth =
        case :ets.info(slots, :size) do
          :undefined -> 0
          size -> size
        end

      sample = %{depth: depth, capacity: capacity, monotonic_time: System.monotonic_time()}

      if action == :overloaded do
        {:ok, {Map.put(sample, :count, 1), %{writer: writer, reason: :overloaded}}}
      else
        {:ok, {sample, %{writer: writer, action: action}}}
      end
    end)
  end

  @doc false
  def lost_reply do
    :telemetry.execute(@lost_reply, %{count: 1}, %{reason: :commit_unknown})
  end

  defp outcome({:error, reason}), do: {:error, reason}
  defp outcome(:missing), do: {:missing, nil}
  defp outcome(_), do: {:ok, nil}
end
