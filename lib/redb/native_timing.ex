defmodule Redb.NativeTiming do
  @moduledoc false
  alias Redb.Native

  # Diagnostic switch for an isolated VM. Orthogonal to the ordinary
  # Telemetry modes so even the control gets identical sampling.
  @switch {__MODULE__, :read_interval}
  @event [:redb, :nif, :stop]
  def event, do: @event

  def with_timing(interval, fun) when is_integer(interval) and interval > 0 do
    nil = :persistent_term.get(@switch, nil)
    :persistent_term.put(@switch, interval)

    try do
      fun.()
    after
      :persistent_term.erase(@switch)
    end
  end

  for {op, arity} <- [open: 3, close: 1, get_many: 2, scan: 3, batch_info: 1, write: 2] do
    args = Macro.generate_arguments(arity, __MODULE__)
    timed = :"timed_#{op}"

    def unquote(op)(unquote_splicing(args)) do
      if sample?(unquote(op), :persistent_term.get(@switch, nil)) do
        start = System.monotonic_time(:nanosecond)
        reply = Native.unquote(timed)(unquote_splicing(args))
        stop = System.monotonic_time(:nanosecond)
        report(unquote(op), start, reply, stop)
      else
        Native.unquote(op)(unquote_splicing(args))
      end
    end
  end

  defp sample?(_, nil), do: false
  defp sample?(_, 1), do: true

  defp sample?(:get_many, interval) do
    left = Process.get(@switch, interval) - 1
    Process.put(@switch, if(left == 0, do: interval, else: left))
    left == 0
  end

  defp sample?(_, _), do: true

  defp report(:write, start, {result, entered, finished, details}, stop) do
    measurements = write_phases(phases(start, entered, finished, stop), details)
    emit(:write, result, measurements)
  end

  defp report(op, start, {result, entered, finished}, stop) do
    emit(op, result, phases(start, entered, finished, stop))
  end

  defp emit(op, result, measurements) do
    status = if match?({:error, _}, result), do: :error, else: :ok
    :telemetry.execute(@event, measurements, %{operation: op, status: status})
    result
  end

  def write_phases(%{native_ns: native} = phases, {tx, commit, ts, cs, tn, cn, attempted})
      when ts >= 0 and ts <= tx and cs >= 0 and cs <= commit and tx + commit <= native and
             (tn > 0 or ts == 0) and (cn > 0 or cs == 0) and
             (attempted or (commit == 0 and cn == 0)) do
    Map.put(phases, :write, %{
      transaction_ns: tx,
      commit_ns: commit,
      transaction_sync_ns: ts,
      commit_sync_ns: cs,
      transaction_syncs: tn,
      commit_syncs: cn,
      commit_attempted: attempted
    })
  end

  def write_phases(_, _), do: %{invalid: 1}

  def phases(a, b, c, d) when a <= b and b <= c and c <= d do
    %{dispatch_ns: b - a, native_ns: c - b, return_ns: d - c, total_ns: d - a}
  end

  def phases(_, _, _, _), do: %{invalid: 1}
end
