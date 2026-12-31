Code.require_file("fairness.exs", __DIR__)
Code.require_file("observation.exs", __DIR__)

defmodule GravitonMQBench.Publications do
  @moduledoc false
  alias GravitonMQ.AMQP10.Outcome
  alias GravitonMQBench.{Fairness, Observation, TransferTiming}

  defmodule PublicationFailure do
    defexception [:message, :category, :elapsed_us]
  end

  def verify_drained!(opts, row, status) do
    expected = if opts.adaptive, do: {:adaptive, opts.publish_window}, else: :default

    unless status.setting == expected and status.pending == 0 and status.queued == 0 and
             status.unsettled == 0 and status.refusals == row.admission.rejections and
             row.admission.attempts == row.count + status.refusals do
      raise "publisher #{row.index} client window does not reconcile after drain"
    end

    :ok
  end

  def submit(state, started) do
    sequence = state.count + 1
    if sequence > 0xFFFFFFFF, do: raise("publisher sequence exhausted")
    payload = <<state.index::16, sequence::32, started::signed-64, state.padding::binary>>
    result = state.publish.(payload, sequence)
    offered = state.offered + if(started >= state.window_start, do: 1, else: 0)
    {%{state | count: sequence, offered: offered}, result}
  end

  # Closed loop: fill up to K, retaining at most one unadmitted request.
  # An offer and its timeout start before encoding. Only a local refusal
  # without an operation reference is retryable.
  def run(state, client, opts, table, clock \\ fn -> System.monotonic_time(:microsecond) end) do
    state
    |> Map.merge(%{
      client: client,
      opts: opts,
      clock: clock,
      timing: TransferTiming.register(table, client),
      admission: %{attempts: 0, rejections: 0, deferred: 0, peak: 0, occupancy_us: 0}
    })
    |> fill(%{})
  end

  defp fill(state, pending) do
    now = state.clock.()

    cond do
      now < state.window_end and map_size(pending) < state.opts.publish_window ->
        {state, send_message} = submit(state, now)
        attempt(state, pending, {now, send_message}, false)

      pending == %{} ->
        state

      true ->
        await(state, pending, nil)
    end
  end

  defp remaining_ms(state, started, now) do
    remaining = state.opts.publish_timeout_ms * 1000 - (now - started)

    if remaining <= 0 do
      raise PublicationFailure,
        message: "publication timed out before admission",
        category: :admission_timeout,
        elapsed_us: now - started
    end

    div(remaining + 999, 1000)
  end

  defp attempt(state, pending, {started, send_message} = offer, retry?) do
    admitted = state.clock.()
    timeout = remaining_ms(state, started, admitted)
    stats = %{state.admission | attempts: state.admission.attempts + 1}

    case send_message.(timeout) do
      {:ok, ref} ->
        pending = Map.put(pending, ref, {started, admitted})
        stats = %{stats | peak: max(stats.peak, map_size(pending))}
        timing = TransferTiming.enqueue(state.timing, ref)
        fill(%{state | admission: stats, timing: timing}, pending)

      {:error, :backpressure} when state.opts.adaptive and map_size(pending) > 0 ->
        stats = %{
          stats
          | rejections: stats.rejections + 1,
            deferred: stats.deferred + if(retry?, do: 0, else: 1)
        }

        await(%{state | admission: stats}, pending, offer)

      {:error, :backpressure} ->
        raise PublicationFailure,
          message: "backpressure without an adaptive in-flight operation",
          category: :unexpected_backpressure,
          elapsed_us: state.clock.() - started

      result ->
        failed(result, state.clock.() - started)
    end
  end

  # A Transfer or timing sample does not free a slot. Retry only after a
  # completion, even during drain. Never replace a deferred payload or tag.
  defp await(%{client: client} = state, pending, blocked) do
    timeout =
      case blocked do
        nil -> state.opts.publish_timeout_ms + 5_000
        {started, _} -> remaining_ms(state, started, state.clock.())
      end

    receive do
      {:bench_transfer, ^client, at} ->
        timing = TransferTiming.transfer(state.timing, at)
        await(%{state | timing: timing}, pending, blocked)

      {:bench_publication, ^client, times} ->
        timing = TransferTiming.publication(state.timing, times)
        await(%{state | timing: timing}, pending, blocked)

      {:graviton_mq, ^client, {:operation, ref, {:ok, %Outcome.Accepted{}}}} ->
        finished = state.clock.()
        {{started, admitted}, pending} = Map.pop!(pending, ref)

        timing =
          TransferTiming.complete(
            state.timing,
            ref,
            started,
            admitted,
            finished,
            state.window_start
          )

        overlap = min(finished, state.window_end) - max(admitted, state.window_start)
        stats = %{state.admission | occupancy_us: state.admission.occupancy_us + max(0, overlap)}
        state = Fairness.accepted(%{state | timing: timing, admission: stats}, started, finished)

        if blocked, do: attempt(state, pending, blocked, true), else: fill(state, pending)

      {:graviton_mq, ^client, {:operation, ref, result}} ->
        {started, _} = Map.fetch!(pending, ref)
        failed(result, state.clock.() - started)

      {:graviton_mq, ^client, {:disconnected, reason}} ->
        raise "publisher disconnected: #{inspect(reason)}"
    after
      timeout ->
        if blocked do
          {started, _} = blocked

          raise PublicationFailure,
            message: "publication timed out before admission",
            category: :admission_timeout,
            elapsed_us: state.clock.() - started
        else
          raise "sender operation timed out"
        end
    end
  end

  defp failed(result, elapsed) do
    raise PublicationFailure,
      message: "publication failed: #{inspect(result)}",
      category: Observation.publication_category(result),
      elapsed_us: elapsed
  end
end
