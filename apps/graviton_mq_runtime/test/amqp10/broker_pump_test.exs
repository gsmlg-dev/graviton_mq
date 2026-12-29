defmodule GravitonMQ.Runtime.AMQP10.BrokerPumpTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.Runtime.AMQP10.{Broker, Queue}

  test "overlapping waves retry only the queue still draining its status batch" do
    config = %{max_pump_actions: 1, queue_options: [], max_connections: 2}
    busy = start_supervised!({Queue, {config, "busy"}})
    quiet = start_supervised!({Queue, {config, "quiet"}})
    exchanges = Map.new([busy, quiet], &{&1, :ets.new(:exchange, [:public])})
    {:ok, shell, _} = Broker.init(fn -> {config, self()} end)
    state = data(shell)
    :ets.insert(shell.table, {:state, %{state | anchors: exchanges, exchanges: exchanges}})

    # Drive the Manager callbacks in a fixed order with real queue replies.
    # The consumers have detached since their tickets were collected.
    pump(shell, %{busy => MapSet.new([ticket(1), ticket(2)]), quiet => MapSet.new([ticket(3)])})
    reply(shell)
    reply(shell)
    assert Map.keys(data(shell).status_batches) == [busy]

    busy_keys = MapSet.new([ticket(4), ticket(5)])
    pump(shell, %{busy => busy_keys, quiet => MapSet.new([ticket(6)])})
    assert Map.keys(data(shell).status_waiters) == [quiet]
    reply(shell)
    finish_slice(shell, busy)

    assert data(shell).status_waiters == %{busy => busy_keys}
    reply(shell)
    finish_slice(shell, busy)
    assert data(shell).status_waiters == %{}
    assert data(shell).status_batches == %{}
    assert data(shell).request_timers == %{}
    refute_received :pump
    refute_received {:pump_status, _, _}
  end

  defp data(shell), do: :ets.lookup_element(shell.table, :state, 2)

  defp ticket(id), do: {{self(), 1, {id, :sender}}, make_ref(), nil, {:consumer, id}}

  defp pump(shell, wave) do
    state = %{data(shell) | pump_scheduled: true, wave_waiters: wave}
    :ets.insert(shell.table, {:state, state})
    assert {:noreply, ^shell} = Broker.handle_info(:pump, shell)
  end

  defp reply(shell) do
    assert_receive {_, :ok} = response, 1_000
    assert {:noreply, ^shell} = Broker.handle_info(response, shell)
  end

  defp finish_slice(shell, queue) do
    assert_receive {:pump_status, ^queue, _} = continuation
    assert {:noreply, ^shell} = Broker.handle_info(continuation, shell)
  end
end
