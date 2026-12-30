defmodule GravitonMQ.Runtime.AMQP10.BrokerPumpTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.AMQP10.Outcome
  alias GravitonMQ.Core.Outcome.Retire
  alias GravitonMQ.Runtime.AMQP10.{Broker, Connection, Queue}

  @credit %{messages: 1, bytes: 1024, max_message_bytes: 1024}
  @hint %{ready: 3, consumers: 2, adaptive: true, charge_limit: 2048}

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

  test "a blocked ticket retries only under soft pressure and keeps its original order" do
    config = %{
      max_pump_actions: 1,
      profile: :local_durable,
      publication_budgets: %{message_bytes: 1024}
    }

    queue = self()
    key = {self(), 1, {"publisher", :receiver}}
    ticket = {key, make_ref(), 77, {:publisher, {0, 77}}}
    deadline = System.monotonic_time(:millisecond) + 5_000

    for {space, bytes, closing, retry?} <- [
          {1, 1024, nil, true},
          {0, 1024, nil, false},
          {1, 1023, nil, false},
          {1, 1024, :closing, false}
        ] do
      {:ok, shell, _} = Broker.init(fn -> {config, self()} end)
      state = data(shell)
      status = %{ready: 2, consumers: 1, free_messages: space, free_bytes: bytes}
      batch = %{token: make_ref(), keys: [ticket], status: status, again: nil}
      row = {key, :unread, {queue, {true, deadline}, ticket}}
      :ets.insert(state.routes, row)

      state = %{
        state
        | status_batches: %{queue => batch},
          connections: %{self() => %{closing: closing}},
          consumer_progress: %{queue => deadline}
      }

      :ets.insert(shell.table, {:state, state})
      assert {:noreply, ^shell} = Broker.handle_info({:pump_status, queue, batch.token}, shell)
      assert is_reference(data(shell).retry_timer) == retry?
      assert data(shell).status_batches == %{}
      assert :ets.lookup(state.routes, key) == [row]
    end
  end

  test "an accepted delivery gets one optional claim, a deferral rejoins the ordered wave" do
    shell = settled_sender(@hint, %Outcome.Accepted{}, @credit)
    run_pump(shell)
    assert {:claim_in_group, "reader", 1, :first} = request(:deferred)
    assert data(shell).requests.size == 2

    # Process settlement and exhaust its scheduled wave while the optional
    # claim still owns queue_ref. Only the deferral can wake the route now.
    reply(shell)
    run_pump(shell)
    assert data(shell).requests.size == 1
    reply(shell)
    assert data(shell).requests.size == 0
    run_pump(shell)
    assert :pump_status = request(@hint)
    reply(shell)
    assert {:claim, "reader", 1, 1, 2048} = request({:ok, []})
    reply(shell)
    assert data(shell).request_timers == %{}
    refute_received :pump
  end

  test "a grouped delivery rechecks credit and cannot chain another optional claim" do
    shell = settled_sender(@hint, %Outcome.Accepted{}, @credit)
    run_pump(shell)
    assert {:claim_in_group, "reader", 1, :first} = request(delivery(:second))
    [owner] = Map.keys(data(shell).connections)
    send(owner, {:credit, %{messages: 0, bytes: 0}})
    reply(shell)
    reply(shell)
    refute_received {:command, _}
    send(owner, {:credit, @credit})
    run_pump(shell)
    finish_transfer(shell, %Outcome.Accepted{})
    assert {:settle, "reader", 1, :second, %Retire{}} = request(:ok)
    run_pump(shell)
    assert data(shell).requests.size == 1
    reply(shell)
  end

  test "sparse queues, fast syncs and releases wait for settlement" do
    for {hint, outcome} <- [
          {%{@hint | ready: 2}, %Outcome.Accepted{}},
          {%{@hint | adaptive: false}, %Outcome.Accepted{}},
          {@hint, %Outcome.Released{}}
        ] do
      shell = settled_sender(hint, outcome, @credit)
      run_pump(shell)
      assert data(shell).requests.size == 1
      reply(shell)
      assert_received :pump
    end
  end

  test "zero credit, drain and a busy Connection prevent speculative claims" do
    for capacity <- [%{messages: 0, bytes: 0}, Map.put(@credit, :drain_token, make_ref()), :busy] do
      shell = settled_sender(@hint, %Outcome.Accepted{}, capacity)
      run_pump(shell)
      assert data(shell).requests.size == 1
      assert is_reference(data(shell).retry_timer) == (capacity == :busy)
      reply(shell)
      assert_received :pump
    end
  end

  # Drive the real Manager callbacks and exchange protocol. The test process
  # receives queue requests so it controls exactly when each reply is handled.
  defp settled_sender(hint, outcome, capacity) do
    config = %{max_pump_actions: 1, profile: :local_durable}
    {:ok, shell, _} = Broker.init(fn -> {config, self()} end)
    state = data(shell)
    table = :ets.new(:exchange, [:public])
    :ets.insert(table, {:credits, 0, 0})
    handle = %{pid: self(), table: table, max_entries: 1, max_bytes: 4096}
    owner = start_supervised!({Task, fn -> capacities(@credit) end}, id: make_ref())
    manager = self()
    queue = start_supervised!({Task, fn -> requests(manager) end}, id: make_ref())
    key = {owner, 1, {"link", :sender}}

    route = %{
      key: key,
      token: make_ref(),
      queue: queue,
      phase: :active,
      role: :sender,
      consumer: "reader",
      generation: 1,
      recovery: nil,
      busy: nil,
      queue_ref: nil,
      credit_order: nil,
      pending_delivery: nil,
      overlap: nil,
      settling: 0,
      transfers: %{},
      replay: []
    }

    :ets.insert(state.routes, {key, route, :direct})

    state = %{
      state
      | anchors: %{queue => self()},
        exchanges: %{queue => table},
        connections: %{owner => %{closing: nil, handle: handle}}
    }

    :ets.insert(shell.table, {:state, state})
    pump(shell, %{})
    assert :pump_status = request(hint)
    reply(shell)
    assert {:claim, "reader", 1, 1, 2048} = request(delivery(:first))
    reply(shell)
    finish_transfer(shell, outcome)
    assert {:settle, "reader", 1, :first, _} = request(:ok)

    if capacity == :busy do
      # Reuse a busy observation from the same wave without a real timeout.
      :ets.insert(shell.table, {:state, %{data(shell) | pump_busy: MapSet.new([owner])}})
    else
      send(owner, {:credit, capacity})
    end

    shell
  end

  # A send_request alias must monitor a different process.
  defp requests(manager) do
    receive do
      {:"$gen_call", _, {:execute, _, _}} = message ->
        send(manager, message)
        requests(manager)
    end
  end

  defp capacities(capacity) do
    # Capacity updates and queries come from one sender in mailbox order.
    receive do
      {:credit, next} ->
        capacities(next)

      {:"$gen_call", from, {:capacity, 1, {"link", :sender}}} ->
        GenServer.reply(from, capacity)
        capacities(capacity)
    end
  end

  defp finish_transfer(shell, outcome) do
    [{owner, %{handle: %{table: table}}}] = Map.to_list(data(shell).connections)
    assert_receive {:command, token}

    assert {:ok, {:command, ref, {:session, 1, {:send, _, _, _}}}} =
             Connection.take_event(table, token)

    :ets.insert(table, [{:credits, 1, 0}, {token, 0, {:operation, ref, {:ok, outcome}}}])
    event = {:amqp10_endpoint_event, owner, table, token}
    assert {:noreply, ^shell} = Broker.handle_info(event, shell)
  end

  defp delivery(id) do
    message = %{encoded_content: <<0, 0x53, 0x75, 0xA0, 1, 42>>, index: %{expires_at: nil}}
    {:ok, [{%{id: id}, message, %{failure_count: 0, mutations: []}}]}
  end

  defp request(result) do
    assert_receive {:"$gen_call", from, {:execute, table, token}}, 1_000
    [{^token, {:request, message}}] = :ets.take(table, token)
    :ets.insert(table, {token, {:result, result}})
    GenServer.reply(from, :ok)
    message
  end

  defp run_pump(shell) do
    assert_received :pump
    assert {:noreply, ^shell} = Broker.handle_info(:pump, shell)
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
