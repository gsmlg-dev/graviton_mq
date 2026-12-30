defmodule GravitonMQ.Runtime.AMQP10.LeasePersistenceTest do
  use ExUnit.Case, async: false
  @moduletag :tmp_dir
  @moduletag :capture_log

  alias GravitonMQ.Core.{Message, MessageId}
  alias GravitonMQ.Queue.Machine
  alias GravitonMQ.Runtime.AMQP10.{Persistence, Terminus}
  alias GravitonMQ.Storage.WAL

  @address "orders"
  @options [max_messages: 128, max_message_bytes: 4096, max_bytes: 262_144]

  setup %{tmp_dir: dir} do
    Process.flag(:trap_exit, true)

    config = %{
      directory: dir,
      stream_id: "lease-broker",
      max_record_bytes: 8192,
      max_log_bytes: 1_048_576,
      fault_injector: nil
    }

    {:ok, config: config}
  end

  test "open syncs one deadline for an active lease and never renews suspended leases",
       %{config: config} do
    active = consumer(1)
    suspended = consumer(2)
    expired = consumer(3)
    ordinary = consumer(4)
    deadline = System.system_time(:millisecond) + 45_000
    {p, initial} = open(config)

    {before, events} =
      apply_all(initial, [
        enqueue(1),
        enqueue(2),
        enqueue(3),
        enqueue(4),
        enqueue(5),
        {:register_consumer, :op, active, 1},
        {:lease_deadline, :op, active, 1, nil},
        {:claim, :op, active, 1, 2, 4096},
        {:register_consumer, :op, suspended, 2},
        {:lease_deadline, :op, suspended, 2, deadline},
        {:claim, :op, suspended, 2, 1, 4096},
        {:register_consumer, :op, expired, 3},
        {:claim, :op, expired, 3, 1, 4096},
        {:lease_deadline, :op, expired, 3, 0},
        # A registration without a deadline event has no durable ownership.
        {:register_consumer, :op, ordinary, 4},
        {:claim, :op, ordinary, 4, 1, 4096}
      ])

    assert {:ok, p} = Persistence.commit(p, events, initial, before)
    Persistence.close(p)

    started = System.system_time(:millisecond)
    {after_boot, restored} = open(config)
    assert restored.consumers == %{active => 1, suspended => 2}
    assert restored.lease_deadlines[suspended] == deadline
    assert restored.lease_deadlines[active] >= started + 30_000
    assert restored.lease_deadlines[active] <= System.system_time(:millisecond) + 30_000
    assert restored.ready_count == 2

    assert restored.claims ==
             Map.filter(before.claims, fn {_, claim} ->
               claim.consumer_id in [active, suspended]
             end)

    assert after_boot.durable.position > p.durable.position
    assert {:ok, boundary} = WAL.durable_through(after_boot.owner)
    assert boundary == after_boot.durable
    Persistence.close(after_boot)

    {reopened, unchanged} = open(config)
    assert unchanged.lease_deadlines == restored.lease_deadlines
    assert unchanged.event_sequence == restored.event_sequence
    assert reopened.durable == after_boot.durable
    assert unchanged.claims == restored.claims
    Persistence.close(reopened)
  end

  test "failure to sync a crash deadline prevents opening the queue", %{config: config} do
    id = consumer(1)
    {p, initial} = open(config)

    {machine, events} =
      apply_all(initial, [
        {:register_consumer, :op, id, 1},
        {:lease_deadline, :op, id, 1, nil}
      ])

    assert {:ok, p} = Persistence.commit(p, events, initial, machine)
    # Let the WAL validate/sync its old prefix. Fail the sync of the
    # appended deadline, before it can advance the durable boundary.
    {:ok, %{bytes: before_append}} = WAL.usage(p.owner)
    Persistence.close(p)

    fault = fn
      :wal_sync, bytes when bytes > before_append -> {:error, :eio}
      _, _ -> :ok
    end

    assert {:error, reason} =
             Persistence.open(%{config | fault_injector: fault}, @address, @options)

    assert reason in [:unknown_outcome, :persistence_failed]
    {p, machine} = open(config)
    assert is_integer(machine.lease_deadlines[id])
    Persistence.close(p)
  end

  test "duplicate retained identities and excessive claim counts fail before cleanup",
       %{config: config} do
    id = consumer(1)
    duplicate = consumer(1)
    base = [{:register_consumer, :op, id, 1}, {:lease_deadline, :op, id, 1, nil}]

    for {name, commands} <- [
          {"duplicate",
           base ++
             [{:register_consumer, :op, duplicate, 2}, {:lease_deadline, :op, duplicate, 2, 1}]},
          {"overflow", base ++ Enum.map(1..65, &enqueue/1) ++ [{:claim, :op, id, 1, 65, 65_536}]}
        ] do
      config = %{config | directory: Path.join(config.directory, name)}
      File.mkdir_p!(config.directory)
      {p, initial} = open(config)
      {_, events} = apply_all(initial, commands)
      assert {:ok, _} = WAL.commit(p.owner, events)
      Persistence.close(p)

      for _ <- 1..2 do
        assert {:error, :invalid_queue_history} = Persistence.open(config, @address, @options)
      end
    end
  end

  test "post-sync usage stays exact across appends, new generations and reopen", %{config: config} do
    config = %{config | max_log_bytes: 8192}
    {p, initial} = open(config)

    {p, machine, bases} =
      Enum.reduce(1..24, {p, initial, MapSet.new()}, fn n, {p, machine, bases} ->
        churn = [{:register_consumer, :op, "transient", n}, {:disconnect, :op, "transient", n}]
        {next, events} = apply_all(machine, if(n == 1, do: [enqueue(n) | churn], else: churn))
        assert {:ok, p} = Persistence.commit(p, events, machine, next)
        assert {:ok, usage} = WAL.usage(p.owner)
        assert Persistence.group_budget(p, next) == usage.limit - usage.bytes

        if Map.has_key?(p, :stats) do
          assert Map.delete(p.stats, :sync_us) == usage
          assert p.stats.sync_us >= 0
        end

        {p, next, MapSet.put(bases, usage.base_bytes)}
      end)

    assert MapSet.size(bases) > 1
    Persistence.close(p)
    {p, restored} = open(config)
    assert restored.messages == machine.messages
    assert {:ok, usage} = WAL.usage(p.owner)
    assert Persistence.group_budget(p, restored) == usage.limit - usage.bytes
    Persistence.close(p)
  end

  test "an active lease reserves an additional startup record alongside every release",
       %{config: config} do
    id = consumer(1)
    {p, initial} = open(config)

    {ordinary, _} =
      apply_all(initial, [
        enqueue(1),
        {:register_consumer, :op, id, 1},
        {:claim, :op, id, 1, 1, 4096}
      ])

    {retained, _} = apply_all(ordinary, [{:lease_deadline, :op, id, 1, nil}])
    assert {:ok, usage} = WAL.usage(p.owner)
    room = usage.limit - usage.bytes
    ordinary_budget = Persistence.group_budget(p, ordinary)
    retained_budget = Persistence.group_budget(p, retained)
    assert retained_budget > 0
    assert room - ordinary_budget == 2 * (ordinary_budget - retained_budget)
    Persistence.close(p)
  end

  @tag_bytes "publishing"
  @prefix <<0, 83, 117, 160, 8, 97, 98>>
  defp target(n),
    do: Terminus.encode_target(%{id: <<n::256>>, principal: <<2::256>>, seconds: 30})

  defp pending(id) do
    [
      {:register_consumer, :op, id, 1},
      {:lease_deadline, :op, id, 1, nil},
      {:checkpoint_publication, :op, id, 1, @tag_bytes, @prefix, :crypto.hash(:sha256, @prefix)}
    ]
  end

  defp publish(id) do
    {:enqueue, :op, msg} = enqueue(9)
    msg = %{msg | encoded_content: @prefix <> "cdefgh"}
    {:publish, :op, id, 1, @tag_bytes, :crypto.hash(:sha256, msg.encoded_content), msg}
  end

  test "a receipt survives consume and compaction, with no second enqueue", %{config: config} do
    id = target(42)
    {p, initial} = open(config)
    {partial, _} = apply_all(initial, pending(id))
    {accepted, [event]} = apply_all(partial, [publish(id)])
    assert event.type == "publication_accepted/v1"
    assert {:ok, ^accepted} = Persistence.replay(event, partial)

    assert {:error, :invalid_queue_history} =
             Persistence.replay(put_in(event.data["digest"], <<0::256>>), partial)

    assert {^accepted, [{:operation, :op, {:error, :unresolved_publication}}]} =
             Machine.apply(accepted, publish(id))

    {claimed, _} =
      apply_all(accepted, [
        {:register_consumer, :op, "reader", 2},
        {:claim, :op, "reader", 2, 1, 4096}
      ])

    [ref] = Map.keys(claimed.claims)

    {consumed, _} =
      apply_all(claimed, [{:settle, :op, "reader", 2, ref, %GravitonMQ.Core.Outcome.Retire{}}])

    assert consumed.message_count == 0
    assert {:ok, base} = Persistence.compaction_events(consumed, @address, 8192)
    assert {:ok, _} = WAL.compact(p.owner, base)
    Persistence.close(p)
    {p, restored} = open(config)
    assert restored.publications == accepted.publications
    assert restored.message_count == 0

    assert {^restored, [{:operation, :op, {:error, :inactive_publisher}}]} =
             Machine.apply(restored, publish(id))

    {expired, _} = apply_all(restored, [{:disconnect, :op, id, 1}])
    assert expired.publications == %{}
    Persistence.close(p)
  end

  test "partial snapshot enforces tag, digest, prefix, version and owner", %{config: config} do
    id = target(43)
    {p, initial} = open(config)
    {partial, _} = apply_all(initial, pending(id))
    assert {:ok, [_, snapshot]} = Persistence.compaction_events(partial, @address, 8192)
    assert {:ok, ^partial} = Persistence.replay(snapshot, initial)
    term = :erlang.binary_to_term(snapshot.data["bytes"], [:safe])
    assert term["version"] == 4
    [[^id, [record]]] = term["publications"]

    # Legacy singleton base remains readable.
    v3 = %{term | "version" => 3, "publications" => [[id, record]]}
    legacy = put_in(snapshot.data["bytes"], :erlang.term_to_binary(v3))
    assert {:ok, ^partial} = Persistence.replay(legacy, initial)

    for bad <- [
          Map.put(term, "version", 2),
          Map.put(v3, "publications", [[id, record], [id, record]]),
          Map.put(term, "publications", [[id, [record]], [id, [record]]]),
          Map.put(term, "publications", [[id, [record, record]]]),
          Map.put(term, "publications", [[id, [record, %{record | "tag" => "other"}]]]),
          Map.put(term, "publications", [[id, []]]),
          Map.put(term, "publications", [[target(4), [record]]]),
          Map.put(term, "publications", [[id, [Map.put(record, "created_at_ms", -1)]]]),
          Map.put(term, "publications", [[id, [%{record | "digest" => <<0::256>>}]]]),
          Map.put(term, "publications", [[id, [%{record | "tag" => :binary.copy("a", 33)}]]])
        ] do
      changed = put_in(snapshot.data["bytes"], :erlang.term_to_binary(bad))
      assert {:error, :invalid_queue_history} = Persistence.replay(changed, initial)
    end

    Persistence.close(p)
  end

  test "torn publication and failed barriers never separate message and receipt", %{
    config: config
  } do
    for stage <- [:append_write, :wal_sync, :checkpoint_sync] do
      config = %{config | directory: Path.join(config.directory, Atom.to_string(stage))}
      File.mkdir_p!(config.directory)
      armed = :atomics.new(1, [])

      fault = fn
        ^stage, _ ->
          case :atomics.get(armed, 1) do
            0 -> :ok
            _ when stage == :append_write -> {:partial, 13}
            _ -> {:error, :eio}
          end

        _, _ ->
          :ok
      end

      id = target(44)
      {p, initial} = open(%{config | fault_injector: fault})
      {partial, events} = apply_all(initial, pending(id))
      assert {:ok, p} = Persistence.commit(p, events, initial, partial)
      {accepted, [event]} = apply_all(partial, [publish(id)])
      :atomics.put(armed, 1, 1)
      assert {:error, :unknown_outcome} = Persistence.commit(p, [event], partial, accepted)
      Persistence.close(p)
      {p, restored} = open(config)
      if stage == :append_write, do: assert(restored.message_count == 0)

      assert {restored.messages, restored.publications} in [
               {partial.messages, partial.publications},
               {accepted.messages, accepted.publications}
             ]

      Persistence.close(p)
    end
  end

  defp open(config) do
    assert {:ok, persistence, machine} = Persistence.open(config, @address, @options)
    {persistence, machine}
  end

  defp consumer(n), do: Terminus.encode(%{id: <<n::256>>, principal: <<2::256>>, seconds: 30})

  defp enqueue(n) do
    {:enqueue, :op,
     %Message{
       id: MessageId.new(<<n>>),
       encoded_content: "payload",
       durable?: true,
       wire_format: %Message.Format{family: "amqp-1.0", identifier: 0},
       index: %Message.Index{}
     }}
  end

  defp apply_all(initial, commands) do
    Enum.reduce(commands, {initial, []}, fn command, {machine, events} ->
      {machine, effects} = Machine.apply(machine, command)
      assert [{:ok, _}] = for({:operation, :op, result} <- effects, do: result)
      {machine, events ++ for({:event, event} <- effects, do: event)}
    end)
  end
end
