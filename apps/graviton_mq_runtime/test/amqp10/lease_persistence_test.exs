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
