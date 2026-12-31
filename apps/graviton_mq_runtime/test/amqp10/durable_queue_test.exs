defmodule GravitonMQ.Runtime.AMQP10.DurableQueueTest do
  use ExUnit.Case, async: false
  @moduletag :tmp_dir
  @moduletag :capture_log

  alias GravitonMQ.Core.{CommitRef, Message, Outcome}
  alias GravitonMQ.Runtime.AMQP10.{Config, Queue, StatusQuery}

  setup do
    Process.flag(:trap_exit, true)
    :ok
  end

  test "local durable configuration is explicit and retains memory default", %{tmp_dir: dir} do
    assert {:ok, config} =
             Config.build(
               auth: :anonymous,
               container_id: "durable-broker",
               queues: ["orders"],
               persistence: [directory: Path.join(dir, "broker"), stream_id: "stable-broker"]
             )

    assert config.profile == :local_durable
    assert config.persistence.stream_id == "stable-broker"

    assert {:error, _} =
             Config.build(
               auth: :anonymous,
               container_id: "broker",
               queues: ["orders"],
               profile: :local_durable
             )
  end

  test "reopening after downtime expires lost claims before accepting another consumer",
       context do
    config = config(context)
    queue = open!(config)
    deadline = System.system_time(:millisecond) + 1_500

    assert {:ok, {:accepted_durable, _}} =
             Queue.enqueue(
               queue,
               "stale",
               %Message.Format{family: "amqp-1.0", identifier: 0},
               %Message.Index{expires_at: deadline},
               true
             )

    assert {:ok, {:accepted_durable, _}} = enqueue(queue, "live", true)
    assert {:ok, g} = Queue.register(queue, "reader", self())
    assert {:ok, [{_, %{encoded_content: "stale"}, _}]} = Queue.claim(queue, "reader", g, 1, 4096)
    :ok = GenServer.stop(queue)
    Process.sleep(max(0, deadline - System.system_time(:millisecond) + 5))

    restored = open!(config)
    assert %{ready: 1, messages: 1, inflight: 0} = Queue.status(restored)
    :ok = GenServer.stop(restored)
    again = open!(config)
    assert {:ok, g} = Queue.register(again, "reader", self())
    assert {:ok, [{_, %{encoded_content: "live"}, _}]} = Queue.claim(again, "reader", g, 2, 8192)
  end

  test "a near-full valid history reopens even if its snapshot is larger than the log",
       context do
    config =
      context
      |> config("near-limit")
      |> put_in([:persistence, :max_log_bytes], 4096)
      |> put_in([:persistence, :max_record_bytes], 4096)

    payload = :binary.copy("a", 3000)
    queue = open!(config)
    assert {:ok, {:accepted_durable, committed}} = enqueue(queue, payload, true)
    :ok = GenServer.stop(queue)

    for _ <- 1..2 do
      restored = open!(config)
      assert %{ready: 1, storage: :ready, durable_through: ^committed} = Queue.status(restored)
      :ok = GenServer.stop(restored)
    end

    # The original log is valid, but even a registration cannot fit in its
    # remaining space. Give the consumer room to drain the confirmed bytes.
    restored = open!(put_in(config.persistence.max_log_bytes, 8192))
    assert {:ok, lease} = Queue.register(restored, "reader", self())

    assert {:ok, [{_, %{encoded_content: ^payload}, _}]} =
             Queue.claim(restored, "reader", lease, 1, 8192)
  end

  test "restart atomically releases leases when the release events would overflow the log",
       context do
    config =
      context
      |> config("full-with-lease")
      |> put_in([:persistence, :max_log_bytes], 4096)
      |> put_in([:persistence, :max_record_bytes], 4096)

    queue = open!(config)
    assert {:ok, _lease} = Queue.register(queue, "reader", self())
    assert {:ok, {:accepted_durable, ref}} = enqueue(queue, :binary.copy("b", 2650), true)
    :ok = GenServer.stop(queue)
    restored = open!(config)

    assert %{ready: 1, consumers: 0, storage: :ready, durable_through: after_release} =
             Queue.status(restored)

    assert after_release.position > ref.position
    :ok = GenServer.stop(restored)
    again = open!(config)

    assert %{ready: 1, consumers: 0, storage: :ready, durable_through: ^after_release} =
             Queue.status(again)
  end

  test "reserve lease cleanup capacity before confirming a near-limit enqueue", context do
    config =
      context
      |> config("lease-overflow")
      |> put_in([:persistence, :max_log_bytes], 4096)
      |> put_in([:persistence, :max_record_bytes], 4096)

    queue = open!(config)
    assert {:ok, _lease} = Queue.register(queue, "reader", self())
    assert {:error, :persistence_failed} = enqueue(queue, :binary.copy("b", 2800), true)
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{ready: 0, consumers: 0, storage: :ready} = Queue.status(restored)
  end

  test "durable admission survives owner restart with original encoded bytes and identities",
       context do
    config = config(context)
    queue = open!(config)

    assert {:ok, {:accepted_durable, %CommitRef{} = committed}} =
             enqueue(queue, <<0, 255, 128>>, true)

    assert %{profile: :local_durable, durable_through: ^committed} = Queue.status(queue)
    assert {:ok, lease} = Queue.register(queue, "old-reader", self())

    assert {:ok, [{old_delivery, original, metadata}]} =
             Queue.claim(queue, "old-reader", lease, 1, 8192)

    assert metadata.attempt == 1
    assert original.durable?
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{messages: 1, ready: 1, inflight: 0, consumers: 0} = Queue.status(restored)
    assert {:ok, fresh} = Queue.register(restored, "fresh-reader", self())
    assert fresh > lease

    assert {:ok, [{delivery, ^original, metadata}]} =
             Queue.claim(restored, "fresh-reader", fresh, 1, 8192)

    assert delivery.id != old_delivery.id
    assert metadata.attempt == 2
    assert :ok = Queue.settle(restored, "fresh-reader", fresh, delivery.id, %Outcome.Retire{})
    :ok = GenServer.stop(restored)
    empty = open!(config)
    assert Queue.status(empty).messages == 0
  end

  test "sync failure and unknown completion cannot return successful admission", context do
    for {mode, result} <- [{:failed, {:error, :eio}}, {:unknown, {:unknown, :completion_lost}}] do
      config = config(context, Atom.to_string(mode))
      control = :ets.new(:durable_fault, [:public])

      fault = fn
        :wal_sync, _ ->
          case :ets.take(control, :armed) do
            [{:armed, value}] -> value
            [] -> :ok
          end

        _, _ ->
          :ok
      end

      config = put_in(config.persistence.fault_injector, fault)
      queue = open!(config)
      :ets.insert(control, {:armed, result})
      assert {:error, failure} = enqueue(queue, "never-ack-before-sync", true)
      assert failure in [:persistence_failed, :unknown_outcome]
      assert Queue.status(queue).storage == :failed
      assert {:error, :persistence_failed} = enqueue(queue, "subsequent", false)
      :ok = GenServer.stop(queue)
      restored = open!(put_in(config.persistence.fault_injector, nil))
      assert Queue.status(restored).messages in [0, 1]
    end
  end

  test "release, Modified data and Rejected retirement remain exact after recovery", context do
    config = config(context)
    queue = open!(config)
    assert {:ok, {:accepted_durable, _}} = enqueue(queue, "raw-original", true)
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    assert {:ok, [{delivery, original, _}]} = Queue.claim(queue, "reader", lease, 1, 8192)
    assert :ok = Queue.settle(queue, "reader", lease, delivery.id, %Outcome.MakeAvailable{})
    assert {:ok, [{delivery, ^original, _}]} = Queue.claim(queue, "reader", lease, 1, 8192)
    mutation = %Message.Mutation{format: "annotations", encoded_data: <<1, 2, 255>>}

    assert :ok =
             Queue.settle(queue, "reader", lease, delivery.id, %Outcome.ModifyAndMakeAvailable{
               delivery_failed?: true,
               undeliverable_here?: true,
               annotation_mutation: mutation
             })

    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert {:ok, fresh} = Queue.register(restored, "new-reader", self())

    assert {:ok, [{delivery, ^original, meta}]} =
             Queue.claim(restored, "new-reader", fresh, 1, 8192)

    assert meta.attempt == 3
    assert meta.failure_count == 1
    assert meta.mutations == [mutation]

    assert :ok =
             Queue.settle(restored, "new-reader", fresh, delivery.id, %Outcome.Reject{
               reason: "policy",
               description: "discard",
               action: :discard
             })

    :ok = GenServer.stop(restored)
    empty = open!(config)
    assert Queue.status(empty).messages == 0
  end

  test "partial append cannot acknowledge a message and recovery retains the durable prefix",
       context do
    control = :ets.new(:partial_append, [:public])

    fault = fn
      :append_write, _ ->
        case :ets.take(control, :armed) do
          [{:armed, true}] -> {:partial, 21}
          [] -> :ok
        end

      _, _ ->
        :ok
    end

    config = put_in(config(context).persistence.fault_injector, fault)
    queue = open!(config)
    assert {:ok, {:accepted_durable, _}} = enqueue(queue, "confirmed-prefix", true)
    :ets.insert(control, {:armed, true})
    assert {:error, :unknown_outcome} = enqueue(queue, "incomplete-tail", true)
    assert Queue.status(queue).storage == :failed
    :ok = GenServer.stop(queue)
    restored = open!(put_in(config.persistence.fault_injector, nil))
    assert Queue.status(restored).messages == 1
    assert {:ok, lease} = Queue.register(restored, "reader", self())
    assert {:ok, [{_, message, _}]} = Queue.claim(restored, "reader", lease, 1, 8192)
    assert message.encoded_content == "confirmed-prefix"
  end

  test "streaming replay retains claim selection that skipped a larger ready message", context do
    config = config(context)
    queue = open!(config)
    assert {:ok, {:accepted_durable, _}} = enqueue(queue, :binary.copy("large", 300), true)
    assert {:ok, {:accepted_durable, _}} = enqueue(queue, "small", true)
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    assert {:ok, [{_, claimed, _}]} = Queue.claim(queue, "reader", lease, 1, 256)
    assert claimed.encoded_content == "small"
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{messages: 2, ready: 2, inflight: 0} = Queue.status(restored)
    assert {:ok, lease} = Queue.register(restored, "fresh", self())
    assert {:ok, deliveries} = Queue.claim(restored, "fresh", lease, 2, 8192)

    assert Enum.map(deliveries, fn {_, message, _} -> message.encoded_content end) == [
             :binary.copy("large", 300),
             "small"
           ]
  end

  test "one logical transition exceeding a WAL append batch is synchronized through its final event",
       %{tmp_dir: directory} do
    alias GravitonMQ.Core.{MessageId, NodeId}
    alias GravitonMQ.Queue.Machine
    alias GravitonMQ.Runtime.AMQP10.Persistence
    alias GravitonMQ.Storage.WAL

    {:ok, machine} =
      Machine.new(NodeId.new("bulk"),
        incarnation: "stable",
        profile: :local_durable,
        max_messages: 1024,
        max_bytes: 1_048_576,
        max_message_bytes: 512,
        max_inflight: 1024,
        max_batch: 1024
      )

    machine =
      Enum.reduce(1..1024, machine, fn n, machine ->
        message = %Message{
          id: MessageId.new("m-#{n}"),
          encoded_content: <<0>>,
          durable?: true,
          wire_format: %Message.Format{family: "amqp-1.0", identifier: 0},
          index: %Message.Index{}
        }

        {machine, _} = Machine.apply(machine, {:enqueue, :put, message})
        machine
      end)

    {machine, _} = Machine.apply(machine, {:register_consumer, :register, "reader", 1})
    {machine, _} = Machine.apply(machine, {:claim, :claim, "reader", 1, 1024, 1_048_576})
    {_machine, effects} = Machine.apply(machine, {:disconnect, :disconnect, "reader", 1})
    events = for {:event, event} <- effects, do: event
    assert length(events) == 1025

    owner =
      start_supervised!(
        Supervisor.child_spec({WAL, [path: Path.join(directory, "bulk"), stream_id: "bulk"]},
          id: make_ref()
        )
      )

    assert {:ok, %{durable: %CommitRef{position: 1025}} = saved} =
             Persistence.commit(%{owner: owner, durable: :none, stats: %{bytes: 0}}, events)

    refute Map.has_key?(saved, :stats)

    assert {:ok, 1025} = WAL.fold(owner, :origin, 0, fn _, _, count -> {:cont, count + 1} end)
  end

  # Each durable operation waits for a synchronous write; on a contended disk
  # (63-418 ms per write observed 2026-11-11/12) 60 s is too small.
  @tag timeout: 300_000
  test "a small log limit compacts repeatedly and restart recovers the exact durable state",
       context do
    config = put_in(config(context, "compacting").persistence.max_log_bytes, 16_384)
    queue = open!(config)
    assert {:ok, lease} = Queue.register(queue, "cycler", self())

    for n <- 1..120 do
      assert {:ok, {:accepted_durable, _}} = enqueue(queue, "cycle-#{n}", true)
      assert {:ok, [{delivery, _, _}]} = Queue.claim(queue, "cycler", lease, 1, 8192)
      assert :ok = Queue.settle(queue, "cycler", lease, delivery.id, %Outcome.Retire{})
    end

    assert {:ok, {:accepted_durable, _}} = enqueue(queue, "modified", true)
    assert {:ok, {:accepted_durable, _}} = enqueue(queue, "ready", true)
    assert {:ok, [{delivery, _, _}]} = Queue.claim(queue, "cycler", lease, 1, 8192)

    assert :ok =
             Queue.settle(queue, "cycler", lease, delivery.id, %Outcome.ModifyAndMakeAvailable{
               delivery_failed?: true,
               undeliverable_here?: false,
               annotation_mutation: nil
             })

    assert {:ok, [{_inflight, _, _}]} = Queue.claim(queue, "cycler", lease, 1, 8192)
    before = Queue.status(queue)
    assert %{messages: 2, ready: 1, inflight: 1, storage: :ready} = before
    assert before.durable_through.position > 360
    :ok = GenServer.stop(queue)

    files = File.ls!(queue_directory(config))
    assert [log] = Enum.filter(files, &String.starts_with?(&1, "events"))
    assert [_, generation] = Regex.run(~r/\Aevents\.([1-9][0-9]*)\.wal\z/, log)
    # "Repeatedly" means at least two completed compactions.
    assert String.to_integer(generation) >= 2
    assert File.stat!(Path.join(queue_directory(config), log)).size <= 16_384

    restored = open!(config)
    status = Queue.status(restored)
    assert %{messages: 2, ready: 2, inflight: 0, storage: :ready} = status
    assert status.durable_through.position >= before.durable_through.position
    assert status.event_sequence > before.event_sequence
    assert {:ok, fresh} = Queue.register(restored, "fresh", self())
    assert {:ok, deliveries} = Queue.claim(restored, "fresh", fresh, 2, 8192)

    assert [{"modified", 2, 1}, {"ready", 2, 0}] =
             Enum.map(deliveries, fn {_, message, meta} ->
               {message.encoded_content, meta.attempt, meta.failure_count}
             end)
  end

  # Each durable operation waits for a synchronous write; on a contended disk
  # (63-418 ms per write observed 2026-11-11/12) 60 s is too small.
  @tag timeout: 300_000
  test "a queue whose log already reached its limit compacts on open and accepts work", context do
    config = config(context, "stuck")
    queue = open!(config)
    assert {:ok, lease} = Queue.register(queue, "cycler", self())

    for n <- 1..60 do
      assert {:ok, {:accepted_durable, _}} = enqueue(queue, "cycle-#{n}", true)
      assert {:ok, [{delivery, _, _}]} = Queue.claim(queue, "cycler", lease, 1, 8192)
      assert :ok = Queue.settle(queue, "cycler", lease, delivery.id, %Outcome.Retire{})
    end

    assert {:ok, {:accepted_durable, _}} = enqueue(queue, "kept", true)
    :ok = GenServer.stop(queue)
    log = Path.join(queue_directory(config), "events.wal")
    size = File.stat!(log).size
    assert size > config.persistence.max_record_bytes

    # Reopening with the limit equal to the current size reproduces a broker
    # that can no longer append anything.
    stuck = put_in(config.persistence.max_log_bytes, size)
    restored = open!(stuck)
    refute File.exists?(log)
    assert File.exists?(Path.join(queue_directory(config), "events.1.wal"))
    assert %{messages: 1, storage: :ready} = Queue.status(restored)
    assert {:ok, {:accepted_durable, _}} = enqueue(restored, "after", true)
    assert {:ok, fresh} = Queue.register(restored, "fresh", self())
    assert {:ok, deliveries} = Queue.claim(restored, "fresh", fresh, 2, 8192)

    assert ["kept", "after"] =
             Enum.map(deliveries, fn {_, message, _} -> message.encoded_content end)
  end

  test "a failed compaction freezes the queue and restart keeps the last durable state",
       context do
    control = :ets.new(:compaction_fault, [:public])

    fault = fn stage, _ ->
      case :ets.lookup(control, stage) do
        [{^stage, result}] -> result
        [] -> :ok
      end
    end

    config =
      context
      |> config("compaction-fault")
      |> put_in([:persistence, :max_log_bytes], 16_384)
      |> put_in([:persistence, :fault_injector], fault)

    queue = open!(config)
    :ets.insert(control, {:compact_sync, {:error, :injected_eio}})

    assert {:ok, lease} = Queue.register(queue, "cycler", self())

    failure =
      Enum.reduce_while(1..400, nil, fn n, nil ->
        with {:ok, {:accepted_durable, _}} <- enqueue(queue, "message-#{n}", true),
             {:ok, [{delivery, _, _}]} <- Queue.claim(queue, "cycler", lease, 1, 8192),
             :ok <- Queue.settle(queue, "cycler", lease, delivery.id, %Outcome.Retire{}) do
          {:cont, nil}
        else
          {:error, reason} -> {:halt, reason}
        end
      end)

    assert failure in [:unknown_outcome, :persistence_failed]
    assert Queue.status(queue).storage == :failed
    assert {:error, :persistence_failed} = enqueue(queue, "frozen", true)
    assert File.exists?(Path.join(queue_directory(config), "events.1.wal"))
    :ok = GenServer.stop(queue)
    :ets.delete(control, :compact_sync)
    restored = open!(config)
    assert %{messages: messages, storage: :ready} = Queue.status(restored)
    assert messages in [0, 1]
    assert {:ok, {:accepted_durable, _}} = enqueue(restored, "recovered", true)
  end

  defp command(payload) do
    {:enqueue, payload, %Message.Format{family: "amqp-1.0", identifier: 0}, %Message.Index{},
     true}
  end

  defp burst(queue, exchange, commands) do
    :ok = :sys.suspend(queue)

    try do
      Enum.map(commands, &Queue.send_request(queue, exchange, &1))
    after
      :ok = :sys.resume(queue)
    end
  end

  defp response(exchange, {request, token}) do
    Queue.response(exchange, token, :gen_server.receive_response(request, 5_000))
  end

  test "a queued settlement cannot retire a claim after the lease owner has died", context do
    config = config(context)
    queue = open!(config)
    owner = spawn(fn -> Process.sleep(15_000) end)
    monitor = Process.monitor(owner)
    assert {:ok, lease} = Queue.register(queue, "reader", owner)
    assert {:ok, _} = enqueue(queue, "recover", true)
    assert {:ok, [{delivery, _, _}]} = Queue.claim(queue, "reader", lease, 1, 4096)
    exchange = :ets.new(:exchange, [:public])

    # The controller's settlement is ahead of the owner's DOWN in the
    # mailbox, but has not been taken when the owner exits.
    :ok = :sys.suspend(queue)

    {request, token} =
      try do
        pending =
          Queue.send_request(
            queue,
            exchange,
            {:settle, "reader", lease, delivery.id, %Outcome.Retire{}}
          )

        Process.exit(owner, :kill)
        assert_receive {:DOWN, ^monitor, :process, ^owner, :killed}, 1_000
        pending
      after
        :ok = :sys.resume(queue)
      end

    reply = :gen_server.receive_response(request, 5_000)
    assert {:known, {:error, :stale_consumer}} = Queue.response(exchange, token, reply)
    :ok = GenServer.stop(queue)
    queue = open!(config)
    assert %{messages: 1, ready: 1, inflight: 0} = Queue.status(queue)
    assert {:ok, fresh} = Queue.register(queue, "reader", self())

    assert {:ok, [{_, %{encoded_content: "recover"}, %{attempt: 2}}]} =
             Queue.claim(queue, "reader", fresh, 1, 4096)
  end

  test "16 queued claims and 16 retires share two full sync barriers in FIFO order", context do
    for {mode, barriers} <- [serial: 32, burst: 2] do
      {counts, fault} = sync_counter()

      config =
        config(context, Atom.to_string(mode))
        |> put_in([:queue_options, :max_messages], 16)
        |> put_in([:persistence, :fault_injector], fault)

      queue = open!(config)
      exchange = :ets.new(:exchange, [:public])
      messages = Enum.map(1..16, &Integer.to_string/1)

      for item <- burst(queue, exchange, Enum.map(messages, &command/1)) do
        assert {:known, {:ok, {:accepted_durable, _}}} = response(exchange, item)
      end

      assert {:ok, lease} = Queue.register(queue, "reader", self())
      :ets.delete_all_objects(counts)

      run = fn commands ->
        groups = if mode == :serial, do: Enum.chunk_every(commands, 1), else: [commands]

        for group <- groups, item <- burst(queue, exchange, group) do
          assert {:known, reply} = response(exchange, item)
          reply
        end
      end

      claims = run.(List.duplicate({:claim, "reader", lease, 1, 8192}, 16))

      retires =
        for {claim, payload} <- Enum.zip(claims, messages) do
          assert {:ok, [{delivery, %{encoded_content: ^payload}, %{attempt: 1}}]} = claim
          {:settle, "reader", lease, delivery.id, %Outcome.Retire{}}
        end

      assert run.(retires) == List.duplicate(:ok, 16)

      assert Map.new(:ets.tab2list(counts)) == %{
               append_write: 32,
               wal_sync: barriers,
               checkpoint_sync: barriers,
               directory_sync: barriers
             }

      assert %{messages: 0, inflight: 0} = Queue.status(queue)
      :ok = GenServer.stop(queue)
      restored = open!(config)
      assert %{messages: 0, inflight: 0, consumers: 0} = Queue.status(restored)
    end
  end

  test "mixed FIFO operations share one barrier before receipts, claims, retires or reads",
       context do
    control = :ets.new(:mixed, [:public])
    parent = self()

    fault = fn
      stage, _ when stage in [:append_write, :wal_sync, :checkpoint_sync, :directory_sync] ->
        if :ets.member(control, :armed) do
          :ets.update_counter(control, stage, 1, {stage, 0})

          if stage == :directory_sync and :ets.insert_new(control, {:first, true}) do
            send(parent, {:barrier, self()})

            receive do
              :release -> :ok
            after
              5_000 -> {:error, :timeout}
            end
          end
        end

        :ok

      _, _ ->
        :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    assert {:ok, _} = enqueue(queue, "old", true)
    assert {:ok, [{old, _, _}]} = Queue.claim(queue, "reader", lease, 1, 8192)
    before = Queue.status(queue)
    assert :ok = Queue.watch(queue, self())
    exchange = :ets.new(:exchange, [:public])
    claim = {:claim, "reader", lease, 1, 8192}
    retire = {:settle, "reader", lease, old.id, %Outcome.Retire{}}
    :ets.insert(control, {:armed, true})

    [a, claimed, retired, b, read] =
      burst(queue, exchange, [
        command("a"),
        claim,
        retire,
        command("b"),
        :status
      ])

    assert_receive {:barrier, wal}, 5_000

    for {request, token} <- [a, claimed, retired, b] do
      assert :timeout = :gen_server.wait_response(request, 0)
      assert [] == :ets.lookup(exchange, token)
    end

    refute_receive {:amqp10_queue_changed, ^queue}, 0
    send(wal, :release)
    assert_receive {:amqp10_queue_changed, ^queue}, 5_000
    assert {:known, {:ok, {:accepted_durable, ref}}} = response(exchange, a)

    assert {:known, {:ok, [{_, %{encoded_content: "a"}, %{attempt: 1}}]}} =
             response(exchange, claimed)

    assert {:known, :ok} = response(exchange, retired)
    assert {:known, {:ok, {:accepted_durable, ^ref}}} = response(exchange, b)
    assert {:known, %{ready: 1, inflight: 1, durable_through: ^ref}} = response(exchange, read)
    assert ref.position == before.durable_through.position + 4
    assert :ets.lookup_element(control, :append_write, 2) == 4

    for stage <- [:wal_sync, :checkpoint_sync, :directory_sync] do
      assert :ets.lookup_element(control, stage, 2) == 1
    end

    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert {:ok, fresh} = Queue.register(restored, "reader", self())
    assert {:ok, entries} = Queue.claim(restored, "reader", fresh, 3, 8192)

    assert [{"b", 1}, {"a", 2}] ==
             Enum.map(entries, fn {_, msg, meta} -> {msg.encoded_content, meta.attempt} end)
  end

  test "a torn mixed group exposes no successful effects and replays a valid prefix", context do
    control = :ets.new(:mixed_fault, [:public])

    fault = fn
      :append_write, _ ->
        if :ets.member(control, :armed) and :ets.update_counter(control, :armed, 1) == 3,
          do: {:partial, 13},
          else: :ok

      _, _ ->
        :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    assert {:ok, _} = enqueue(queue, "old", true)
    assert {:ok, [{old, _, _}]} = Queue.claim(queue, "reader", lease, 1, 8192)
    before = Queue.status(queue)
    exchange = :ets.new(:exchange, [:public])
    claim = {:claim, "reader", lease, 1, 8192}
    retire = {:settle, "reader", lease, old.id, %Outcome.Retire{}}
    :ets.insert(control, {:armed, 0})

    for item <- burst(queue, exchange, [command("new"), claim, retire]) do
      assert {:known, {:error, :unknown_outcome}} = response(exchange, item)
    end

    assert %{storage: :failed, messages: 1, inflight: 1} = failed = Queue.status(queue)
    assert failed.durable_through == before.durable_through
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert {:ok, fresh} = Queue.register(restored, "reader", self())
    assert {:ok, entries} = Queue.claim(restored, "reader", fresh, 2, 8192)

    assert [{"old", 2}, {"new", 2}] ==
             Enum.map(entries, fn {_, msg, meta} -> {msg.encoded_content, meta.attempt} end)
  end

  test "an uncertain claim group releases no deliveries or watches before directory sync",
       context do
    parent = self()
    control = :ets.new(:claim_sync, [:public])

    fault = fn
      :directory_sync, _ ->
        if :ets.take(control, :armed) != [] do
          send(parent, {:sync, self()})

          receive do
            :fail -> {:unknown, :lost}
          after
            5_000 -> {:error, :timeout}
          end
        else
          :ok
        end

      _, _ ->
        :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    for body <- ~w(a b), do: assert({:ok, _} = enqueue(queue, body, true))
    before = Queue.status(queue)
    :ok = Queue.watch(queue, self())
    :ets.insert(control, {:armed, true})
    exchange = :ets.new(:exchange, [:public])
    claim = {:claim, "reader", lease, 1, 8192}
    [a, b, empty] = burst(queue, exchange, [claim, claim, claim])
    assert_receive {:sync, wal}, 5_000

    for {request, token} <- [a, b] do
      assert :timeout = :gen_server.wait_response(request, 0)
      assert :uncertain = Queue.response(exchange, token, :timeout)
    end

    refute_receive {:amqp10_queue_changed, ^queue}, 0
    send(wal, :fail)
    assert_receive {:amqp10_queue_changed, ^queue}, 5_000

    for item <- [a, b] do
      assert {:known, {:error, :unknown_outcome}} = response(exchange, item)
    end

    assert {:known, {:error, :persistence_failed}} = response(exchange, empty)
    assert %{storage: :failed, ready: 2, inflight: 0} = failed = Queue.status(queue)
    assert failed.durable_through == before.durable_through
    :ok = GenServer.stop(queue)

    restored = open!(config)
    assert %{consumers: 0, ready: 2, inflight: 0} = Queue.status(restored)
    assert {:ok, fresh} = Queue.register(restored, "reader", self())
    assert {:ok, deliveries} = Queue.claim(restored, "reader", fresh, 2, 8192)

    assert [{"a", 2}, {"b", 2}] ==
             Enum.map(deliveries, fn {_, msg, meta} -> {msg.encoded_content, meta.attempt} end)
  end

  test "a torn second retire fails both callers and recovery replays only complete records",
       context do
    control = :ets.new(:retire_fault, [:public])

    fault = fn
      :append_write, _ ->
        if :ets.member(control, :armed) and :ets.update_counter(control, :armed, 1) == 2,
          do: {:partial, 13},
          else: :ok

      _, _ ->
        :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    for body <- ~w(a b), do: assert({:ok, _} = enqueue(queue, body, true))
    assert {:ok, entries} = Queue.claim(queue, "reader", lease, 2, 8192)
    before = Queue.status(queue)
    :ets.insert(control, {:armed, 0})
    exchange = :ets.new(:exchange, [:public])

    retires =
      for {delivery, _, _} <- entries,
          do: {:settle, "reader", lease, delivery.id, %Outcome.Retire{}}

    for item <- burst(queue, exchange, retires) do
      assert {:known, {:error, :unknown_outcome}} = response(exchange, item)
    end

    assert %{storage: :failed, messages: 2, inflight: 2} = failed = Queue.status(queue)
    assert failed.durable_through == before.durable_through
    assert failed.event_sequence == before.event_sequence
    :ok = GenServer.stop(queue)

    restored = open!(config)
    assert %{consumers: 0, ready: 1, inflight: 0} = Queue.status(restored)
    assert {:ok, fresh} = Queue.register(restored, "reader", self())

    assert {:ok, [{_, %{encoded_content: "b"}, %{attempt: 2}}]} =
             Queue.claim(restored, "reader", fresh, 2, 8192)
  end

  test "staged claims preserve lease, byte and empty results and repeated retires stay isolated",
       context do
    queue = open!(config(context))
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    exchange = :ets.new(:exchange, [:public])
    claim = {:claim, "reader", lease, 1, 8192}
    stale = {:claim, "reader", lease + 1, 1, 8192}
    small = {:claim, "reader", lease, 1, 1}

    [a, b, skipped, one, invalid, two, empty, status] =
      burst(queue, exchange, [
        command("a"),
        command("b"),
        small,
        claim,
        stale,
        claim,
        claim,
        :status
      ])

    assert {:known, {:ok, {:accepted_durable, committed}}} = response(exchange, a)
    assert {:known, {:ok, {:accepted_durable, ^committed}}} = response(exchange, b)
    assert {:known, {:ok, []}} = response(exchange, skipped)
    assert {:known, {:ok, [{first, %{encoded_content: "a"}, _}]}} = response(exchange, one)
    assert {:known, {:error, :stale_consumer}} = response(exchange, invalid)
    assert {:known, {:ok, [{last, %{encoded_content: "b"}, _}]}} = response(exchange, two)
    assert {:known, {:ok, []}} = response(exchange, empty)
    assert {:known, %{inflight: 2, ready: 0, durable_through: ref}} = response(exchange, status)
    # The skipped claim leaves the first valid claim in the enqueue group.
    assert ref.position == committed.position + 1

    retire = {:settle, "reader", lease, first.id, %Outcome.Retire{}}
    release = {:settle, "reader", lease, last.id, %Outcome.MakeAvailable{}}
    [ok, repeated, released, again] = burst(queue, exchange, [retire, retire, release, claim])
    assert {:known, :ok} = response(exchange, ok)
    assert {:known, {:error, :unknown_delivery}} = response(exchange, repeated)
    assert {:known, :ok} = response(exchange, released)

    assert {:known, {:ok, [{_, %{encoded_content: "b"}, %{attempt: 2}}]}} =
             response(exchange, again)
  end

  test "claim groups reserve headroom for each additional release before committing", context do
    control = :ets.new(:claim_syncs, [:public])

    fault = fn
      :directory_sync, _ ->
        if :ets.member(control, :armed) and :ets.update_counter(control, :armed, 1) == 2,
          do: {:unknown, :lost},
          else: :ok

      _, _ ->
        :ok
    end

    # Enough for the consumer and one worst-case release, but not two.
    config = put_in(config(context).persistence.max_log_bytes, 18_432)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    for body <- ~w(a b), do: assert({:ok, _} = enqueue(queue, body, true))
    :ets.insert(control, {:armed, 0})
    exchange = :ets.new(:exchange, [:public])
    claim = {:claim, "reader", lease, 1, 8192}
    [a, b] = burst(queue, exchange, [claim, claim])
    assert {:known, {:ok, [{_, %{encoded_content: "a"}, _}]}} = response(exchange, a)
    assert {:known, {:error, :unknown_outcome}} = response(exchange, b)
    assert %{storage: :failed, ready: 1, inflight: 1} = Queue.status(queue)
    :ok = GenServer.stop(queue)
    assert %{storage: :ready, ready: 2, inflight: 0, consumers: 0} = Queue.status(open!(config))
  end

  test "each queued caller sees only deliveries for its own lease", context do
    queue = open!(config(context))
    assert {:ok, first} = Queue.register(queue, "first", self())
    for body <- ~w(a b), do: assert({:ok, _} = enqueue(queue, body, true))
    exchange = :ets.new(:exchange, [:public])
    parent = self()

    other =
      Task.async(fn ->
        assert {:ok, second} = Queue.register(queue, "second", self())
        send(parent, :registered)

        receive do
          :go -> :ok
        end

        table = :ets.new(:exchange, [:public])
        mine = Queue.send_request(queue, table, {:claim, "second", second, 1, 8192})
        wrong = Queue.send_request(queue, table, {:claim, "first", first, 1, 8192})
        send(parent, :queued)
        {response(table, mine), response(table, wrong)}
      end)

    assert_receive :registered, 5_000
    :ok = :sys.suspend(queue)

    one =
      try do
        item = Queue.send_request(queue, exchange, {:claim, "first", first, 1, 8192})
        send(other.pid, :go)
        assert_receive :queued, 5_000
        item
      after
        :ok = :sys.resume(queue)
      end

    assert {:known, {:ok, [{%{consumer_id: "first"}, %{encoded_content: "a"}, _}]}} =
             response(exchange, one)

    assert {{:known, {:ok, [{%{consumer_id: "second"}, %{encoded_content: "b"}, _}]}},
            {:known, {:error, :wrong_owner}}} = Task.await(other)
  end

  defp pause_directory_sync(context) do
    parent = self()
    control = :ets.new(:barriers, [:public])

    fault = fn
      :directory_sync, _ ->
        if :ets.member(control, :armed) do
          send(parent, {:barrier, self()})

          receive do
            :release -> :ok
          after
            5_000 -> {:error, :timeout}
          end
        else
          :ok
        end

      _, _ ->
        :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    :ok = Queue.watch(queue, self())
    exchange = :ets.new(:exchange, [:set, :public])
    :ets.insert(control, {:armed, true})
    {queue, exchange, control, config}
  end

  def collect_adaptive(
        _,
        %{duration: duration, count: count},
        %{operation: :adaptive_group},
        observer
      ),
      do: send(observer, {:adaptive_group, self(), count, duration})

  def collect_adaptive(_, _, _, _), do: :ok

  test "slow syncs adapt only under load, cap each group and keep FIFO barriers", context do
    id = make_ref()

    :ok =
      :telemetry.attach(
        id,
        [:graviton_mq, :amqp10, :stage],
        &__MODULE__.collect_adaptive/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(id) end)

    delay = fn
      :wal_sync, _ -> Process.sleep(6)
      _, _ -> :ok
    end

    config =
      config(context)
      |> put_in([:queue_options, :max_messages], 32)
      |> put_in([:queue_options, :max_bytes], 65_536)

    queue = open!(put_in(config.persistence.fault_injector, delay))
    assert {:ok, _} = Queue.register(queue, "first", self())
    for n <- 1..3, do: assert({:ok, _} = enqueue(queue, <<n>>, true))
    refute_received {:adaptive_group, ^queue, _, _}

    assert {:ok, _} = Queue.register(queue, "second", self())
    exchange = :ets.new(:exchange, [:public])
    # Preload the whole burst to avoid any assumption about timer resolution.
    commands = Enum.map(4..21, &command(<<&1>>)) ++ [:status, command(<<22>>)]
    {batch, [status, last]} = burst(queue, exchange, commands) |> Enum.split(18)

    receipts =
      for item <- batch do
        assert {:known, {:ok, {:accepted_durable, ref}}} = response(exchange, item)
        ref
      end

    assert Enum.map(Enum.chunk_by(receipts, & &1), &length/1) == [16, 2]
    boundary = List.last(receipts)
    assert {:known, %{ready: 21, durable_through: ^boundary}} = response(exchange, status)
    assert {:known, {:ok, {:accepted_durable, final}}} = response(exchange, last)
    assert final.position == boundary.position + 1

    for size <- [16, 2, 1] do
      assert_receive {:adaptive_group, ^queue, ^size, duration} when duration >= 0
    end

    # No later caller is needed for the timer to commit a single event.
    assert {:ok, _} = enqueue(queue, <<23>>, true)
    assert_receive {:adaptive_group, ^queue, 1, _}
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{ready: 23, consumers: 0} = Queue.status(restored)
    assert {:ok, lease} = Queue.register(restored, "reader", self())
    assert {:ok, entries} = Queue.claim(restored, "reader", lease, 23, 65_536)

    assert Enum.map(entries, fn {_, msg, _} -> msg.encoded_content end) ==
             for(n <- 1..23, do: <<n>>)
  end

  test "an uncertain adaptive commit freezes writes and releases no successful observer",
       context do
    armed = :atomics.new(1, [])

    fault = fn
      :wal_sync, _ -> Process.sleep(6)
      :directory_sync, _ -> if :atomics.get(armed, 1) == 1, do: {:unknown, :lost}, else: :ok
      _, _ -> :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    for reader <- ["one", "two"], do: assert({:ok, _} = Queue.register(queue, reader, self()))
    assert {:ok, _} = enqueue(queue, "a", true)
    assert {:ok, {:accepted_durable, ref}} = enqueue(queue, "b", true)
    :atomics.put(armed, 1, 1)
    exchange = :ets.new(:exchange, [:public])

    [c, health, hint, d, status] =
      burst(queue, exchange, [command("c"), :health, :pump_status, command("d"), :observe])

    assert {:known, %{free_messages: 0, free_bytes: 0, ready: 2}} = response(exchange, hint)

    assert {:known, {:error, :unknown_outcome}} = response(exchange, c)
    assert {:known, {:error, :unknown_outcome}} = response(exchange, d)
    assert {:known, %{storage: :failed}} = response(exchange, health)

    assert {:known, %{storage: :failed, ready: 2, durable_through: ^ref}} =
             response(exchange, status)

    assert {:error, :persistence_failed} = enqueue(queue, "e", true)
    :ok = GenServer.stop(queue)
    assert %{ready: 4, storage: :ready} = Queue.status(open!(config))
  end

  test "pump acknowledgement and hints share a barrier with an empty FIFO claim", context do
    {queue, exchange, control, _} = pause_directory_sync(context)
    :ets.delete(control, :armed)
    assert {:ok, lease} = Queue.register(queue, "reader", self())

    assert {:ok, {:accepted_durable, previous}} =
             enqueue(queue, String.duplicate("x", 2048), true)

    assert_receive {:amqp10_queue_changed, ^queue}
    :ets.insert(control, {:armed, true})

    # Only b fits the claim. A later enqueue must not fill an earlier request.
    [a, ack, hint, empty, b, snapshot] =
      requests =
      burst(queue, exchange, [
        command(String.duplicate("a", 2048)),
        {:pump_ack, self()},
        :pump_status,
        {:claim, "reader", lease, 1, 1024},
        command("b"),
        :observe
      ])

    assert_receive {:barrier, wal}, 5_000

    for {request, token} <- requests do
      assert :timeout = :gen_server.wait_response(request, 0)
      assert [] == :ets.lookup(exchange, token)
    end

    refute_received {:amqp10_queue_changed, ^queue}
    send(wal, :release)
    assert {:known, {:ok, {:accepted_durable, last}}} = response(exchange, a)
    assert {:known, {:ok, {:accepted_durable, ^last}}} = response(exchange, b)
    assert last.position == previous.position + 2
    assert {:known, :ok} = response(exchange, ack)
    assert {:known, {:ok, []}} = response(exchange, empty)

    assert {:known, %{ready: 3, consumers: 1, free_messages: 5} = advice} =
             response(exchange, hint)

    refute Map.has_key?(advice, :oldest_publication_ms)

    assert {:known, %{ready: 3, pending_watchers: 0, durable_through: ^last}} =
             response(exchange, snapshot)

    refute_received {:barrier, _}
    :ets.delete(control, :armed)
    assert {:ok, [{_, %{encoded_content: "b"}, _}]} = Queue.claim(queue, "reader", lease, 1, 1024)
    assert_receive {:amqp10_queue_changed, ^queue}
  end

  test "observer overflow and a second pump ack close only their own prefix", context do
    queue = open!(config(context))
    :ok = Queue.watch(queue, self())
    exchange = :ets.new(:exchange, [:public])
    ack = {:pump_ack, self()}

    # Use two kinds of observers to consume the same 16 slots. A full
    # observer list still has room for exactly one acknowledgement.
    commands =
      [command("a"), ack] ++
        List.duplicate(:pump_status, 15) ++
        [
          :observe,
          command("b"),
          :pump_status,
          command("c"),
          :pump_status,
          ack,
          command("d"),
          ack,
          command("e"),
          :observe,
          ack,
          command("f")
        ]

    [a, first | rest] = burst(queue, exchange, commands)

    {hints, [seen, b, overflow, c, next, second, d, barrier, e, last, third, f]} =
      Enum.split(rest, 15)

    assert {:known, {:ok, {:accepted_durable, ab}}} = response(exchange, a)
    assert {:known, {:ok, {:accepted_durable, ^ab}}} = response(exchange, b)

    for item <- [first, second, barrier, third],
        do: assert({:known, :ok} = response(exchange, item))

    for item <- [overflow | hints], do: assert({:known, %{ready: 2}} = response(exchange, item))
    assert {:known, %{ready: 2, pending_watchers: 0}} = response(exchange, seen)

    assert {:known, {:ok, {:accepted_durable, cd}}} = response(exchange, c)
    assert {:known, {:ok, {:accepted_durable, ^cd}}} = response(exchange, d)
    assert cd.position == ab.position + 2
    assert {:known, %{ready: 4}} = response(exchange, next)

    assert {:known, {:ok, {:accepted_durable, ef}}} = response(exchange, e)
    assert {:known, {:ok, {:accepted_durable, ^ef}}} = response(exchange, f)
    assert ef.position == cd.position + 2
    assert {:known, %{ready: 6, pending_watchers: 0}} = response(exchange, last)
    assert :ets.info(exchange, :size) == 0
    assert %{pending_watchers: 0} = Queue.status(queue)
  end

  def collect_group(_, measurements, %{operation: op} = meta, {parent, queue})
      when self() == queue and op in [:group_wait, :group_sync, :group_commit],
      do: send(parent, {:timing, meta, measurements})

  def collect_group(_, _, _, _), do: :ok

  test "group timing ends at the sync result and exposes only counts and durations", context do
    {queue, exchange, control, _} = pause_directory_sync(context)
    id = make_ref()

    :ok =
      :telemetry.attach(
        id,
        [:graviton_mq, :amqp10, :stage],
        &__MODULE__.collect_group/4,
        {self(), queue}
      )

    on_exit(fn -> :telemetry.detach(id) end)
    [a, b] = burst(queue, exchange, [command("a"), command("b")])
    assert_receive {:barrier, wal}, 5_000
    refute_received {:timing, _, _}
    :ets.delete(control, :armed)
    send(wal, :release)
    assert {:known, {:ok, {:accepted_durable, ref}}} = response(exchange, a)
    assert {:known, {:ok, {:accepted_durable, ^ref}}} = response(exchange, b)

    [wait, sync, total] =
      for op <- [:group_wait, :group_sync, :group_commit] do
        assert_receive {:timing, meta, measures}
        assert meta == %{operation: op}
        assert measures == %{count: 2, duration: measures.duration}
        assert measures.duration >= 0
        measures.duration
      end

    assert wait + sync <= total
  end

  test "empty claims consume group slots without appending records", context do
    queue = open!(config(context))
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    before = Queue.status(queue).event_sequence
    exchange = :ets.new(:exchange, [:public])
    empty = {:claim, "reader", lease, 1, 1}

    [a | rest] =
      burst(queue, exchange, [command("a")] ++ List.duplicate(empty, 15) ++ [command("b")])

    {empties, [b]} = Enum.split(rest, 15)
    assert {:known, {:ok, {:accepted_durable, first}}} = response(exchange, a)
    for e <- empties, do: assert(response(exchange, e) == {:known, {:ok, []}})
    assert {:known, {:ok, {:accepted_durable, second}}} = response(exchange, b)
    assert second.position == first.position + 1
    assert Queue.status(queue).event_sequence == before + 2
  end

  defp loaded_queue(context, mode) do
    control = :atomics.new(1, [])
    owner = self()

    fault = fn
      :wal_sync, _ ->
        Process.sleep(6)

      :directory_sync, _ ->
        if :atomics.get(control, 1) == 1 do
          send(owner, {:commit, self()})

          receive do
            :continue -> mode
          after
            5000 -> {:error, :timeout}
          end
        else
          :ok
        end

      _, _ ->
        :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    assert {:ok, lease} = Queue.register(queue, "reader", self())
    assert {:ok, _} = Queue.register(queue, "other", self())
    for name <- ~w(a b c d), do: assert({:ok, _} = enqueue(queue, name, true))
    assert {:ok, [{delivery, _, _}]} = Queue.claim(queue, "reader", lease, 1, 8192)
    assert %{ready: 3, adaptive: true} = Queue.request(queue, :pump_status)
    :atomics.put(control, 1, 1)
    retire = {:settle, "reader", lease, delivery.id, %Outcome.Retire{}}
    next = {:claim_in_group, "reader", lease, delivery.id}
    {queue, :ets.new(:exchange, [:public]), config, retire, next, control}
  end

  test "only a staged retirement with spare backlog can admit one subsequent claim", context do
    {queue, exchange, config, retire, next, control} = loaded_queue(context, :ok)
    assert :deferred = Queue.request(queue, next)
    previous = Queue.status(queue).durable_through

    [done, stale, claim, repeated, hint] =
      requests =
      burst(queue, exchange, [
        retire,
        put_elem(next, 2, elem(next, 2) + 1),
        next,
        next,
        :pump_status
      ])

    assert_receive {:commit, wal}, 5000

    for {request, token} <- requests do
      assert :timeout = :gen_server.wait_response(request, 0)
      assert [] == :ets.lookup(exchange, token)
    end

    send(wal, :continue)
    assert {:known, :ok} = response(exchange, done)
    assert {:known, :deferred} = response(exchange, stale)
    assert {:known, {:ok, [{delivery, %{encoded_content: "b"}, _}]}} = response(exchange, claim)
    assert {:known, :deferred} = response(exchange, repeated)
    assert {:known, %{ready: 2}} = response(exchange, hint)
    assert %{ready: 2, inflight: 1, durable_through: last} = Queue.status(queue)
    assert last.position == previous.position + 2
    :atomics.put(control, 1, 0)

    [done, sparse] =
      burst(queue, exchange, [put_elem(retire, 3, delivery.id), put_elem(next, 3, delivery.id)])

    assert {:known, :ok} = response(exchange, done)
    assert {:known, :deferred} = response(exchange, sparse)
    :ok = GenServer.stop(queue)
    assert %{ready: 2, inflight: 0} = Queue.status(open!(config))
  end

  test "uncertain mixed group withholds the follow-up delivery and all empty results", context do
    {queue, exchange, config, retire, next, _} = loaded_queue(context, {:unknown, :lost})
    empty = {:claim, "reader", elem(next, 2), 1, 1}

    [done, claim, skipped, hint, status] =
      burst(queue, exchange, [retire, next, empty, :pump_status, :observe])

    assert_receive {:commit, wal}, 5000
    send(wal, :continue)

    for req <- [done, claim],
        do: assert(response(exchange, req) == {:known, {:error, :unknown_outcome}})

    assert {:known, {:error, :persistence_failed}} = response(exchange, skipped)
    assert {:known, %{free_messages: 0, free_bytes: 0}} = response(exchange, hint)
    assert {:known, %{storage: :failed, ready: 3, inflight: 1}} = response(exchange, status)
    :ok = GenServer.stop(queue)
    assert %{storage: :ready, ready: 3, inflight: 0} = Queue.status(open!(config))
  end

  test "timed observations distinguish mailbox wait from a blocked directory sync", context do
    {queue, exchange, control, _} = pause_directory_sync(context)
    :ok = :sys.suspend(queue)
    token = StatusQuery.token()
    sent = System.monotonic_time()

    {write, observed} =
      try do
        write = Queue.send_request(queue, exchange, command("a"))
        observed = Queue.send_request(queue, exchange, :observe, token)
        assert [] == :ets.lookup(exchange, {:entered, token})
        {write, observed}
      after
        :ok = :sys.resume(queue)
      end

    assert_receive {:barrier, wal}, 5_000

    try do
      entered = :ets.lookup_element(exchange, {:entered, token}, 2)
      assert entered >= sent
      assert [] == :ets.lookup(exchange, {:completed, token})
      assert [] == :ets.lookup(exchange, token)
      assert :timeout = :gen_server.wait_response(elem(observed, 0), 0)
    after
      :ets.delete(control, :armed)
      send(wal, :release)
    end

    assert {:known, {:ok, {:accepted_durable, ref}}} = response(exchange, write)
    assert {:known, %{ready: 1, durable_through: ^ref}} = response(exchange, observed)

    assert :ets.lookup_element(exchange, {:completed, token}, 2) >=
             :ets.lookup_element(exchange, {:entered, token}, 2)

    assert %{ready: 1} = Queue.request(queue, :pump_status)
  end

  test "operational reads wait for the whole batch and tolerate an abandoned observer", context do
    {queue, exchange, control, _config} = pause_directory_sync(context)
    abandoned = :ets.new(:abandoned, [:public])

    :ok = :sys.suspend(queue)

    [a, health, status, {late, _}, b] =
      try do
        [
          Queue.send_request(queue, exchange, command("a")),
          Queue.send_request(queue, exchange, :health),
          Queue.send_request(queue, exchange, :observe),
          Queue.send_request(queue, abandoned, :observe, StatusQuery.token()),
          Queue.send_request(queue, exchange, command("b"))
        ]
      after
        :ok = :sys.resume(queue)
      end

    assert_receive {:barrier, wal}, 5_000

    try do
      for {request, token} <- [a, b, health, status] do
        assert :timeout = :gen_server.wait_response(request, 0)
        assert [] == :ets.lookup(exchange, token)
      end

      assert :timeout = :gen_server.receive_response(late, 0)
      :ets.delete(abandoned)
    after
      :ets.delete(control, :armed)
      send(wal, :release)
    end

    assert {:known, {:ok, {:accepted_durable, ref}}} = response(exchange, a)
    assert {:known, {:ok, {:accepted_durable, ^ref}}} = response(exchange, b)
    assert {:known, %{ready: 2, durable_through: ^ref}} = response(exchange, status)
    assert response(exchange, health) == {:known, %{storage: :ready}}
    assert Queue.request(queue, :health) == %{storage: :ready}
  end

  test "an observing status still waits for expiry after the shared barrier", context do
    {queue, exchange, control, _config} = pause_directory_sync(context)
    expired = put_elem(command("expired"), 3, %Message.Index{expires_at: 0})
    [enqueue, hint, status] = burst(queue, exchange, [expired, :pump_status, :observe])
    assert_receive {:barrier, wal}, 5_000
    send(wal, :release)
    assert_receive {:barrier, ^wal}, 5_000

    first =
      try do
        assert :timeout = :gen_server.wait_response(elem(status, 0), 0)
        assert {:known, {:ok, {:accepted_durable, first}}} = response(exchange, enqueue)
        first
      after
        :ets.delete(control, :armed)
        send(wal, :release)
      end

    assert {:known, %{ready: 0}} = response(exchange, hint)
    assert {:known, %{messages: 0, durable_through: last}} = response(exchange, status)
    assert last.position == first.position + 1
  end

  test "exhausting the observer budget forces a barrier and releases every caller", context do
    queue = open!(config(context))
    exchange = :ets.new(:exchange, [:set, :public])
    commands = [command("a")] ++ List.duplicate(:health, 16) ++ [:observe, command("b")]
    [a | rest] = burst(queue, exchange, commands)
    {health, [status, b]} = Enum.split(rest, 16)
    assert {:known, {:ok, {:accepted_durable, first}}} = response(exchange, a)
    assert {:known, %{ready: 1, durable_through: ^first}} = response(exchange, status)
    assert {:known, {:ok, {:accepted_durable, last}}} = response(exchange, b)
    assert last.position == first.position + 1
    for request <- health, do: assert(response(exchange, request) == {:known, %{storage: :ready}})
  end

  test "consecutive enqueues share a barrier before any receipt, watch or following read",
       context do
    {queue, exchange, control, config} = pause_directory_sync(context)

    [a, b, status, c] =
      burst(queue, exchange, [command("a"), command("b"), :status, command("c")])

    assert_receive {:barrier, wal}, 5_000

    for {request, token} <- [a, b] do
      assert :timeout = :gen_server.wait_response(request, 0)
      assert [] == :ets.lookup(exchange, token)
    end

    refute_receive {:amqp10_queue_changed, ^queue}, 0
    send(wal, :release)
    assert_receive {:barrier, ^wal}, 5_000
    :ets.delete(control, :armed)
    send(wal, :release)
    assert_receive {:amqp10_queue_changed, ^queue}
    assert {:known, {:ok, {:accepted_durable, ref}}} = response(exchange, a)
    assert {:known, {:ok, {:accepted_durable, ^ref}}} = response(exchange, b)
    assert {:known, %{ready: 2, durable_through: ^ref}} = response(exchange, status)
    assert {:known, {:ok, {:accepted_durable, last}}} = response(exchange, c)
    assert last.position == ref.position + 1
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert {:ok, lease} = Queue.register(restored, "reader", self())
    assert {:ok, entries} = Queue.claim(restored, "reader", lease, 3, 8192)
    assert Enum.map(entries, fn {_, msg, _} -> msg.encoded_content end) == ~w(a b c)
  end

  test "status and watch_ack force sync without splitting a later batch with old wakeups",
       context do
    {queue, exchange, control, _config} = pause_directory_sync(context)

    [a, status, b, ack, c] =
      burst(queue, exchange, [
        command("a"),
        :status,
        command("b"),
        {:watch_ack, self()},
        command("c")
      ])

    assert_receive {:barrier, wal}, 5_000
    assert :timeout = :gen_server.wait_response(elem(status, 0), 0)
    send(wal, :release)
    assert_receive {:barrier, ^wal}, 5_000
    assert {:known, {:ok, {:accepted_durable, first}}} = response(exchange, a)
    assert {:known, %{ready: 1, durable_through: ^first}} = response(exchange, status)
    assert_receive {:amqp10_queue_changed, ^queue}
    assert :timeout = :gen_server.wait_response(elem(ack, 0), 0)

    # c was already queued before the first self-message. d arrives behind
    # that wakeup but before c starts its own group. Neither earlier barrier
    # may force a sync between c and d.
    # Only c and a single wakeup remain despite two early commits.
    assert {:message_queue_len, 2} = Process.info(queue, :message_queue_len)
    d = Queue.send_request(queue, exchange, command("d"))
    :ets.delete(control, :armed)
    send(wal, :release)

    assert {:known, {:ok, {:accepted_durable, second}}} = response(exchange, b)
    assert {:known, :ok} = response(exchange, ack)
    assert {:known, {:ok, {:accepted_durable, last}}} = response(exchange, c)
    assert {:known, {:ok, {:accepted_durable, ^last}}} = response(exchange, d)
    assert second.position == first.position + 1
    assert last.position == second.position + 2
    assert_receive {:amqp10_queue_changed, ^queue}
    assert %{ready: 4, durable_through: ^last} = Queue.status(queue)
  end

  test "unknown directory sync withholds every grouped acceptance and freezes the queue",
       context do
    control = :ets.new(:fault, [:public])

    fault = fn
      :directory_sync, _ ->
        case :ets.take(control, :fail) do
          [] -> :ok
          _ -> {:unknown, :lost}
        end

      _, _ ->
        :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    assert {:ok, _} = enqueue(queue, "confirmed", true)
    exchange = :ets.new(:exchange, [:set, :public])
    :ets.insert(control, {:fail, true})

    [a, health, status, b] =
      burst(queue, exchange, [command("a"), :health, :observe, command("b")])

    for item <- [a, b] do
      assert {:known, {:error, :unknown_outcome}} = response(exchange, item)
    end

    assert {:known, %{ready: 1, storage: :failed}} = response(exchange, status)
    assert response(exchange, health) == {:known, %{storage: :failed}}
    assert Queue.request(queue, :health) == %{storage: :failed}
    assert %{ready: 1, storage: :failed} = Queue.status(queue)
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{ready: 3, storage: :ready} = Queue.status(restored)
  end

  test "bounded groups isolate invalid commands and preserve queue capacity", context do
    config = config(context)
    queue = open!(put_in(config.queue_options[:max_messages], 18))
    exchange = :ets.new(:exchange, [:set, :public])

    [a, bad | rest] =
      burst(queue, exchange, [command("a"), command(nil) | List.duplicate(command("b"), 18)])

    assert {:known, {:ok, {:accepted_durable, _}}} = response(exchange, a)
    assert {:known, {:error, :invalid_message}} = response(exchange, bad)
    results = Enum.map(rest, &response(exchange, &1))
    assert [{:known, {:error, :queue_full}}] = Enum.drop(results, 17)
    refs = for {:known, {:ok, {:accepted_durable, ref}}} <- results, do: ref
    assert length(refs) == 17
    assert Enum.map(Enum.chunk_by(refs, & &1), &length/1) == [16, 1]
    assert %{ready: 18, storage: :ready} = Queue.status(queue)
  end

  test "log headroom ends a group before an oversized successor", context do
    config =
      context
      |> config()
      |> put_in([:persistence, :max_log_bytes], 4096)
      |> put_in([:persistence, :max_record_bytes], 4096)

    queue = open!(config)
    exchange = :ets.new(:exchange, [:set, :public])

    [first, second] =
      burst(queue, exchange, [command(:binary.copy("a", 2600)), command(:binary.copy("b", 2600))])

    assert {:known, {:ok, {:accepted_durable, committed}}} = response(exchange, first)
    assert {:known, {:error, :persistence_failed}} = response(exchange, second)
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{ready: 1, durable_through: ^committed} = Queue.status(restored)
  end

  defp sync_counter do
    counts = :ets.new(:syncs, [:public])

    fault = fn
      stage, _ when stage in [:append_write, :wal_sync, :checkpoint_sync, :directory_sync] ->
        :ets.update_counter(counts, stage, 1, {stage, 0})
        :ok

      _, _ ->
        :ok
    end

    {counts, fault}
  end

  defp terminus(n) do
    alias GravitonMQ.Runtime.AMQP10.Terminus
    spec = %{id: <<n::256>>, principal: <<1::256>>, seconds: 120}
    if rem(n, 2) == 0, do: Terminus.encode_target(spec), else: Terminus.encode(spec)
  end

  def collect_registrations(_, measures, %{operation: :registration_group_commit}, {queue, pid})
      when self() == queue,
      do: send(pid, {:registered, measures})

  def collect_registrations(_, _, _, _), do: :ok

  test "64 alternating Targets and Sources commit in four FIFO groups of 32 events", context do
    {counts, fault} = sync_counter()
    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    exchange = :ets.new(:exchange, [:public])
    id = make_ref()
    event = [:graviton_mq, :amqp10, :stage]
    :ok = :telemetry.attach(id, event, &__MODULE__.collect_registrations/4, {queue, self()})
    on_exit(fn -> :telemetry.detach(id) end)
    before = Queue.status(queue)
    :ets.delete_all_objects(counts)

    leases = Enum.map(0..63, &terminus/1)
    commands = for lease <- leases, do: {:register_terminus, lease, self()}

    for {item, generation} <- Enum.with_index(burst(queue, exchange, commands)) do
      assert {:known, {:ok, ^generation}} = response(exchange, item)
    end

    for _ <- 1..4 do
      assert_received {:registered, %{duration: duration, count: 32}} when duration >= 0
    end

    refute_received {:registered, _}

    assert Map.new(:ets.tab2list(counts)) ==
             %{append_write: 128, wal_sync: 4, checkpoint_sync: 4, directory_sync: 4}

    assert %{publishers: 32, consumers: 32, event_sequence: 128, durable_through: ref} =
             Queue.status(queue)

    assert ref.position == before.durable_through.position + 128
    :ok = GenServer.stop(queue)
    queue = open!(config)
    :ok = Queue.watch(queue, self())
    assert {:ok, recovered} = Queue.request(queue, {:recover_termini, self()})
    assert Map.new(recovered, &{&1.consumer, &1.generation}) == Map.new(Enum.with_index(leases))
  end

  test "registration observers share a barrier but data commands cross it both ways", context do
    {queue, exchange, control, _} = pause_directory_sync(context)
    target = terminus(0)
    source = terminus(1)

    [first, a, poll, hint, missed, b, publication, status] =
      burst(queue, exchange, [
        command("before"),
        {:register_terminus, target, self()},
        :observe,
        :pump_status,
        {:claim_in_group, "other", 0, :absent},
        {:register_terminus, source, self()},
        {:publish, target, 0, "tag", command("after")},
        :status
      ])

    assert_receive {:barrier, wal}, 5_000
    send(wal, :release)
    assert_receive {:barrier, ^wal}, 5_000

    try do
      assert {:known, {:ok, {:accepted_durable, _}}} = response(exchange, first)

      for {request, token} <- [a, poll, hint, missed, b] do
        assert :timeout = :gen_server.wait_response(request, 0)
        assert [] == :ets.lookup(exchange, token)
      end
    after
      send(wal, :release)
    end

    assert_receive {:barrier, ^wal}, 5_000

    try do
      assert {:known, {:ok, 0}} = response(exchange, a)
      assert {:known, {:ok, 1}} = response(exchange, b)
      assert {:known, :deferred} = response(exchange, missed)
      assert {:known, %{ready: 1, consumers: 1}} = response(exchange, hint)

      assert {:known, %{ready: 1, consumers: 1, publishers: 1, event_sequence: 5}} =
               response(exchange, poll)

      assert :timeout = :gen_server.wait_response(elem(publication, 0), 0)
    after
      :ets.delete(control, :armed)
      send(wal, :release)
    end

    assert {:known, {:ok, {:accepted_durable, last}}} = response(exchange, publication)

    assert {:known, %{ready: 2, accepted_publications: 1, durable_through: ^last}} =
             response(exchange, status)
  end

  test "replacement releases claims and an invalid owner or capacity failure consumes no generation",
       context do
    config = put_in(config(context).queue_options[:max_consumers], 2)
    queue = open!(config)
    exchange = :ets.new(:exchange, [:public])
    source = terminus(1)
    target = terminus(2)
    assert {:ok, 0} = Queue.request(queue, {:register_terminus, source, self()})
    assert {:ok, _} = enqueue(queue, "first", true)
    assert {:ok, [{old, _, _}]} = Queue.claim(queue, source, 0, 1, 8192)

    [a, invalid, replacement, full] =
      burst(queue, exchange, [
        {:register_terminus, target, self()},
        {:register_terminus, source, :not_a_pid},
        {:register_terminus, source, self()},
        {:register_terminus, terminus(3), self()}
      ])

    assert {:known, {:ok, 1}} = response(exchange, a)
    assert {:known, {:error, :invalid_owner}} = response(exchange, invalid)
    assert {:known, {:ok, 2}} = response(exchange, replacement)
    assert {:known, {:error, :consumer_limit}} = response(exchange, full)
    assert {:error, :stale_consumer} = Queue.settle(queue, source, 0, old.id, %Outcome.Retire{})

    assert {:error, :wrong_owner} =
             Task.await(
               Task.async(fn -> Queue.request(queue, {:register_terminus, source, self()}) end)
             )

    assert {:ok, [{_, %{encoded_content: "first"}, %{attempt: 2}}]} =
             Queue.claim(queue, source, 2, 1, 8192)

    assert :ok = Queue.disconnect(queue, target, 1)
    assert {:ok, 3} = Queue.request(queue, {:register_terminus, terminus(4), self()})
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{inflight: 1, messages: 1, storage: :ready} = Queue.status(restored)
  end

  test "small records and tight log space fall back to two barriers and recover", context do
    for {name, record, log} <- [{"record", 1024, 1_048_576}, {"log", 8192, 8192}] do
      {counts, fault} = sync_counter()

      config =
        config(context, name)
        |> put_in([:persistence, :max_record_bytes], record)
        |> put_in([:persistence, :max_log_bytes], log)

      queue = open!(put_in(config.persistence.fault_injector, fault))
      :ets.delete_all_objects(counts)
      target = terminus(0)
      assert {:ok, 0} = Queue.request(queue, {:register_terminus, target, self()})

      assert Map.new(:ets.tab2list(counts)) ==
               %{append_write: 2, wal_sync: 2, checkpoint_sync: 2, directory_sync: 2}

      :ok = GenServer.stop(queue)

      restored = open!(config)
      :ok = Queue.watch(restored, self())

      assert {:ok, [%{consumer: ^target, generation: 0, expires: expiry}]} =
               Queue.request(restored, {:recover_termini, self()})

      assert :ok = Queue.request(restored, {:activate_target, target, 0, expiry, []})
    end
  end

  test "only offered claims survive parking and only common tags survive a reopen", context do
    alias GravitonMQ.Runtime.AMQP10.Terminus

    config = config(context)
    queue = open!(config)
    id = Terminus.encode(%{id: <<1::256>>, principal: <<2::256>>, seconds: 60})
    assert {:ok, gen} = Queue.request(queue, {:register_terminus, id, self()})

    for body <- ["first", "absent", "last", "unsent"] do
      assert {:ok, {:accepted_durable, _}} = enqueue(queue, body, true)
    end

    assert {:ok, deliveries} = Queue.claim(queue, id, gen, 4, 8192)
    [a, b, c, _] = for {delivery, _, _} <- deliveries, do: delivery.id
    expiry = System.system_time(:millisecond) + 60_000
    assert :ok = Queue.request(queue, {:park, id, gen, expiry, [a, b, c]})
    assert %{ready: 1, inflight: 3} = Queue.status(queue)
    assert {:error, :recovery_limit} = Queue.claim(queue, id, gen, 1, 8192)
    :ok = GenServer.stop(queue)

    queue = open!(config)
    assert :ok = Queue.watch(queue, self())

    assert {:ok, [%{consumer: ^id, expires: ^expiry, transfers: transfers}]} =
             Queue.request(queue, {:recover_termini, self()})

    assert transfers == %{a => nil, b => nil, c => nil}
    assert {:error, :wrong_owner} = Queue.request(queue, {:recover_termini, self()})
    tags = [Terminus.tag(id, c), "unknown", Terminus.tag(id, a)]
    assert {:ok, [{^a, nil}, {^c, nil}]} = Queue.request(queue, {:resume, id, gen, tags, expiry})
    assert %{ready: 2, inflight: 2} = Queue.status(queue)
    assert {:error, :unknown_delivery} = Queue.request(queue, {:read_claim, id, gen, b})
    assert :ok = Queue.settle(queue, id, gen, c, %Outcome.Retire{})
    assert :ok = Queue.settle(queue, id, gen, a, %Outcome.Retire{})
    :ok = GenServer.stop(queue)

    queue = open!(config)
    assert :ok = Queue.watch(queue, self())

    assert {:ok, [%{consumer: ^id, transfers: empty}]} =
             Queue.request(queue, {:recover_termini, self()})

    assert empty == %{}
    assert :ok = Queue.disconnect(queue, id, gen)
    assert %{ready: 2, inflight: 0, consumers: 0} = Queue.status(queue)
  end

  test "publisher ownership, tag omission and expiry cannot duplicate an accepted enqueue",
       context do
    alias GravitonMQ.Runtime.AMQP10.Terminus
    config = config(context)
    queue = open!(config)
    id = Terminus.encode_target(%{id: <<1::256>>, principal: <<2::256>>, seconds: 60})
    assert {:ok, g} = Queue.request(queue, {:register_terminus, id, self()})
    assert {:error, :recovery_limit} = Queue.claim(queue, id, g, 1, 4096)

    assert {:error, :stale_consumer} =
             Queue.request(queue, {:publication, id, g + 1, {"tag", nil}})

    assert :ok = Queue.request(queue, {:publication, id, g, {"tag", nil}})

    assert {:error, :unresolved_publication} =
             Queue.request(queue, {:publication, id, g, {"other", nil}})

    table = :ets.new(:exchange, [:public, :set])

    [pub, normal] =
      burst(queue, table, [{:publish, id, g, "tag", command("payload")}, command("ordinary")])

    assert {:known, {:ok, {:accepted_durable, ref}}} = response(table, pub)
    assert {:known, {:ok, {:accepted_durable, ^ref}}} = response(table, normal)

    assert {:error, :unresolved_publication} =
             Queue.request(queue, {:publish, id, g, "tag", command("again")})

    expiry = System.system_time(:millisecond) + 60_000
    assert :ok = Queue.request(queue, {:park, id, g, expiry, []})

    assert {:error, :inactive_publisher} =
             Queue.request(queue, {:forget_publication, id, g, "tag"})

    assert {:error, :expired} = Queue.request(queue, {:resume, id, g, ["tag"], 0})
    assert {:ok, {:publisher, []}} = Queue.request(queue, {:resume, id, g, ["other"], expiry})
    assert :ok = Queue.request(queue, {:activate_target, id, g, expiry, []})
    assert %{ready: 2, pending_publications: 0, consumers: 0, publishers: 1} = Queue.status(queue)
    assert :ok = Queue.request(queue, {:publication, id, g, {"expired", nil}})
    assert :ok = Queue.request(queue, {:park, id, g, 0, []})
    :ok = GenServer.stop(queue)
    assert %{ready: 2, pending_publications: 0, publishers: 0} = Queue.status(open!(config))
  end

  test "a prefix too large for the WAL falls back to tag-only recovery", context do
    config = put_in(config(context).persistence.max_record_bytes, 2048)
    queue = open!(config)

    id =
      GravitonMQ.Runtime.AMQP10.Terminus.encode_target(%{
        id: <<3::256>>,
        principal: <<2::256>>,
        seconds: 60
      })

    assert {:ok, g} = Queue.request(queue, {:register_terminus, id, self()})
    prefix = <<0, 83, 117, 176, 3000::32, 0::size(1500)-unit(8)>>
    assert :ok = Queue.request(queue, {:publication, id, g, {"tag", prefix}})
    expiry = System.system_time(:millisecond) + 60_000
    assert :ok = Queue.request(queue, {:park, id, g, expiry, []})

    assert {:ok, {:publisher, [%{"tag" => "tag", "prefix" => nil, "digest" => nil}]}} =
             Queue.request(queue, {:resume, id, g, ["tag"], expiry})

    # A crash between reading the unsettled map and sending Attach does
    # not renew the parked deadline or admit work.
    assert {:error, :inactive_publisher} =
             Queue.request(queue, {:forget_publication, id, g, "tag"})

    :ok = GenServer.stop(queue)
    queue = open!(config)
    assert :ok = Queue.watch(queue, self())
    assert {:ok, [%{expires: ^expiry}]} = Queue.request(queue, {:recover_termini, self()})
    assert :ok = Queue.request(queue, {:activate_target, id, g, expiry, ["tag"]})
    assert :ok = Queue.disconnect(queue, id, g)
    assert %{pending_publications: 0, publishers: 0, storage: :ready} = Queue.status(queue)
  end

  test "16 durable admissions and 16 reverse-order withdrawals need just two barriers", context do
    {counts, fault} = sync_counter()

    config =
      config(context)
      |> put_in([:queue_options, :max_messages], 17)
      |> put_in([:persistence, :fault_injector], fault)

    queue = open!(config)
    exchange = :ets.new(:exchange, [:public])
    {id, g} = target(queue)
    :ets.delete_all_objects(counts)
    tags = for i <- 1..16, do: <<i>>
    commands = for tag <- tags, do: {:publish, id, g, tag, command(tag)}

    refs =
      for item <- burst(queue, exchange, commands) do
        assert {:known, {:ok, {:accepted_durable, ref}}} = response(exchange, item)
        ref
      end

    assert [_] = Enum.uniq(refs)

    assert %{
             pending_publications: 16,
             accepted_publications: 16,
             partial_publications: 0,
             publication_bytes: 528,
             ready: 16
           } = Queue.status(queue)

    assert {:error, :recovery_limit} =
             Queue.request(queue, {:publish, id, g, <<17>>, command(<<17>>)})

    assert {:error, :unresolved_publication} =
             Queue.request(queue, {:publish, id, g, <<8>>, command("duplicate")})

    assert {:error, :stale_consumer} =
             Queue.request(queue, {:forget_publication, id, g + 1, <<8>>})

    retire = for tag <- Enum.reverse(tags), do: {:forget_publication, id, g, tag}

    for item <- burst(queue, exchange, retire),
        do: assert({:known, :ok} = response(exchange, item))

    assert Map.new(:ets.tab2list(counts)) ==
             %{append_write: 32, wal_sync: 2, checkpoint_sync: 2, directory_sync: 2}

    assert %{pending_publications: 0, publication_bytes: 0, oldest_publication_ms: 0} =
             Queue.status(queue)

    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{pending_publications: 0, ready: 16} = Queue.status(restored)
    assert {:ok, reader} = Queue.register(restored, "reader", self())
    assert {:ok, messages} = Queue.claim(restored, "reader", reader, 16, 8192)
    assert tags == Enum.map(messages, fn {_, msg, _} -> msg.encoded_content end)
  end

  test "16 maximum-length tags can reactivate together under a 1 KiB record cap", context do
    config =
      config(context)
      |> put_in([:queue_options, :max_messages], 16)
      |> put_in([:persistence, :max_record_bytes], 1024)
      |> put_in([:persistence, :stream_id], :binary.copy("s", 72))

    queue = open!(config)
    {id, g} = target(queue)
    tags = for n <- 16..1//-1, do: <<n::256>>

    for tag <- tags do
      assert {:ok, _} = Queue.request(queue, {:publish, id, g, tag, command("payload")})
    end

    expiry = System.system_time(:millisecond) + 60_000
    assert :ok = Queue.request(queue, {:park, id, g, expiry, []})
    assert :ok = Queue.request(queue, {:activate_target, id, g, expiry, tags})
    :ok = GenServer.stop(queue)
    restored = open!(config)
    :ok = Queue.watch(restored, self())
    assert {:ok, [%{expires: expires}]} = Queue.request(restored, {:recover_termini, self()})
    assert {:ok, {:publisher, records}} = Queue.request(restored, {:resume, id, g, tags, expires})
    assert tags == Enum.map(records, & &1["tag"])
  end

  test "reconciliation preserves exactly the shared tags even after a full-queue rejection",
       context do
    config = put_in(config(context).queue_options[:max_messages], 2)
    queue = open!(config)
    {id, g} = target(queue)
    :ok = Queue.request(queue, {:publication, id, g, {"x", nil}})
    first = {:publish, id, g, "a", command("first")}
    assert {:ok, _} = Queue.request(queue, first)
    assert {:ok, _} = Queue.request(queue, {:publish, id, g, "b", command("second")})

    # A rejected enqueue cannot leave an obsolete checkpoint blocking the next fragment.
    exchange = :ets.new(:exchange, [:public])
    prefix = <<0, 83, 117, 160, 8, 97, 98>>

    [reject, checkpoint] =
      burst(queue, exchange, [
        {:publish, id, g, "x", command("full")},
        {:publication, id, g, {"y", prefix}}
      ])

    assert {:known, {:error, :queue_full}} = response(exchange, reject)
    assert {:known, :ok} = response(exchange, checkpoint)

    expiry = System.system_time(:millisecond) + 60_000
    assert :ok = Queue.request(queue, {:park, id, g, expiry, []})

    assert {:error, :invalid_publications} =
             Queue.request(queue, {:resume, id, g, ["a", "a"], expiry})

    assert {:error, :invalid_publications} =
             Queue.request(queue, {:activate_target, id, g, expiry, ["missing"]})

    assert {:error, :expired} = Queue.request(queue, {:activate_target, id, g, expiry + 1, ["a"]})

    assert {:ok,
            {:publisher,
             [%{"tag" => "y", "prefix" => ^prefix}, %{"tag" => "a", "status" => "accepted"}]}} =
             Queue.request(queue, {:resume, id, g, ["x", "y", "a"], expiry})

    assert %{pending_publications: 3, publication_bytes: 106, ready: 2} =
             before = Queue.status(queue)

    assert :ok = Queue.request(queue, {:activate_target, id, g, expiry, ["y", "a"]})
    assert Queue.status(queue).event_sequence == before.event_sequence + 1
    assert :ok = Queue.request(queue, {:forget_publication, id, g, "b"})
    :ok = GenServer.stop(queue)

    restored = open!(config)

    assert %{
             pending_publications: 2,
             accepted_publications: 1,
             partial_publications: 1,
             publication_bytes: 73,
             ready: 2
           } = Queue.status(restored)

    assert :ok = Queue.watch(restored, self())
    assert {:ok, [%{expires: expires}]} = Queue.request(restored, {:recover_termini, self()})
    offered = ["x", "y", "a", "b" | Enum.map(1..60, &Integer.to_string/1)]

    assert {:ok, {:publisher, [%{"tag" => "y", "prefix" => ^prefix}, %{"tag" => "a"}]}} =
             Queue.request(restored, {:resume, id, g, offered, expires})

    assert {:error, :invalid_publications} =
             Queue.request(restored, {:resume, id, g, ["over" | offered], expires})

    assert :ok = Queue.request(restored, {:activate_target, id, g, expires, ["a"]})
    assert {:error, :unresolved_publication} = Queue.request(restored, first)
    assert %{pending_publications: 1, publication_bytes: 33, ready: 2} = Queue.status(restored)
  end

  test "a torn receipt retirement group never returns success or drops a message", context do
    control = :ets.new(:fault, [:public])

    fault = fn
      :append_write, _ ->
        if :ets.member(control, :armed) and :ets.update_counter(control, :armed, 1) == 2,
          do: {:partial, 13},
          else: :ok

      _, _ ->
        :ok
    end

    config = config(context)
    queue = open!(put_in(config.persistence.fault_injector, fault))
    {id, g} = target(queue)

    for tag <- ~w(a b c) do
      assert {:ok, _} = Queue.request(queue, {:publish, id, g, tag, command(tag)})
    end

    before = Queue.status(queue)
    exchange = :ets.new(:exchange, [:public])
    :ets.insert(control, {:armed, 0})

    commands = for tag <- ~w(b c a), do: {:forget_publication, id, g, tag}

    for item <- burst(queue, exchange, commands) do
      assert {:known, {:error, :unknown_outcome}} = response(exchange, item)
    end

    assert %{storage: :failed, ready: 3, pending_publications: 3} = failed = Queue.status(queue)
    assert failed.durable_through == before.durable_through
    assert failed.event_sequence == before.event_sequence
    :ok = GenServer.stop(queue)
    restored = open!(config)
    assert %{ready: 3, pending_publications: n} = Queue.status(restored)
    assert n in [2, 3]
    assert :ok = Queue.watch(restored, self())
    assert {:ok, [%{expires: expires}]} = Queue.request(restored, {:recover_termini, self()})

    assert {:ok, {:publisher, shared}} =
             Queue.request(restored, {:resume, id, g, ~w(a b c), expires})

    assert Enum.map(shared, & &1["tag"]) in [~w(a b c), ~w(a c)]
  end

  defp target(queue) do
    id =
      GravitonMQ.Runtime.AMQP10.Terminus.encode_target(%{
        id: <<1::256>>,
        principal: <<2::256>>,
        seconds: 60
      })

    assert {:ok, g} = Queue.request(queue, {:register_terminus, id, self()})
    {id, g}
  end

  defp queue_directory(config),
    do:
      Path.join(
        config.persistence.directory,
        Base.encode16(:crypto.hash(:sha256, "orders"), case: :lower)
      )

  defp config(%{tmp_dir: dir}, suffix \\ "state") do
    directory = Path.join(dir, suffix)
    File.mkdir_p!(directory)

    %{
      queue_options: [max_messages: 8, max_bytes: 8192, max_message_bytes: 4096],
      max_connections: 4,
      profile: :local_durable,
      persistence: %{
        directory: directory,
        stream_id: "stable-broker",
        max_record_bytes: 8192,
        max_log_bytes: 1_048_576,
        fault_injector: nil
      }
    }
  end

  defp open!(config) do
    start_supervised!(
      Supervisor.child_spec(Queue.child_spec({config, "orders"}),
        id: make_ref(),
        restart: :temporary
      )
    )
  end

  defp enqueue(queue, raw, durable),
    do:
      Queue.enqueue(
        queue,
        raw,
        %Message.Format{family: "amqp-1.0", identifier: 0},
        %Message.Index{},
        durable
      )
end
