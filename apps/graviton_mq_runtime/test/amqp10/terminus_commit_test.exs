defmodule GravitonMQ.Runtime.AMQP10.TerminusCommitTest do
  use ExUnit.Case, async: false
  @moduletag :tmp_dir
  @moduletag :capture_log

  alias GravitonMQ.Core.Message
  alias GravitonMQ.Runtime.AMQP10.{Queue, Terminus}

  # A fault injector gives one append_write per physical frame. Cut the
  # last byte of each frame in turn, then fail after all four were written.
  for {stage, prefix} <- [
        append_write: 0,
        append_write: 1,
        append_write: 2,
        append_write: 3,
        wal_sync: 4,
        checkpoint_sync: 4,
        directory_sync: 4
      ] do
    @tag stage: stage, prefix: prefix
    test "failed #{stage} after #{prefix} complete registration records recovers twice",
         %{tmp_dir: dir, stage: stage, prefix: prefix} do
      exchange = :ets.new(:exchange, [:public])

      fault =
        inject(exchange, stage, fn
          :append_write, n, %{bytes: bytes} when n == prefix + 1 -> {:partial, bytes - 1}
          :append_write, _, _ -> :ok
          :directory_sync, _, _ -> {:unknown, :response_lost}
          _, _, _ -> {:error, :eio}
        end)

      queue = open!(dir, fault)
      old = Terminus.encode_target(spec(1))
      assert {:ok, 0} = Queue.request(queue, {:register_terminus, old, self()})
      assert {:ok, {:accepted_durable, _}} = Queue.request(queue, publish(old))
      expiry = System.system_time(:millisecond) + 120_000
      assert :ok = Queue.request(queue, {:park, old, 0, expiry, []})
      before = Queue.status(queue)

      target = Terminus.encode_target(spec(2))
      source = Terminus.encode(spec(3))
      requests = register_pair(queue, exchange, target, source, self())

      for item <- requests do
        assert {:known, {:error, :unknown_outcome}} = response(exchange, item)
      end

      assert %{storage: :failed, publishers: 1, consumers: 0} = failed = Queue.status(queue)
      assert failed.durable_through == before.durable_through
      assert failed.event_sequence == before.event_sequence
      assert {:error, :persistence_failed} = Queue.request(queue, {:recover_termini, self()})

      assert {:error, :persistence_failed} =
               Queue.request(queue, {:register_terminus, target, self()})

      assert :ok = GenServer.stop(queue)

      # A complete pair becomes a suspended terminus. A lone registration
      # consumes a generation, but boot must disconnect it as an ordinary lease.
      queue = open!(dir)
      expected = Enum.take([{old, 0}, {target, 1}, {source, 2}], 1 + div(prefix, 2))
      links = recover(queue)
      assert Map.new(links, fn {id, link} -> {id, link.generation} end) == Map.new(expected)
      assert links[old].expires == expiry
      assert Enum.all?(links, fn {_, link} -> is_integer(link.expires) end)
      boot = Queue.status(queue)
      registrations = div(prefix + 1, 2)
      assert boot.event_sequence == before.event_sequence + prefix + registrations
      assert :ok = GenServer.stop(queue)

      queue = open!(dir)
      assert recover(queue) == links
      assert Queue.status(queue).durable_through == boot.durable_through

      digest = :crypto.hash(:sha256, "payload")

      assert {:ok, {:publisher, [%{"tag" => "tag", "status" => "accepted", "digest" => ^digest}]}} =
               Queue.request(queue, {:resume, old, 0, ["tag"], expiry})

      assert :ok = Queue.request(queue, {:activate_target, old, 0, expiry, ["tag"]})
      assert {:error, :unresolved_publication} = Queue.request(queue, publish(old))
      assert %{storage: :ready, ready: 1, accepted_publications: 1} = Queue.status(queue)

      # Retry the incomplete identity, if any. It must not be usable under
      # the generation consumed by its torn attach.
      retry = Enum.at([target, source], div(prefix, 2), Terminus.encode_target(spec(4)))
      assert {:ok, fresh} = Queue.request(queue, {:register_terminus, retry, self()})
      assert fresh == 1 + registrations
      assert {:error, :stale_consumer} = Queue.disconnect(queue, retry, fresh - 1)
      assert :ok = Queue.disconnect(queue, retry, fresh)
    end
  end

  test "a second nonce cannot create a second recoverable lease for the same identity",
       %{tmp_dir: dir} do
    queue = open!(dir)
    exchange = :ets.new(:exchange, [:public])
    first = Terminus.encode_target(spec(1))
    second = Terminus.encode_target(spec(1))
    refute first == second
    [a, b] = register_pair(queue, exchange, first, second, self())
    assert {:known, {:ok, 0}} = response(exchange, a)
    assert {:known, {:error, :terminus_in_use}} = response(exchange, b)
    assert %{publishers: 1, event_sequence: 2} = Queue.status(queue)

    expiry = System.system_time(:millisecond) + 120_000
    assert :ok = Queue.request(queue, {:park, first, 0, expiry, []})
    other = Terminus.encode_target(%{spec(1) | principal: <<43::256>>})
    assert {:error, :terminus_in_use} = Queue.request(queue, {:register_terminus, other, self()})
    assert :ok = GenServer.stop(queue)

    # Startup has restored the machine, but no runtime owner has bound yet.
    queue = open!(dir)
    assert {:error, :terminus_in_use} = Queue.request(queue, {:register_terminus, second, self()})
    assert [%{consumer: ^first, generation: 0, expires: ^expiry}] = Map.values(recover(queue))
    assert :ok = Queue.disconnect(queue, first, 0)
    assert {:ok, 1} = Queue.request(queue, {:register_terminus, second, self()})
    assert :ok = GenServer.stop(queue)

    assert [%{consumer: ^second, generation: 1}] = Map.values(recover(open!(dir)))
  end

  test "a dead anchor cannot publish even if it dies during the shared directory sync",
       %{tmp_dir: dir} do
    parent = self()
    exchange = :ets.new(:exchange, [:public])

    fault =
      inject(exchange, :directory_sync, fn
        _, 1, position ->
          send(parent, {:sync, self(), position})

          receive do
            :release -> :ok
          after
            5_000 -> {:error, :timeout}
          end

        _, _, position ->
          send(parent, {:syncing, position})
          :ok
      end)

    queue = open!(dir, fault)
    assert :ok = Queue.watch(queue, self())
    before = Queue.status(queue)
    {owner, monitor} = spawn_monitor(fn -> Process.sleep(15_000) end)
    target = Terminus.encode_target(spec(1))
    source = Terminus.encode(spec(2))
    [a, b] = register_pair(queue, exchange, target, source, owner)
    assert_receive {:sync, wal, position}, 5_000

    pending =
      try do
        assert position == before.durable_through.position + 4

        for {request, token} <- [a, b] do
          assert :timeout = :gen_server.wait_response(request, 0)
          assert [] == :ets.lookup(exchange, token)
        end

        refute_receive {:amqp10_queue_changed, ^queue}, 0
        Process.exit(owner, :kill)
        assert_receive {:DOWN, ^monitor, :process, ^owner, :killed}
        # Queued before the owner monitor can deliver DOWN on installation.
        Queue.send_request(queue, exchange, publish(target))
      after
        send(wal, :release)
      end

    assert {:known, {:ok, 0}} = response(exchange, a)
    assert {:known, {:ok, 1}} = response(exchange, b)
    assert {:known, {:error, :stale_consumer}} = response(exchange, pending)
    assert_receive {:amqp10_queue_changed, ^queue}
    assert_receive {:syncing, parked}, 5_000
    assert parked == position + 1

    assert %{publishers: 0, consumers: 1, messages: 0, pending_publications: 0} =
             Queue.status(queue)

    assert :ok = Queue.disconnect(queue, source, 1)
    assert :ok = GenServer.stop(queue)

    queue = open!(dir)
    assert [%{consumer: ^target, generation: 0, expires: expiry}] = Map.values(recover(queue))
    assert :ok = Queue.request(queue, {:activate_target, target, 0, expiry, []})
    assert {:ok, {:accepted_durable, _}} = Queue.request(queue, publish(target))
  end

  defp inject(exchange, stage, fault) do
    fn
      ^stage, detail ->
        if :ets.member(exchange, :armed),
          do: fault.(stage, :ets.update_counter(exchange, :armed, 1), detail),
          else: :ok

      _, _ ->
        :ok
    end
  end

  defp register_pair(queue, exchange, first, second, owner) do
    :ets.insert(exchange, {:armed, 0})
    :ok = :sys.suspend(queue)

    try do
      [
        Queue.send_request(queue, exchange, {:register_terminus, first, owner}),
        Queue.send_request(queue, exchange, {:register_terminus, second, self()})
      ]
    after
      :ok = :sys.resume(queue)
    end
  end

  defp response(exchange, {request, token}),
    do: Queue.response(exchange, token, :gen_server.receive_response(request, 5_000))

  defp recover(queue) do
    assert :ok = Queue.watch(queue, self())
    assert {:ok, links} = Queue.request(queue, {:recover_termini, self()})
    leases = Map.new(links, &{&1.consumer, &1})
    assert map_size(leases) == length(links)
    leases
  end

  defp spec(n), do: %{id: <<n::256>>, principal: <<42::256>>, seconds: 120}

  defp publish(id) do
    message =
      {:enqueue, "payload", %Message.Format{family: "amqp-1.0", identifier: 0}, %Message.Index{},
       true}

    {:publish, id, 0, "tag", message}
  end

  defp open!(dir, fault \\ nil) do
    config = %{
      queue_options: [max_messages: 8, max_bytes: 8192, max_message_bytes: 4096],
      max_connections: 4,
      profile: :local_durable,
      persistence: %{
        directory: dir,
        stream_id: "broker",
        max_record_bytes: 8192,
        max_log_bytes: 1_048_576,
        fault_injector: fault
      }
    }

    start_supervised!(
      Supervisor.child_spec(Queue.child_spec({config, "orders"}), restart: :temporary)
    )
  end
end
