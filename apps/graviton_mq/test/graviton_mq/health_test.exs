defmodule GravitonMQ.HealthTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Runtime

  @mqtt [auth: :anonymous]
  @amqp [auth: :anonymous, container_id: "health", queues: ["private"]]

  defp broker(options) do
    start_supervised!({GravitonMQ, [name: nil, runtime_supervisor_name: nil] ++ options},
      id: make_ref()
    )
  end

  defp child(supervisor, id) do
    {^id, pid, _, _} = List.keyfind(Supervisor.which_children(supervisor), id, 0)
    pid
  end

  test "disabled protocols and a stopped instance are distinct" do
    empty = broker([])
    assert %{status: :disabled, mqtt: :disabled, amqp10: :disabled} = GravitonMQ.health(empty)

    assert %{status: :ready, mqtt: :ready, amqp10: :disabled} =
             GravitonMQ.health(broker(mqtt: @mqtt))

    assert %{status: :ready, mqtt: :disabled, amqp10: :ready} =
             GravitonMQ.health(broker(amqp10: @amqp))

    dead = spawn(fn -> :ok end)
    ref = Process.monitor(dead)
    assert_receive {:DOWN, ^ref, _, _, _}

    assert {:error, :not_running} = GravitonMQ.status(dead)
    assert {:error, :not_running} = GravitonMQ.amqp10_status(dead)

    assert %{status: :degraded, mqtt: :unavailable, amqp10: :unavailable} =
             GravitonMQ.health(dead)
  end

  test "owner call timeouts stay distinct even when health has a longer budget" do
    instance = broker(mqtt: @mqtt, amqp10: @amqp)
    {:ok, %{owner: mqtt}} = GravitonMQ.status(instance)

    amqp =
      instance
      |> child(Runtime.Supervisor)
      |> child(Runtime.AMQP10.Supervisor)
      |> child(Runtime.AMQP10.Broker)

    :ok = :sys.suspend(mqtt)
    :ok = :sys.suspend(amqp)

    try do
      mqtt_status = Task.async(fn -> GravitonMQ.status(instance) end)
      amqp_status = Task.async(fn -> GravitonMQ.amqp10_status(instance) end)

      assert %{status: :degraded, mqtt: :timeout, amqp10: :timeout} =
               GravitonMQ.health(instance, 10_000)

      assert {:error, :timeout} = Task.await(mqtt_status)
      assert {:error, :timeout} = Task.await(amqp_status)
    after
      :sys.resume(amqp)
      :sys.resume(mqtt)
    end

    assert %{status: :ready} = GravitonMQ.health(instance)
  end

  test "a blocked protocol cannot mask a healthy sibling or leave a late reply" do
    instance = broker(mqtt: @mqtt, amqp10: @amqp)
    {:ok, %{owner: owner}} = GravitonMQ.status(instance)
    supervisor = instance |> child(Runtime.Supervisor) |> child(Runtime.AMQP10.Supervisor)
    queue = child(supervisor, {Runtime.AMQP10.Queue, "private"})
    manager = child(supervisor, Runtime.AMQP10.Broker)

    for {pid, slow, fast} <- [
          {owner, :mqtt, :amqp10},
          {queue, :amqp10, :mqtt},
          {manager, :amqp10, :mqtt}
        ] do
      :sys.suspend(pid)

      try do
        assert %{^slow => :timeout, ^fast => :ready, status: :degraded} =
                 GravitonMQ.health(instance, 200)
      after
        :sys.resume(pid)
      end

      assert %{status: :ready, mqtt: :ready, amqp10: :ready} = GravitonMQ.health(instance)
      assert Process.alive?(pid)
    end

    refute_received {_, _}
  end

  @tag :tmp_dir
  test "a failed queue takes precedence over another queue missing its deadline", %{tmp_dir: dir} do
    control = :ets.new(:fault, [:public])

    inject = fn
      :directory_sync, _ -> if :ets.member(control, :armed), do: {:unknown, :eio}, else: :ok
      _, _ -> :ok
    end

    amqp =
      Keyword.merge(@amqp,
        queues: ["slow", "failed"],
        persistence: [
          directory: Path.join(dir, "broker"),
          stream_id: "health",
          fault_injector: inject
        ]
      )

    instance = broker(mqtt: @mqtt, amqp10: amqp)
    assert %{status: :ready} = GravitonMQ.health(instance)
    supervisor = instance |> child(Runtime.Supervisor) |> child(Runtime.AMQP10.Supervisor)
    slow = child(supervisor, {Runtime.AMQP10.Queue, "slow"})
    failed = child(supervisor, {Runtime.AMQP10.Queue, "failed"})
    :ets.insert(control, {:armed, true})

    format = %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0}
    index = %GravitonMQ.Core.Message.Index{}

    assert {:error, :unknown_outcome} =
             Runtime.AMQP10.Queue.enqueue(failed, "x", format, index, true)

    :sys.suspend(slow)

    try do
      assert %{status: :degraded, mqtt: :ready, amqp10: :storage_error} =
               GravitonMQ.health(instance, 2_000)
    after
      :sys.resume(slow)
    end

    assert %{status: :degraded, amqp10: :storage_error} = GravitonMQ.health(instance)

    assert {:ok, %{queues: %{"failed" => %{storage: :failed}, "slow" => %{storage: :ready}}}} =
             GravitonMQ.amqp10_status(instance)
  end

  test "a stopped configured listener is unavailable" do
    listener = [transport: :tcp, ip: {127, 0, 0, 1}, port: 0]

    instance =
      broker(mqtt: @mqtt ++ [listeners: [listener]], amqp10: @amqp ++ [listeners: [listener]])

    assert %{status: :ready} = GravitonMQ.health(instance)

    for protocol <- [Runtime.MQTT.Supervisor, Runtime.AMQP10.Supervisor] do
      supervisor = instance |> child(Runtime.Supervisor) |> child(protocol) |> child(:listeners)
      [{id, _, _, _}] = Supervisor.which_children(supervisor)
      :ok = Supervisor.terminate_child(supervisor, id)
    end

    assert {:error, :not_running} = GravitonMQ.status(instance)
    assert {:error, :not_running} = GravitonMQ.amqp10_status(instance)

    assert %{status: :degraded, mqtt: :unavailable, amqp10: :unavailable} =
             GravitonMQ.health(instance)
  end
end
