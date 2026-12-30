# Run the same script from each compiled version, using an absolute path.
# ERL_FLAGS="+S 3:3" MIX_ENV=test mix run --no-start --no-compile /path/to/health_probe.exs
# Use fresh VMs, alternate versions on one quiet host and compare three runs.
# This isolates local owner and queue observation overhead. It excludes
# listener, network, persistence, concurrent traffic and disk stall costs.
defmodule GravitonMQ.Qualification.HealthProbe do
  alias GravitonMQ.Core.Message
  alias GravitonMQ.Runtime
  alias GravitonMQ.Runtime.AMQP10.Queue

  @samples 500
  @warmup 50
  @messages 512

  def run do
    {:ok, _} = Application.ensure_all_started(:graviton_mq_runtime)

    {:ok, instance} =
      GravitonMQ.start_link(
        name: nil,
        runtime_supervisor_name: nil,
        mqtt: [auth: :anonymous],
        amqp10: [
          auth: :anonymous,
          container_id: "health",
          queues: ["probe"],
          queue_options: [max_messages: 1024]
        ]
      )

    try do
      queue =
        instance
        |> child(Runtime.Supervisor)
        |> child(Runtime.AMQP10.Supervisor)
        |> child({Queue, "probe"})

      for _ <- 1..@messages do
        format = %Message.Format{family: "amqp-1.0", identifier: 0}

        {:ok, :accepted_in_memory} =
          Queue.enqueue(queue, :binary.copy(<<1>>, 1024), format, %Message.Index{}, false)
      end

      for _ <- 1..@warmup, do: poll(instance)
      before = reductions(queue)
      times = for _ <- 1..@samples, do: poll(instance)
      per_poll = (reductions(queue) - before) / @samples
      %{messages: @messages} = Queue.status(queue)
      sorted = Enum.sort(times)

      IO.puts("version,samples,p50_us,p99_us,queue_reductions_per_poll")

      IO.puts(
        Enum.join(
          [
            Application.spec(:graviton_mq_runtime, :vsn),
            @samples,
            percentile(sorted, 50),
            percentile(sorted, 99),
            per_poll
          ],
          ","
        )
      )
    after
      Supervisor.stop(instance)
    end
  end

  defp poll(instance) do
    {us, %{status: :ready, mqtt: :ready, amqp10: :ready}} =
      :timer.tc(fn -> GravitonMQ.health(instance) end)

    us
  end

  defp percentile(times, percent), do: Enum.at(times, div(@samples * percent + 99, 100) - 1)

  defp reductions(pid), do: elem(Process.info(pid, :reductions), 1)

  defp child(supervisor, id) do
    {^id, pid, _, _} = List.keyfind(Supervisor.which_children(supervisor), id, 0)
    pid
  end
end

GravitonMQ.Qualification.HealthProbe.run()
